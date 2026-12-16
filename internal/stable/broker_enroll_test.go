package stable

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/brokeradmin"
)

func TestHubRejectsMalformedLinksBeforeListening(t *testing.T) {
	path := filepath.Join(t.TempDir(), "links.json")
	if err := os.WriteFile(path, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	hub := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "bad-links"), BrokerAdminToken: "admin", BrokerLinkStatePath: path})
	t.Cleanup(func() { _ = hub.Shutdown("kill") })
	if hub.brokerURLErr == nil || hub.broker.URL() != "" {
		t.Fatalf("malformed links: startup error = %v, listener = %q", hub.brokerURLErr, hub.broker.URL())
	}
}

// TestHubEnrollmentAdmitsBranchAndObserverListsIt drives the hub wiring end to
// end: init-equivalent Config, enrollment pairing over the broker routes,
// per-branch credential accepted on parent registration, and the read-only
// observer seeing the adopted run.
func TestHubEnrollmentAdmitsBranchAndObserverListsIt(t *testing.T) {
	dir := t.TempDir()
	linksPath := filepath.Join(dir, "links.json")
	hub := newTestSupervisor(t, Config{
		ControlSocket:       newStableSocketPath(t, "hub-enroll"),
		MaxRuntimes:         2,
		BrokerObserverToken: "observer-secret",
		BrokerAdminToken:    "admin-secret",
		BrokerLinkStatePath: linksPath,
	})
	if hub.brokerURLErr != nil {
		t.Fatalf("hub broker error: %v", hub.brokerURLErr)
	}
	t.Cleanup(func() { _ = hub.Shutdown("kill") })
	if hub.broker == nil || hub.broker.URL() == "" {
		t.Fatal("hub broker did not start")
	}
	hubURL := hub.broker.URL()

	post := func(path, bearer string, body any) (int, map[string]any) {
		t.Helper()
		raw, _ := json.Marshal(body)
		req, err := http.NewRequest(http.MethodPost, hubURL+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("decode %s: %v", path, err)
		}
		return resp.StatusCode, out
	}

	local, err := brokeradmin.OpenLinkStore(linksPath)
	if err != nil {
		t.Fatal(err)
	}
	client, _, err := brokeradmin.EnsureLocalClient(local, filepath.Join(dir, "client.json"), hubURL, "local", "localhost", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if status, _ := post("/register", "", map[string]any{"run_id": "local-peer", "node_token": client.NodeToken}); status != http.StatusOK {
		t.Errorf("local registration against running hub = %d", status)
	}

	status, reqBody := post("/broker/enroll/request", "", map[string]any{"label": "branch-a", "host": "host-a"})
	if status != http.StatusOK {
		t.Fatalf("enroll request = %d %v", status, reqBody)
	}
	requestID, _ := reqBody["request_id"].(string)
	pollToken, _ := reqBody["poll_token"].(string)
	code, _ := reqBody["code"].(string)
	if requestID == "" || pollToken == "" || code == "" {
		t.Fatalf("incomplete enroll response: %v", reqBody)
	}
	if status, _ := post("/broker/enroll/accept", "admin-secret", map[string]any{"code": code}); status != http.StatusOK {
		t.Fatalf("accept = %d", status)
	}
	status, pollBody := post("/broker/enroll/status", "", map[string]any{"request_id": requestID, "poll_token": pollToken})
	if status != http.StatusOK || pollBody["status"] != "accepted" {
		t.Fatalf("status = %d %v", status, pollBody)
	}
	linkToken, _ := pollBody["node_token"].(string)
	parentURL, _ := pollBody["broker_url"].(string)
	if linkToken == "" || parentURL == "" {
		t.Fatalf("accepted = %v", pollBody)
	}

	reopened, err := brokeradmin.OpenLinkStore(linksPath)
	if err != nil {
		t.Fatal(err)
	}
	if !reopened.Verify(client.NodeToken) || !reopened.Verify(linkToken) {
		t.Fatal("local and paired credentials must both survive reopening the store")
	}

	// A hub with enrollment requires a valid node credential on top-level
	// peer self-registration; the issued node credential authorizes it.
	noNodeStatus, noNodeBody := post("/register", "", map[string]any{"run_id": "claude-unauth", "peer": true})
	if noNodeStatus != http.StatusUnauthorized {
		t.Fatalf("register without node token = %d %v, want 401", noNodeStatus, noNodeBody)
	}
	nodeStatus, nodeBody := post("/register", "", map[string]any{"run_id": "claude-auth", "peer": true, "node_token": linkToken})
	if nodeStatus != http.StatusOK {
		t.Fatalf("register with node token = %d %v", nodeStatus, nodeBody)
	}

	// A branch with no static token joins using the enrolled credential; its
	// registration must be accepted and its supervisor run adopted by the hub.
	branch := newTestSupervisor(t, Config{
		ControlSocket:     newStableSocketPath(t, "branch-enroll"),
		MaxRuntimes:       2,
		BrokerParentURL:   parentURL,
		BrokerParentToken: linkToken,
	})
	t.Cleanup(func() { _ = branch.Shutdown("kill") })
	if branch.brokerURLErr != nil {
		t.Fatalf("branch broker error: %v", branch.brokerURLErr)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		req, err := http.NewRequest(http.MethodGet, hubURL+"/sessions", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer observer-secret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("observer sessions = %d", resp.StatusCode)
		}
		var listing struct {
			Sessions []struct {
				RunID string `json:"run_id"`
			} `json:"sessions"`
		}
		if err := json.Unmarshal(raw, &listing); err != nil {
			t.Fatalf("decode sessions: %v", err)
		}
		found := false
		for _, row := range listing.Sessions {
			if strings.HasPrefix(row.RunID, "supervisor@") {
				found = true
				break
			}
		}
		if found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("observer never saw adopted branch supervisor; last listing %s", raw)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// The observer listing must not include the observer itself as a run.
	req, err := http.NewRequest(http.MethodGet, hubURL+"/sessions", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer observer-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var listing struct {
		Sessions []struct {
			RunID string `json:"run_id"`
		} `json:"sessions"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&listing); err != nil {
		t.Fatal(err)
	}
	if len(listing.Sessions) != 4 {
		t.Fatalf("observer sees %d sessions (%v), want hub supervisor, adopted branch supervisor, and both registered peers", len(listing.Sessions), fmt.Sprint(listing.Sessions))
	}
	for _, row := range listing.Sessions {
		if row.RunID == "observer-secret" || strings.Contains(row.RunID, "observer") {
			t.Fatalf("observer appeared in its own roster: %v", row.RunID)
		}
	}
}
