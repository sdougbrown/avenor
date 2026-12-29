package brokeradmin

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func testHubConfig(t *testing.T) (Config, string) {
	t.Helper()
	dir := t.TempDir()
	return Config{
		Schema:        Schema,
		Role:          RoleHub,
		ControlSocket: filepath.Join(dir, "supervisor.sock"),
		Addr:          "127.0.0.1:8787",
		AdvertiseURL:  "http://hub.example:8787",
		AdminToken:    "admin-secret",
		ObserverToken: "observer-secret",
		LinkStateFile: filepath.Join(dir, "links.json"),
		MaxRuntimes:   8,
		MaxTreeBudget: 16,
	}, dir
}

func TestConfigSaveLoadAndPermissions(t *testing.T) {
	cfg, dir := testHubConfig(t)
	path := filepath.Join(dir, "broker.json")
	if err := Save(path, cfg); err != nil {
		t.Fatalf("Save: %v", err)
	}
	got, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got != cfg {
		t.Fatalf("Load = %+v, want %+v", got, cfg)
	}
	// NTFS reports 0666 and chmod does not set POSIX group/other bits.
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("config mode = %04o, want 0600", info.Mode().Perm())
		}
		if err := os.Chmod(path, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(path); err == nil {
			t.Fatal("Load accepted a group/world-readable broker config")
		}
	}
}

func TestLinkStorePersistsAndVerifies(t *testing.T) {
	path := filepath.Join(t.TempDir(), "links.json")
	store, err := OpenLinkStore(path)
	if err != nil {
		t.Fatalf("OpenLinkStore: %v", err)
	}
	if store.Verify("anything") {
		t.Fatal("empty link store verified a token")
	}
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	if err := store.Add("branch-a", "host-a", "token-a", now); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if !store.Verify("token-a") {
		t.Fatal("stored token did not verify")
	}
	reopened, err := OpenLinkStore(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if !reopened.Verify("token-a") || reopened.Len() != 1 {
		t.Fatalf("reopened store len=%d verify=%v", reopened.Len(), reopened.Verify("token-a"))
	}
}

func TestEnrollmentPairingFlow(t *testing.T) {
	links, err := OpenLinkStore(filepath.Join(t.TempDir(), "links.json"))
	if err != nil {
		t.Fatal(err)
	}
	enroll, err := NewEnrollment(EnrollmentOptions{
		Links:      links,
		AdminToken: "admin-secret",
		BrokerURL:  func() string { return "http://hub.example:8787" },
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(enroll)
	t.Cleanup(srv.Close)

	post := func(path, bearer string, body any) (int, map[string]any) {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequest(http.MethodPost, srv.URL+path, bytes.NewReader(raw))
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

	status, reqBody := post("/broker/enroll/request", "", map[string]any{"label": "grace", "host": "grace-host"})
	if status != http.StatusOK {
		t.Fatalf("request status = %d (%v)", status, reqBody)
	}
	requestID, _ := reqBody["request_id"].(string)
	pollToken, _ := reqBody["poll_token"].(string)
	code, _ := reqBody["code"].(string)
	if requestID == "" || pollToken == "" || code == "" {
		t.Fatalf("incomplete request response: %v", reqBody)
	}
	status, body := post("/broker/enroll/status", "", map[string]any{"request_id": requestID, "poll_token": pollToken})
	if status != http.StatusOK || body["status"] != "pending" {
		t.Fatalf("pending status = %d %v", status, body)
	}

	pendingReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/broker/enroll/pending", nil)
	pendingResp, err := http.DefaultClient.Do(pendingReq)
	if err != nil {
		t.Fatal(err)
	}
	pendingResp.Body.Close()
	if pendingResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("pending without admin status = %d, want 401", pendingResp.StatusCode)
	}
	pendingReq, _ = http.NewRequest(http.MethodGet, srv.URL+"/broker/enroll/pending", nil)
	pendingReq.Header.Set("Authorization", "Bearer admin-secret")
	pendingResp, err = http.DefaultClient.Do(pendingReq)
	if err != nil {
		t.Fatal(err)
	}
	var pending struct {
		Requests []map[string]any `json:"requests"`
	}
	if err := json.NewDecoder(pendingResp.Body).Decode(&pending); err != nil {
		t.Fatal(err)
	}
	pendingResp.Body.Close()
	if len(pending.Requests) != 1 || pending.Requests[0]["code"] != code {
		t.Fatalf("pending = %v, want one request with code %q", pending.Requests, code)
	}

	if status, _ := post("/broker/enroll/accept", "", map[string]any{"code": code}); status != http.StatusUnauthorized {
		t.Fatalf("accept without admin status = %d, want 401", status)
	}
	status, accepted := post("/broker/enroll/accept", "admin-secret", map[string]any{"code": code})
	if status != http.StatusOK || accepted["accepted"] != true {
		t.Fatalf("accept = %d %v", status, accepted)
	}
	// Accepting the same code again is idempotent and does not mint another link.
	status, again := post("/broker/enroll/accept", "admin-secret", map[string]any{"code": code})
	if status != http.StatusOK || again["accepted"] != true || links.Len() != 1 {
		t.Fatalf("second accept = %d %v links=%d", status, again, links.Len())
	}

	status, body = post("/broker/enroll/status", "", map[string]any{"request_id": requestID, "poll_token": pollToken})
	if status != http.StatusOK || body["status"] != "accepted" {
		t.Fatalf("accepted status = %d %v", status, body)
	}
	linkToken, _ := body["node_token"].(string)
	if linkToken == "" || !links.Verify(linkToken) {
		t.Fatalf("accepted status node_token %q not persisted", linkToken)
	}
	if body["broker_url"] != "http://hub.example:8787" {
		t.Fatalf("broker_url = %v", body["broker_url"])
	}

	if status, _ := post("/broker/enroll/accept", "admin-secret", map[string]any{"code": "ZZZZ-ZZZZ"}); status != http.StatusNotFound {
		t.Fatalf("unknown code accept status = %d, want 404", status)
	}
}

func TestEnrollmentPendingCapIgnoresAcceptedRequests(t *testing.T) {
	links, err := OpenLinkStore(filepath.Join(t.TempDir(), "links.json"))
	if err != nil {
		t.Fatal(err)
	}
	enroll, err := NewEnrollment(EnrollmentOptions{
		Links:      links,
		AdminToken: "admin-secret",
		MaxPending: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	post := func(path, bearer string, body any) (int, map[string]any) {
		t.Helper()
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		rec := httptest.NewRecorder()
		enroll.ServeHTTP(rec, req)
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode %s: %v (%s)", path, err, rec.Body.String())
		}
		return rec.Code, out
	}
	status, first := post("/broker/enroll/request", "", map[string]any{"label": "node-a", "host": "a"})
	if status != http.StatusOK {
		t.Fatalf("first request = %d %v", status, first)
	}
	if status, _ := post("/broker/enroll/accept", "admin-secret", map[string]any{"code": first["code"]}); status != http.StatusOK {
		t.Fatalf("accept = %d", status)
	}
	status, second := post("/broker/enroll/request", "", map[string]any{"label": "node-b", "host": "b"})
	if status != http.StatusOK {
		t.Fatalf("request after accepted node hit pending cap: %d %v", status, second)
	}
	status, third := post("/broker/enroll/request", "", map[string]any{"label": "node-c", "host": "c"})
	if status != http.StatusTooManyRequests {
		t.Fatalf("second pending request = %d %v, want 429", status, third)
	}
}

func TestEnrollmentRequestExpires(t *testing.T) {
	links, err := OpenLinkStore(filepath.Join(t.TempDir(), "links.json"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	enroll, err := NewEnrollment(EnrollmentOptions{
		Links:      links,
		AdminToken: "admin-secret",
		Now:        func() time.Time { return now },
		RequestTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/broker/enroll/request", bytes.NewReader([]byte(`{"label":"laptop","host":"laptop"}`)))
	enroll.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("request status = %d", rec.Code)
	}
	var requested struct {
		RequestID string `json:"request_id"`
		PollToken string `json:"poll_token"`
		Code      string `json:"code"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &requested); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	rec = httptest.NewRecorder()
	raw, _ := json.Marshal(map[string]any{"request_id": requested.RequestID, "poll_token": requested.PollToken})
	req = httptest.NewRequest(http.MethodPost, "/broker/enroll/status", bytes.NewReader(raw))
	enroll.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expired status = %d, want 404", rec.Code)
	}
	rec = httptest.NewRecorder()
	raw, _ = json.Marshal(map[string]any{"code": requested.Code})
	req = httptest.NewRequest(http.MethodPost, "/broker/enroll/accept", bytes.NewReader(raw))
	req.Header.Set("Authorization", "Bearer admin-secret")
	enroll.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expired accept = %d, want 404", rec.Code)
	}
}
