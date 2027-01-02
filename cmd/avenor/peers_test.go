package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/parentlink"
	"github.com/sdougbrown/avenor/internal/peeridentity"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

func TestTopLevelPooPeers(t *testing.T) {
	t.Setenv("AVENOR_HOME", t.TempDir())
	local, hub := broker.New(""), broker.New("")
	for _, b := range []*broker.Broker{local, hub} {
		if err := b.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = b.Stop() })
	}
	add := func(b *broker.Broker, id, label string) string {
		t.Helper()
		token, _, err := b.EnsureRun(id, label)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	const hubRun = "poo-abc123"
	localToken := add(local, boundRunID, "local-inbox")
	add(local, messaging.SupervisorRunID, "project-supervisor")
	hubToken := add(hub, hubRun, "public-peer")
	socket := startOwnerControlServer(t, &boundHandler{bound: messaging.MessageBindResult{
		BrokerURL: "http://" + local.Addr(), RunID: boundRunID, RunToken: localToken,
	}})
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	branch := parentlink.BranchID(socket, host)
	alias := parentlink.ParentRunKey(branch, messaging.SupervisorRunID)
	other := parentlink.ParentRunKey("another-branch", messaging.SupervisorRunID)
	add(hub, alias, "project-supervisor")
	add(hub, other, "project-supervisor")
	// This alias has no corresponding local row to prefer.
	hubOnly := parentlink.ParentRunKey(branch, "hub-only")
	add(hub, hubOnly, "hub-only")
	if err := peeridentity.Write("poo", peeridentity.Record{
		SessionID: "ses_configured", BrokerURL: "http://" + hub.Addr(), RunID: hubRun, RunToken: hubToken,
	}); err != nil {
		t.Fatal(err)
	}
	run := func(t *testing.T, wantCode int, dst any, args ...string) {
		t.Helper()
		var out, stderr bytes.Buffer
		if code := runDeclared(boundCommandArgs("peers", socket, args...), &out, &stderr); code != wantCode {
			t.Fatalf("peers %v: exit %d, want %d; stdout %s; stderr %s", args, code, wantCode, &out, &stderr)
		}
		if err := json.Unmarshal(out.Bytes(), dst); err != nil {
			t.Fatalf("peers %v: decode %s: %v", args, &out, err)
		}
	}
	checkSupervisors := func(t *testing.T, rows []messaging.PeerRecord) {
		t.Helper()
		counts := map[string]int{}
		for _, row := range rows {
			if row.Conversation == nil {
				t.Fatalf("expected projected row: %+v", row)
			}
			for _, runID := range row.RunIDs {
				counts[runID]++
			}
		}
		if counts[messaging.SupervisorRunID] != 0 || counts[other] != 1 || counts[alias] != 1 {
			t.Fatalf("want distinct enrolled peers, but not the raw unbound supervisor: %v", counts)
		}
	}
	t.Run("list hides unbound supervisor infrastructure", func(t *testing.T) {
		var listing struct{ Peers []messaging.PeerRecord }
		run(t, 0, &listing)
		checkSupervisors(t, listing.Peers)
		for _, row := range listing.Peers {
			for _, runID := range row.RunIDs {
				if runID == hubOnly {
					return
				}
			}
		}
		t.Fatalf("hub-only row %q missing: %+v", hubOnly, listing.Peers)
	})
	t.Run("search keeps unrelated matches", func(t *testing.T) {
		var search struct {
			Search struct{ Matches []messaging.PeerRecord }
		}
		run(t, 0, &search, "--action=search", "--query=project-supervisor")
		checkSupervisors(t, search.Search.Matches)
	})
	t.Run("rename writes to one run", func(t *testing.T) {
		for _, tc := range []struct{ target, runID, name, previous string }{
			{"", hubRun, "new-public-name", "public-peer"},
			{hubRun, hubRun, "second-public-name", "new-public-name"},
			{boundRunID, boundRunID, "new-local-name", "local-inbox"},
		} {
			var result struct {
				Renamed struct {
					RunID         string `json:"run_id"`
					Label         string `json:"label"`
					PreviousLabel string `json:"previous_label"`
				}
			}
			args := []string{"--action=rename", "--name=" + tc.name}
			if tc.target != "" {
				args = append(args, "--session-id="+tc.target)
			}
			run(t, 0, &result, args...)
			if got := result.Renamed; got.RunID != tc.runID || got.Label != tc.name || got.PreviousLabel != tc.previous {
				t.Fatalf("rename %q: got %+v, want %s renamed from %s to %s", tc.target, got, tc.runID, tc.previous, tc.name)
			}
		}
		if got := hub.DisplayName(hubRun); got != "second-public-name" {
			t.Fatalf("explicit local rename changed the hub to %q", got)
		}
	})
	t.Run("a true conflict fails without changing local state", func(t *testing.T) {
		add(hub, "holder", "taken-on-hub")
		var result struct{ Code string }
		before := local.DisplayName(boundRunID)
		run(t, 1, &result, "--action=rename", "--name=taken-on-hub")
		if result.Code != "invalid_name" || local.DisplayName(boundRunID) != before {
			t.Fatalf("rename conflict: code %q, local name %q (was %q)", result.Code, local.DisplayName(boundRunID), before)
		}
	})
}

func TestTopLevelConversationPeers(t *testing.T) {
	t.Setenv("AVENOR_HOME", t.TempDir())
	serve := func(conversations, lastTarget string) string {
		b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/last_message" && lastTarget != "" {
				if got := r.URL.Query().Get("target"); got != lastTarget {
					t.Errorf("last routed to %q, want %q", got, lastTarget)
				}
				_, _ = w.Write([]byte(`{"has_record":true,"final_output":"hub record"}`))
				return
			}
			if r.URL.Path != "/sessions" {
				t.Errorf("unexpected operation: %s", r.URL.Path)
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write([]byte(`{"messaging_protocol":1,"generation":"gen","sessions":[],"conversations":` + conversations + `}`))
		}))
		t.Cleanup(b.Close)
		return b.URL
	}
	local := serve(`[{"conversation_id":"one","node_id":"local","node":"grace","label":"shared","status":"running","tell_target":"supervisor"}]`, "")
	hub := serve(`[{"conversation_id":"one","node_id":"local","node":"grace","label":"shared","status":"idle","tell_target":"branch/supervisor","last_message_target":"recorded"},{"conversation_id":"two","node_id":"other","node":"rocky","label":"shared","tell_target":"supervisor"}]`, "recorded")
	socket := startOwnerControlServer(t, &boundHandler{bound: messaging.MessageBindResult{BrokerURL: local, RunID: boundRunID, RunToken: "local-token"}})
	if err := peeridentity.Write("poo", peeridentity.Record{SessionID: "ses_configured", BrokerURL: hub, RunID: "hub-run", RunToken: "hub-token"}); err != nil {
		t.Fatal(err)
	}
	var out, stderr bytes.Buffer
	if code := runDeclared(boundCommandArgs("peers", socket), &out, &stderr); code != 0 {
		t.Fatalf("peers: exit %d; %s %s", code, &out, &stderr)
	}
	var listing struct{ Peers []messaging.PeerRecord }
	if err := json.Unmarshal(out.Bytes(), &listing); err != nil || len(listing.Peers) != 2 {
		t.Fatalf("peers: want two conversations, got %s (%v)", &out, err)
	}
	for _, row := range listing.Peers {
		if row.ConversationID == "one" && row.Status != "running" {
			t.Fatalf("conversation one status = %q, want local broker's live status %q", row.Status, "running")
		}
	}
	out.Reset()
	stderr.Reset()
	if code := runDeclared(boundCommandArgs("peers", socket, "--action=last", "--target=one"), &out, &stderr); code != 0 {
		t.Fatalf("last: exit %d; %s %s", code, &out, &stderr)
	}
	var last struct {
		Last struct {
			Output string `json:"final_output"`
		}
	}
	if err := json.Unmarshal(out.Bytes(), &last); err != nil || last.Last.Output != "hub record" {
		t.Fatalf("last: want the hub's recorded message, got %s (%v)", &out, err)
	}
	out.Reset()
	if code := runDeclared(boundCommandArgs("peers", socket, "--action=last", "--target=shared", "--node=GRACE"), &out, &stderr); code != 0 || !strings.Contains(out.String(), "hub record") {
		t.Fatalf("qualified last: exit %d; %s %s", code, &out, &stderr)
	}
	for _, args := range [][]string{{"peers", "--action=last"}, {"message", "--action=tell", "--message=hello"}} {
		out.Reset()
		stderr.Reset()
		code := runDeclared(boundCommandArgs(args[0], socket, append(args[1:], "--target=shared")...), &out, &stderr)
		var result struct{ Code string }
		if err := json.Unmarshal(out.Bytes(), &result); code != 1 || err != nil || result.Code != "ambiguous_name" {
			t.Errorf("%s: expected ambiguous_name; exit %d; %s %s", args[0], code, &out, &stderr)
		}
	}
}

func TestSelectTargetProviderFallsBackToHealthyProjectedBroker(t *testing.T) {
	serveHealthy := func(convID, target, output string) string {
		b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/sessions":
				_, _ = w.Write([]byte(`{"messaging_protocol":1,"generation":"gen","sessions":[{"run_id":"` + target + `"}],"conversations":[{"conversation_id":"` + convID + `","kind":"native","label":"peer","tell_target":"` + target + `","last_message_target":"` + target + `","run_ids":["` + target + `"]}]}`))
			case "/last_message":
				_, _ = w.Write([]byte(`{"has_record":true,"final_output":"` + output + `"}`))
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(b.Close)
		return b.URL
	}
	serveFailingSessions := func() string {
		b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/sessions" && r.URL.Query().Get("preflight") == "1" {
				_, _ = w.Write([]byte(`{"messaging_protocol":1,"generation":"gen","sessions":[]}`))
				return
			}
			http.Error(w, `{"code":"target-unavailable","error":"sessions failed"}`, http.StatusServiceUnavailable)
		}))
		t.Cleanup(b.Close)
		return b.URL
	}

	for _, tc := range []struct {
		name      string
		localFail bool
		want      string
	}{
		{name: "local fails hub healthy", localFail: true, want: "from-hub"},
		{name: "hub fails local healthy", localFail: false, want: "from-local"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("AVENOR_HOME", t.TempDir())
			var localURL, hubURL string
			if tc.localFail {
				localURL = serveFailingSessions()
				hubURL = serveHealthy("conv-hub", "hub-target", "from-hub")
			} else {
				localURL = serveHealthy("conv-local", "local-target", "from-local")
				hubURL = serveFailingSessions()
			}
			socket := startOwnerControlServer(t, &boundHandler{bound: messaging.MessageBindResult{BrokerURL: localURL, RunID: boundRunID, RunToken: "local-token"}})
			if err := peeridentity.Write("poo", peeridentity.Record{SessionID: "ses_configured", BrokerURL: hubURL, RunID: "hub-run", RunToken: "hub-token"}); err != nil {
				t.Fatal(err)
			}
			var out, stderr bytes.Buffer
			if code := runDeclared(boundCommandArgs("peers", socket, "--action=last", "--target=peer"), &out, &stderr); code != 0 {
				t.Fatalf("peers last failed (exit %d): stdout=%s stderr=%s", code, &out, &stderr)
			}
			var last struct {
				Last struct {
					Output string `json:"final_output"`
				}
			}
			if err := json.Unmarshal(out.Bytes(), &last); err != nil || last.Last.Output != tc.want {
				t.Fatalf("last = %s (%v), want %q", &out, err, tc.want)
			}
		})
	}
}

func TestSelectTargetProviderRoutesLocalOnlyAndLegacyTargets(t *testing.T) {
	serve := func(sessionsBody, expectedTarget, output string) string {
		b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/sessions":
				_, _ = w.Write([]byte(sessionsBody))
			case "/last_message":
				if expectedTarget != "" && r.URL.Query().Get("target") != expectedTarget {
					t.Errorf("last target = %q, want %q", r.URL.Query().Get("target"), expectedTarget)
				}
				_, _ = w.Write([]byte(`{"has_record":true,"final_output":"` + output + `"}`))
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(b.Close)
		return b.URL
	}

	t.Run("local-only projected conversation routes to local broker", func(t *testing.T) {
		t.Setenv("AVENOR_HOME", t.TempDir())
		localURL := serve(
			`{"messaging_protocol":1,"generation":"gen","sessions":[],"conversations":[{"conversation_id":"conv-local-only","kind":"child","label":"local-peer","tell_target":"rt_local","last_message_target":"rt_local","run_ids":["rt_local"]}]}`,
			"rt_local",
			"local-only-output",
		)
		hubURL := serve(
			`{"messaging_protocol":1,"generation":"gen","sessions":[],"conversations":[{"conversation_id":"conv-hub-only","kind":"native","label":"hub-peer","tell_target":"hub-peer","last_message_target":"hub-peer","run_ids":["hub-peer"]}]}`,
			"",
			"wrong-hub-output",
		)
		socket := startOwnerControlServer(t, &boundHandler{bound: messaging.MessageBindResult{BrokerURL: localURL, RunID: boundRunID, RunToken: "local-token"}})
		if err := peeridentity.Write("poo", peeridentity.Record{SessionID: "ses_configured", BrokerURL: hubURL, RunID: "hub-run", RunToken: "hub-token"}); err != nil {
			t.Fatal(err)
		}
		var out, stderr bytes.Buffer
		if code := runDeclared(boundCommandArgs("peers", socket, "--action=last", "--target=local-peer"), &out, &stderr); code != 0 {
			t.Fatalf("peers last failed (exit %d): stdout=%s stderr=%s", code, &out, &stderr)
		}
		var last struct {
			Last struct {
				Output string `json:"final_output"`
			}
		}
		if err := json.Unmarshal(out.Bytes(), &last); err != nil || last.Last.Output != "local-only-output" {
			t.Fatalf("last = %s (%v), want local-only-output", &out, err)
		}
	})

	t.Run("legacy non-projected brokers route local-only run to local broker", func(t *testing.T) {
		t.Setenv("AVENOR_HOME", t.TempDir())
		localURL := serve(
			`{"messaging_protocol":1,"generation":"gen","sessions":[{"run_id":"rt_legacy_local","label":"legacy-peer"}]}`,
			"rt_legacy_local",
			"legacy-local-output",
		)
		hubURL := serve(
			`{"messaging_protocol":1,"generation":"gen","sessions":[{"run_id":"hub-peer","label":"other-peer"}]}`,
			"",
			"wrong-hub-output",
		)
		socket := startOwnerControlServer(t, &boundHandler{bound: messaging.MessageBindResult{BrokerURL: localURL, RunID: boundRunID, RunToken: "local-token"}})
		if err := peeridentity.Write("poo", peeridentity.Record{SessionID: "ses_configured", BrokerURL: hubURL, RunID: "hub-run", RunToken: "hub-token"}); err != nil {
			t.Fatal(err)
		}
		var out, stderr bytes.Buffer
		if code := runDeclared(boundCommandArgs("peers", socket, "--action=last", "--target=legacy-peer"), &out, &stderr); code != 0 {
			t.Fatalf("peers last failed (exit %d): stdout=%s stderr=%s", code, &out, &stderr)
		}
		var last struct {
			Last struct {
				Output string `json:"final_output"`
			}
		}
		if err := json.Unmarshal(out.Bytes(), &last); err != nil || last.Last.Output != "legacy-local-output" {
			t.Fatalf("last = %s (%v), want legacy-local-output", &out, err)
		}
	})
}

// TestMessageOperatorUsesTheHubIdentity covers a session with both a local
// binding and a hub peer record. The hub owns the operator's inbox, so a hub
// peer listing that fails must not divert the message to the local broker.
func TestMessageOperatorUsesTheHubIdentity(t *testing.T) {
	t.Setenv("AVENOR_HOME", t.TempDir())
	start := func(runID string) (*broker.Broker, string) {
		b := broker.New("")
		if err := b.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = b.Stop() })
		b.SetOperatorToken("operator-token")
		token, _, err := b.EnsureRun(runID, runID)
		if err != nil {
			t.Fatal(err)
		}
		return b, token
	}
	local, localToken := start(boundRunID)
	hub, hubToken := start("hub-run")
	hubURL, err := url.Parse(hub.URL())
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(hubURL)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/sessions" && r.URL.Query().Get("preflight") == "" {
			http.Error(w, "listing failed", http.StatusInternalServerError)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(front.Close)
	socket := startOwnerControlServer(t, &boundHandler{bound: messaging.MessageBindResult{BrokerURL: local.URL(), RunID: boundRunID, RunToken: localToken}})
	if err := peeridentity.Write("poo", peeridentity.Record{SessionID: "ses_configured", BrokerURL: front.URL, RunID: "hub-run", RunToken: hubToken}); err != nil {
		t.Fatal(err)
	}
	var out, stderr bytes.Buffer
	if code := runDeclared(boundCommandArgs("message", socket, "--action=tell", "--target=operator", "--message=hello"), &out, &stderr); code != 0 {
		t.Fatalf("tell failed (exit %d): stdout=%s stderr=%s", code, &out, &stderr)
	}
	got, err := hub.DrainAgentMessages(messaging.OperatorRunID, 0)
	if err != nil || len(got) != 1 || got[0].FromRunID != "hub-run" {
		t.Fatalf("hub operator inbox = %+v, %v", got, err)
	}
	if got, err := local.DrainAgentMessages(messaging.OperatorRunID, 0); err != nil || len(got) != 0 {
		t.Fatalf("local operator inbox = %+v, %v", got, err)
	}
}
