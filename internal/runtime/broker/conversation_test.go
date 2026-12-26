package broker

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"

	"github.com/sdougbrown/avenor/internal/messaging"
)

type roster struct {
	Sessions      []SessionInfo            `json:"sessions"`
	Conversations []messaging.Conversation `json:"conversations"`
}

func readRoster(t *testing.T, b *Broker) roster {
	t.Helper()
	b.SetObserverToken("observer")
	req, err := http.NewRequest("GET", b.URL()+"/sessions", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer observer")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var rows roster
	if err := json.NewDecoder(res.Body).Decode(&rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestConversationNodeFromVerifiedRegistration(t *testing.T) {
	b := peerBroker(t)
	b.SetLocalNode("hub")
	body := map[string]any{
		"run_id": "direct", "token": "secret", "peer": true, "backend": "poo", "session_id": "thread",
		"node_token": testLinkToken, "node": "forged", "node_id": "forged",
	}
	for _, label := range []string{"", "grace", "renamed"} {
		lookups := 0
		b.SetNodeAuthenticator(func(token string) (string, bool) {
			lookups++
			if token == testLinkToken {
				return label, true
			}
			return "", false
		})
		code, answer := peerPost(t, b, "/register", body)
		if node, ok := answer["node"]; code != 200 || ok != (label != "") || ok && node != label {
			t.Fatalf("register %q: %d %+v", label, code, answer)
		}
		if lookups != 1 {
			t.Fatalf("registration with label %q performed %d credential lookups, want 1", label, lookups)
		}
		rows := readRoster(t, b).Conversations
		if len(rows) != 1 || rows[0].Node != label || rows[0].NodeID != enrollmentID(testLinkToken) {
			t.Fatalf("registration with label %q: %+v", label, rows)
		}
	}
}

func TestRegistrationAndAttachLocalNode(t *testing.T) {
	for _, label := range []string{"", "hub"} {
		b := peerBroker(t)
		b.SetLocalNode(label)
		check := func(route string, body map[string]any) {
			t.Helper()
			code, answer := peerPost(t, b, route, body)
			if node, ok := answer["node"]; code != 200 || ok != (label != "") || ok && node != label {
				t.Fatalf("%s: %d %+v", route, code, answer)
			}
		}
		for range 2 {
			check("/register", map[string]any{"run_id": "direct", "token": "secret", "node": "forged"})
		}
		if _, err := b.CreateRun("child", "child"); err != nil {
			t.Fatal(err)
		}
		grant, ok := b.MintAttach("child")
		if !ok {
			t.Fatal("no grant")
		}
		check("/attach", map[string]any{"run_id": "child", "token": grant})
	}
}

func TestConversationNodeFromParentRegistration(t *testing.T) {
	b, _ := startParentBroker(t)
	b.SetLocalNode("hub")
	for _, label := range []string{"", "grace"} {
		lookups := 0
		b.SetNodeAuthenticator(func(token string) (string, bool) {
			lookups++
			if token == testLinkToken {
				return label, true
			}
			return "", false
		})
		res := postParentRegister(t, b.Addr(), map[string]any{
			"child_id": "branch", "endpoint": "http://child-a", "generation": "gen",
			"node": "forged", "node_id": "forged",
			"runs": []map[string]string{{"run_id": "child", "kind": "child", "node": "forged", "node_id": "forged"}},
		})
		res.Body.Close()
		if res.StatusCode != http.StatusOK {
			t.Fatal(res.StatusCode)
		}
		if lookups != 1 {
			t.Fatalf("branch with label %q performed %d credential lookups, want 1", label, lookups)
		}
		rows := readRoster(t, b).Conversations
		if len(rows) != 1 || rows[0].Node != label || rows[0].NodeID != enrollmentID(testLinkToken) {
			t.Fatalf("branch with label %q: %+v", label, rows)
		}
	}
}

func TestConversationLocalNodeFallback(t *testing.T) {
	b := peerBroker(t)
	b.SetLocalNode("rocky")
	if code := registerConversation(t, b, "local", "", "thread"); code != http.StatusOK {
		t.Fatal(code)
	}
	raw, _ := json.Marshal(map[string]any{
		"run_id": "remote-unenrolled", "token": "secret", "peer": true, "backend": "poo", "session_id": "remote-thread",
	})
	req := httptest.NewRequest(http.MethodPost, "/register", bytes.NewReader(raw))
	req.RemoteAddr = "192.0.2.10:54321"
	rec := httptest.NewRecorder()
	b.handleRegister(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("remote un-enrolled /register status = %d", rec.Code)
	}
	rows := readRoster(t, b).Conversations
	if len(rows) != 2 {
		t.Fatalf("conversations = %+v, want 2", rows)
	}
	gotBySession := map[string]string{}
	for _, row := range rows {
		gotBySession[row.SessionID] = row.Node
	}
	if gotBySession["thread"] != "rocky" || gotBySession["remote-thread"] != "" {
		t.Fatalf("nodes by session = %+v, want local=rocky and remote-unenrolled empty", gotBySession)
	}
}

func TestConversationReconnectDoesNotPromoteBranchAlias(t *testing.T) {
	b, _ := startParentBroker(t)
	b.SetNodeTokenVerifier(func(s string) bool { return s == testLinkToken })
	for _, id := range []string{"old", "current"} {
		if got := registerConversation(t, b, id, testLinkToken, "thread"); got != 200 {
			t.Fatal(got)
		}
	}
	resp := postParentRegister(t, b.Addr(), map[string]any{"child_id": "branch", "endpoint": "http://child-a", "generation": "gen", "runs": []messaging.RunClaim{{RunID: "uuid", Kind: "native", Backend: "poo", SessionID: "thread", LastMessageAt: 123, Label: "human title", HarnessNamed: true}}})
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	read := func() messaging.Conversation {
		t.Helper()
		rows := readRoster(t, b)
		if len(rows.Conversations) != 1 {
			t.Fatalf("conversations = %+v", rows.Conversations)
		}
		return rows.Conversations[0]
	}
	first := read()
	if first.TellTarget == nil || *first.TellTarget != "current" || first.LastMessageTarget == nil || *first.LastMessageTarget != "uuid@branch" || first.Label != "human title" {
		t.Fatalf("conversation = %+v", first)
	}
	for _, id := range []string{"old", "current"} {
		if code, _ := peerPost(t, b, "/retire", map[string]any{"run_id": id, "token": "secret-" + id}); code != 200 {
			t.Fatal(code)
		}
	}
	if stale := read(); stale.ConversationID != first.ConversationID || stale.TellTarget != nil {
		t.Fatalf("stale = %+v", stale)
	}
	if got := registerConversation(t, b, "replacement", testLinkToken, "thread"); got != 200 {
		t.Fatal(got)
	}
	if live := read(); live.ConversationID != first.ConversationID || live.TellTarget == nil || *live.TellTarget != "replacement" {
		t.Fatalf("replacement = %+v", live)
	}
}

func TestConversationChildKeysSurviveRefreshButNotBranchRestart(t *testing.T) {
	b, _ := startParentBroker(t)
	claim := func(gen string) string {
		t.Helper()
		res := postParentRegister(t, b.Addr(), map[string]any{"child_id": "branch", "generation": gen, "endpoint": "http://child-a", "runs": []messaging.RunClaim{{RunID: "rt_1", Kind: "child"}}})
		res.Body.Close()
		rows := readRoster(t, b)
		if len(rows.Conversations) != 1 {
			t.Fatalf("rows: %+v", rows)
		}
		return rows.Conversations[0].ConversationID
	}
	id := claim("one")
	if id != claim("one") || id == claim("two") {
		t.Fatal("run key does not distinguish the owning broker generation")
	}
}

func TestLegacySessionDecoderReadsAdditiveRoster(t *testing.T) {
	b := peerBroker(t)
	if code := registerConversation(t, b, "legacy", "", "native"); code != 200 {
		t.Fatal(code)
	}
	req, _ := http.NewRequest("GET", b.URL()+"/sessions", nil)
	b.SetObserverToken("observer")
	req.Header.Set("Authorization", "Bearer observer")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var legacy struct {
		Sessions   []json.RawMessage `json:"sessions"`
		Generation string            `json:"generation"`
		Protocol   int               `json:"messaging_protocol"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&legacy); err != nil {
		t.Fatal(err)
	}
	if len(legacy.Sessions) != 1 || legacy.Generation == "" || legacy.Protocol != messaging.ProtocolVersion {
		t.Fatalf("legacy roster = %+v", legacy)
	}
	var record map[string]any
	if err := json.Unmarshal(legacy.Sessions[0], &record); err != nil || record["run_id"] != "legacy" || record["node_id"] != nil || record["conversation_id"] != nil || record["tell_target"] != nil {
		t.Fatalf("legacy record = %v (%v)", record, err)
	}
}

func TestConversationRosterKeepsRoutesButCountsOneNativeInbox(t *testing.T) {
	b, _ := startParentBroker(t)
	b.SetNodeTokenVerifier(func(s string) bool { return s == testLinkToken || s == "other" })
	if code := registerConversation(t, b, "direct", testLinkToken, "thread"); code != 200 {
		t.Fatal(code)
	}
	if code, _ := b.RecordHeartbeat("direct", "secret-direct", &RunActivity{Backend: "poo", SessionID: "thread", Dir: "/project", Status: "running", PendingPermission: true}); code != 200 {
		t.Fatal(code)
	}
	runs := []map[string]any{{"run_id": "supervisor", "label": "Freshy-derby"}, {"run_id": "alias", "kind": "native", "session_id": "thread", "backend": "poo", "status": "idle", "label": "uuid"}, {"run_id": "rt_1", "kind": "child", "parent_run_id": "alias@branch", "session_id": "thread", "backend": "poo", "status": "running"}}
	post := func() {
		res := postParentRegister(t, b.Addr(), map[string]any{"child_id": "branch", "generation": "gen", "endpoint": "http://child-a", "runs": runs})
		res.Body.Close()
		if res.StatusCode != 200 {
			t.Fatal(res.StatusCode)
		}
	}
	post()
	first := readRoster(t, b)
	if len(first.Sessions) != 4 || len(first.Conversations) != 2 {
		t.Fatalf("roster = %+v", first)
	}
	var native, child messaging.Conversation
	for _, c := range first.Conversations {
		if c.Kind == "native" {
			native = c
		} else {
			child = c
		}
	}
	if native.ConversationID == "" || native.NodeID == "" || native.NodeID == "spoofed" || native.NodeID == testLinkToken || native.TellTarget == nil || *native.TellTarget != "direct" || !slices.Equal(native.RunIDs, []string{"alias@branch", "direct"}) || native.Dir != "/project" || !native.PendingPermission || native.Status != "running" || native.ActivityAt == 0 {
		t.Fatalf("native: %+v", native)
	}
	if child.Kind != "child" || child.ParentConversationID != native.ConversationID || child.NodeID != native.NodeID || child.ConversationID == native.ConversationID {
		t.Fatalf("child: %+v", child)
	}
	slices.Reverse(runs)
	post()
	second := readRoster(t, b)
	for i := range first.Conversations {
		first.Conversations[i].LastSeen = 0
		second.Conversations[i].LastSeen = 0
	}
	if !reflect.DeepEqual(first.Conversations, second.Conversations) {
		t.Fatalf("reordered: %+v", second.Conversations)
	}
	if code := registerConversation(t, b, "other", "other", "thread"); code != 200 {
		t.Fatal(code)
	}
	if got := readRoster(t, b); len(got.Conversations) != 3 {
		t.Fatalf("different enrollments merged: %+v", got)
	}
}

func TestSessionsServesLastMessageTimesOnlyForBranchListing(t *testing.T) {
	b, _ := startParentBroker(t)
	if _, _, err := b.EnsureRun("run-1", "alpha"); err != nil {
		t.Fatal(err)
	}
	if err := b.SetLastAgentMessage("run-1", "done", "end_turn", false); err != nil {
		t.Fatal(err)
	}
	b.SetObserverToken("observer")

	fetch := func(branchHeader string) map[string]int64 {
		t.Helper()
		req, err := http.NewRequest("GET", b.URL()+"/sessions", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer observer")
		if branchHeader != "" {
			req.Header.Set(messaging.HeaderBranchListing, branchHeader)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var body struct {
			LastMessageTimes map[string]int64 `json:"last_message_times"`
		}
		if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		return body.LastMessageTimes
	}

	if got := fetch(""); got != nil {
		t.Fatalf("plain /sessions included last_message_times: %v", got)
	}
	stamps := fetch("1")
	if stamps["run-1"] <= 0 {
		t.Fatalf("branch-listing /sessions missing positive timestamp for run-1: %v", stamps)
	}
}

// Go surfaces read a run's status to decide whether it can take a message;
// TypeScript and the plugin hook read tell_target. The two must agree for every
// status the broker accepts.
func TestTellTargetAgreesWithRunLiveness(t *testing.T) {
	for _, status := range []string{"running", "idle", "ended"} {
		b := peerBroker(t)
		id := map[string]any{"run_id": "host", "token": "secret", "peer": true, "backend": "poo", "session_id": "thread"}
		if code, answer := peerPost(t, b, "/register", id); code != 200 {
			t.Fatalf("register: %d %+v", code, answer)
		}
		id["status"] = status
		if code, answer := peerPost(t, b, "/heartbeat", id); code != 200 {
			t.Fatalf("heartbeat %s: %d %+v", status, code, answer)
		}
		rows := readRoster(t, b)
		if len(rows.Conversations) != 1 || len(rows.Sessions) != 1 || rows.Sessions[0].Status != status {
			t.Fatalf("%s: %+v", status, rows)
		}
		live := messaging.PeerRunFacts(messaging.PeerRecord{Status: rows.Sessions[0].Status}).Live
		if target := rows.Conversations[0].TellTarget != nil; target != live {
			t.Errorf("%s: tell target present = %t, live = %t", status, target, live)
		}
	}
}
