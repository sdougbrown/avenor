package broker

import (
	"bytes"
	"encoding/json"
	"net/http"
	"testing"
)

func registerConversation(t *testing.T, b *Broker, id, node, session string) int {
	t.Helper()
	raw, _ := json.Marshal(map[string]any{"peer": true, "run_id": id, "token": "secret-" + id, "backend": "poo", "session_id": session, "node_token": node, "node_id": "spoofed"})
	res, err := http.Post(b.URL()+"/register", "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	return res.StatusCode
}
func TestRegistrationPinsEnrollmentAndNativeSession(t *testing.T) {
	b, _ := startParentBroker(t)
	b.SetNodeTokenVerifier(func(s string) bool { return s == "one" || s == "two" })
	for _, tt := range []struct {
		node, session string
		status        int
	}{{"one", "thread", 200}, {"one", "thread", 200}, {"two", "thread", 409}, {"one", "other", 409}} {
		if got := registerConversation(t, b, "peer", tt.node, tt.session); got != tt.status {
			t.Errorf("%+v: got %d", tt, got)
		}
	}
	if code, _ := b.RecordHeartbeat("peer", "secret-peer", &RunActivity{Backend: "poo", SessionID: "other", Status: "idle"}); code != 403 {
		t.Errorf("rebound by heartbeat: %d", code)
	}
	claims := b.ParentRunClaims()
	if len(claims) != 1 || claims[0].SessionID != "thread" || claims[0].Backend != "poo" {
		t.Fatalf("claims: %+v", claims)
	}
}
