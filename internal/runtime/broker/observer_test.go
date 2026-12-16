package broker

import (
	"bytes"
	"encoding/json"
	"net/http"
	"testing"
)

// TestObserverTokenReadsRosterAndLastTurnWithoutBeingARun pins the read-only
// observer seam: a bearer credential that reads the roster and recorded last
// turns without registering a run, holding a lease, or authorizing writes.
func TestObserverTokenReadsRosterAndLastTurnWithoutBeingARun(t *testing.T) {
	b := New("")
	const observerToken = "observer-secret"
	b.SetObserverToken(observerToken)
	if err := b.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = b.Stop() })

	if _, err := b.CreateRun("rt_1", "first"); err != nil {
		t.Fatalf("create rt_1: %v", err)
	}
	if _, err := b.CreateRun("rt_2", "second"); err != nil {
		t.Fatalf("create rt_2: %v", err)
	}
	if err := b.SetLastAgentMessage("rt_1", "finished the review", "end_turn", false); err != nil {
		t.Fatalf("set last message: %v", err)
	}

	req, err := http.NewRequest(http.MethodGet, b.URL()+"/sessions", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+observerToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("observer sessions: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("observer sessions status = %d", resp.StatusCode)
	}
	var listing struct {
		Sessions []SessionInfo `json:"sessions"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&listing); err != nil {
		t.Fatalf("decode sessions: %v", err)
	}
	if len(listing.Sessions) != 2 {
		t.Fatalf("observer sees %d sessions, want 2 (observer must not appear as a run)", len(listing.Sessions))
	}
	for _, row := range listing.Sessions {
		if row.RunID != "rt_1" && row.RunID != "rt_2" {
			t.Fatalf("unexpected observer-visible run %q", row.RunID)
		}
	}

	lastReq, err := http.NewRequest(http.MethodGet, b.URL()+"/last_message?target=rt_1", nil)
	if err != nil {
		t.Fatal(err)
	}
	lastReq.Header.Set("Authorization", "Bearer "+observerToken)
	lastResp, err := http.DefaultClient.Do(lastReq)
	if err != nil {
		t.Fatalf("observer last_message: %v", err)
	}
	defer lastResp.Body.Close()
	if lastResp.StatusCode != http.StatusOK {
		t.Fatalf("observer last_message status = %d", lastResp.StatusCode)
	}
	var last map[string]any
	if err := json.NewDecoder(lastResp.Body).Decode(&last); err != nil {
		t.Fatalf("decode last_message: %v", err)
	}
	if last["final_output"] != "finished the review" {
		t.Fatalf("final_output = %v, want finished the review", last["final_output"])
	}

	// Without the observer bearer, the same read is still refused.
	unauthResp, err := http.Get(b.URL() + "/sessions")
	if err != nil {
		t.Fatal(err)
	}
	unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated sessions status = %d, want 401", unauthResp.StatusCode)
	}

	// The observer token cannot publish a turn or rename as a run.
	publishReq, err := http.NewRequest(http.MethodPost, b.URL()+"/last_message", bytes.NewReader([]byte(`{"final_output":"x"}`)))
	if err != nil {
		t.Fatal(err)
	}
	publishReq.Header.Set("Authorization", "Bearer "+observerToken)
	publishResp, err := http.DefaultClient.Do(publishReq)
	if err != nil {
		t.Fatal(err)
	}
	publishResp.Body.Close()
	if publishResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("observer publish status = %d, want 401", publishResp.StatusCode)
	}
}
