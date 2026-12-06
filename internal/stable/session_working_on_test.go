package stable

import (
	"context"
	"testing"

	"github.com/sdougbrown/avenor/internal/messaging"
)

// TestSessionWorkingOnLevelsAndRule pins the blurb authority: the owner may
// publish only the supervisor session's blurb, a broker caller only its own,
// and a blurb the shared rule refuses never reaches the record.
func TestSessionWorkingOnLevelsAndRule(t *testing.T) {
	t.Parallel()
	sup, _ := newStage2Supervisor(t, 4)

	result, err := sup.SessionWorkingOn(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, "", "Wrangling the supervisor feed")
	if err != nil {
		t.Fatalf("owner update: %v", err)
	}
	if result.RunID != messaging.SupervisorRunID || result.WorkingOn != "Wrangling the supervisor feed" || result.UpdatedAt <= 0 {
		t.Fatalf("owner update result = %+v", result)
	}

	if _, err := sup.broker.CreateRun("rt_a", "label-a"); err != nil {
		t.Fatalf("create run: %v", err)
	}
	own, err := sup.SessionWorkingOn(messaging.Caller{Kind: messaging.CallerBroker, RunID: "rt_a"}, "", "Sweeping the test matrix")
	if err != nil {
		t.Fatalf("broker self update: %v", err)
	}
	if own.RunID != "rt_a" || own.WorkingOn != "Sweeping the test matrix" {
		t.Fatalf("broker self update result = %+v", own)
	}

	if _, err := sup.SessionWorkingOn(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, "rt_a", "hijack"); err == nil {
		t.Fatal("the owner updated another run's blurb")
	}
	if _, err := sup.SessionWorkingOn(messaging.Caller{Kind: messaging.CallerBroker, RunID: "rt_a"}, "supervisor", "spoof"); err == nil {
		t.Fatal("a broker caller updated the supervisor's blurb")
	}

	if _, err := sup.SessionWorkingOn(messaging.Caller{Kind: messaging.CallerBroker, RunID: "rt_a"}, "", ""); err != nil {
		t.Fatalf("clear: %v", err)
	}
	if blurb := readSessionBlurb(t, sup, "rt_a"); blurb.WorkingOn != "" || blurb.WorkingOnAt != 0 {
		t.Fatalf("rt_a blurb after clear = %+v", blurb)
	}
	if blurb := readSessionBlurb(t, sup, messaging.SupervisorRunID); blurb.WorkingOn != "Wrangling the supervisor feed" {
		t.Fatalf("supervisor blurb untouched by rt_a's clear = %+v", blurb)
	}

	long := ""
	for i := 0; i < 60; i++ {
		long += "0123456789"
	}
	if _, err := sup.SessionWorkingOn(messaging.Caller{Kind: messaging.CallerBroker, RunID: "rt_a"}, "", long); err == nil {
		t.Fatal("an over-long blurb was accepted")
	}
	if _, err := sup.SessionWorkingOn(messaging.Caller{Kind: messaging.CallerBroker, RunID: "rt_a"}, "", "bad\u200bblurb"); err == nil {
		t.Fatal("a blurb with a zero-width character was accepted")
	}
	if info := readSessionBlurb(t, sup, "rt_a"); info.WorkingOn != "" {
		t.Fatalf("refused blurbs left one behind: %+v", info)
	}
}

// readSessionBlurb reads one run's record through the listing path a peer
// reads, so the test sees what discovery sees rather than the broker's
// internal copy.
func readSessionBlurb(t *testing.T, sup *Supervisor, runID string) messaging.PeerRecord {
	t.Helper()
	transport := sup.broker.MessengerTransport()
	pre, err := transport.Preflight(context.Background())
	if err != nil {
		t.Fatalf("preflight: %v", err)
	}
	peers, err := transport.Peers(context.Background(), messaging.PeersRequest{Sender: messaging.Identity{RunID: runID}, Generation: pre.Generation})
	if err != nil {
		t.Fatalf("list peers: %v", err)
	}
	records, err := messaging.PeerListing(peers.Peers, nil)
	if err != nil {
		t.Fatalf("decode peers: %v", err)
	}
	for _, record := range records {
		if record.RunID == runID {
			return record
		}
	}
	t.Fatalf("run %q is not in the listing", runID)
	return messaging.PeerRecord{}
}
