package broker

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
)

// TestWorkingOnEndpointPublishesAndClears drives the one endpoint a run's
// blurb is written through: the caller publishes, replaces, and clears its own
// blurb, and every listing after each write carries what the last write left.
func TestWorkingOnEndpointPublishesAndClears(t *testing.T) {
	b := New("")
	if err := b.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer b.Stop()
	token, err := b.CreateRun("rt_1", "worker")
	if err != nil {
		t.Fatalf("create run: %v", err)
	}
	if _, err := b.SetWorkingOn("rt_1", ""); err != nil {
		t.Fatalf("prime blurb: %v", err)
	}

	status, body := postAuthBroker(t, b.Addr(), "/working_on", "rt_1", token, map[string]any{"working_on": "Updating the peer feed"})
	if status != http.StatusOK {
		t.Fatalf("publish status = %d, body %v", status, body)
	}
	if body["run_id"] != "rt_1" || body["working_on"] != "Updating the peer feed" {
		t.Fatalf("publish body = %v", body)
	}
	if stamped, ok := body["working_on_updated_at"].(float64); !ok || stamped <= 0 {
		t.Fatalf("publish body carries no stamp: %v", body)
	}
	sessions := b.sessions()
	if len(sessions) != 1 || sessions[0].WorkingOn != "Updating the peer feed" || sessions[0].WorkingOnAt <= 0 {
		t.Fatalf("sessions after publish = %+v", sessions)
	}

	// A replace is a second publish: the stamp moves with the text.
	status, body = postAuthBroker(t, b.Addr(), "/working_on", "rt_1", token, map[string]any{"working_on": "Reviewing the schema"})
	if status != http.StatusOK || body["working_on"] != "Reviewing the schema" {
		t.Fatalf("replace = %d %v", status, body)
	}
	if got := b.sessions()[0].WorkingOn; got != "Reviewing the schema" {
		t.Fatalf("blurb after replace = %q", got)
	}

	// An omitted blurb clears, and the cleared record and response carry no
	// stamp.
	status, body = postAuthBroker(t, b.Addr(), "/working_on", "rt_1", token, map[string]any{})
	if status != http.StatusOK || body["working_on"] != "" {
		t.Fatalf("clear = %d %v", status, body)
	}
	if stamped, ok := body["working_on_updated_at"].(float64); !ok || stamped != 0 {
		t.Fatalf("clear response stamp = %v, want 0", body["working_on_updated_at"])
	}
	info := b.sessions()[0]
	if info.WorkingOn != "" || info.WorkingOnAt != 0 {
		t.Fatalf("session after clear = %+v", info)
	}
}

// TestWorkingOnEndpointIsSelfOnly pins the write's one permission row: a run
// may publish only its own blurb, and a blurb the shared rule refuses never
// reaches the record.
func TestWorkingOnEndpointIsSelfOnly(t *testing.T) {
	b := New("")
	if err := b.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer b.Stop()
	tokenA, err := b.CreateRun("rt_a", "worker-a")
	if err != nil {
		t.Fatalf("create run a: %v", err)
	}
	if _, err := b.CreateRun("rt_b", "worker-b"); err != nil {
		t.Fatalf("create run b: %v", err)
	}

	status, body := postAuthBroker(t, b.Addr(), "/working_on", "rt_b", tokenA, map[string]any{"working_on": "hijack"})
	if status == http.StatusOK {
		t.Fatalf("publish with another run's id succeeded: %v", body)
	}
	for _, info := range b.sessions() {
		if info.RunID == "rt_b" && info.WorkingOn != "" {
			t.Fatalf("cross-run publish left a blurb: %+v", info)
		}
	}

	status, body = postAuthBroker(t, b.Addr(), "/working_on", "rt_a", tokenA, map[string]any{"working_on": "bad\u202Etext\nline"})
	if status != http.StatusBadRequest || body["code"] != "invalid-working-on" {
		t.Fatalf("invalid blurb = %d %v, want 400 invalid-working-on", status, body)
	}
	if got := b.sessions(); len(got) != 2 {
		t.Fatalf("sessions = %d, want both runs listed", len(got))
	}
	for _, info := range b.sessions() {
		if info.WorkingOn != "" {
			t.Fatalf("refused writes left a blurb on %s: %+v", info.RunID, info)
		}
	}
}

// TestWorkingOnLengthCountsRawInput pins the one length rule a blurb is
// admitted by: the raw input's rune count is what the limit bounds, matching
// the published schema's maxLength, so a padded input whose trimmed text
// would fit is refused all the same.
func TestWorkingOnLengthCountsRawInput(t *testing.T) {
	b := New("")
	if err := b.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer b.Stop()
	token, err := b.CreateRun("rt_1", "worker")
	if err != nil {
		t.Fatalf("create run: %v", err)
	}

	status, body := postAuthBroker(t, b.Addr(), "/working_on", "rt_1", token, map[string]any{"working_on": strings.Repeat("a", messaging.MaxWorkingOnRunes) + " "})
	if status != http.StatusBadRequest || body["code"] != "invalid-working-on" {
		t.Fatalf("input one rune past the limit = %d %v, want 400 invalid-working-on", status, body)
	}
	if info := b.sessions()[0]; info.WorkingOn != "" {
		t.Fatalf("refused blurb stored: %+v", info)
	}

	// An input within the limit stores trimmed: the trim serves the stored
	// value, never the count.
	status, body = postAuthBroker(t, b.Addr(), "/working_on", "rt_1", token, map[string]any{"working_on": "  " + strings.Repeat("a", messaging.MaxWorkingOnRunes-4) + "  "})
	if status != http.StatusOK || body["working_on"] != strings.Repeat("a", messaging.MaxWorkingOnRunes-4) {
		t.Fatalf("padded in-limit blurb = %d %v, want 200 with trimmed text", status, body)
	}
}

// TestWorkingOnListingHidesRetiredPeer pins the discovery rule a blurb never
// outranks: a peer whose lease has lapsed is retired, and its record — blurb
// included — stops appearing in the listing the search reads.
func TestWorkingOnListingHidesRetiredPeer(t *testing.T) {
	b := New("")
	if _, err := b.CreateRun("rt_1", "worker"); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if _, err := b.SetWorkingOn("rt_1", "Updating the peer feed"); err != nil {
		t.Fatalf("publish blurb: %v", err)
	}
	b.mu.Lock()
	st := b.runs["rt_1"]
	st.peer = true
	st.peerDeadline = time.Now().Add(-time.Second)
	b.mu.Unlock()

	if sessions := b.sessions(); len(sessions) != 0 {
		t.Fatalf("retired peer still listed: %+v", sessions)
	}
}
