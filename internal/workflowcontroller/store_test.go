package workflowcontroller

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/workflow"
)

// fakeClock is a manual clock for driving lease expiry in tests.
type fakeClock struct {
	cur time.Time
}

func (c *fakeClock) Now() time.Time { return c.cur }

func (c *fakeClock) Advance(d time.Duration) { c.cur = c.cur.Add(d) }

func newTestStore(t *testing.T) (*ControllerStore, *fakeClock) {
	t.Helper()
	clock := &fakeClock{cur: time.Date(2025, 3, 4, 5, 6, 7, 0, time.UTC)}
	return NewStoreWithClock(t.TempDir(), clock.Now), clock
}

// readEvents returns the events stored in an NDJSON event log, failing the
// test on an unreadable or malformed line.
func readEvents(t *testing.T, path string) []ControllerEvent {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read events: %v", err)
	}
	var events []ControllerEvent
	for _, line := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var e ControllerEvent
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatalf("unmarshal event line %q: %v", line, err)
		}
		events = append(events, e)
	}
	return events
}

// eventKinds reads a controller's event log and returns the kinds in order.
func eventKinds(t *testing.T, s *ControllerStore, controllerID string) []string {
	t.Helper()
	var kinds []string
	for _, e := range readEvents(t, s.eventsPath(controllerID)) {
		kinds = append(kinds, e.Kind)
	}
	return kinds
}

func eventReasons(t *testing.T, s *ControllerStore, controllerID, kind string) []string {
	t.Helper()
	var reasons []string
	for _, e := range readEvents(t, s.eventsPath(controllerID)) {
		if e.Kind == kind {
			reasons = append(reasons, e.Reason)
		}
	}
	return reasons
}

func mustCreate(t *testing.T, s *ControllerStore, id string, maxInflight int) ControllerRecord {
	t.Helper()
	rec, err := s.Create(id, maxInflight)
	if err != nil {
		t.Fatalf("create %s: %v", id, err)
	}
	return rec
}

func mustEnable(t *testing.T, s *ControllerStore, id string) ControllerRecord {
	t.Helper()
	rec, err := s.SetDesiredState(id, DesiredEnabled, "")
	if err != nil {
		t.Fatalf("enable %s: %v", id, err)
	}
	return rec
}

func mustAcquire(t *testing.T, s *ControllerStore, id, owner string) ControllerRecord {
	t.Helper()
	rec, acquired, err := s.AcquireLease(id, owner)
	if err != nil || !acquired {
		t.Fatalf("acquire %s for %s: acquired=%v err=%v", id, owner, acquired, err)
	}
	return rec
}

// TestCreateKeepsControllerStatePrivate proves a created controller directory is
// owner-only: it holds the controller's snapshots and event log, and creating it
// can create the shared workflow root.
func TestCreateKeepsControllerStatePrivate(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)
	mustCreate(t, s, "alpha", 1)
	info, err := os.Stat(s.controllerDir("alpha"))
	if err != nil {
		t.Fatalf("stat controller dir: %v", err)
	}
	if runtime.GOOS != "windows" {
		if got := info.Mode().Perm(); got != workflow.StateDirPerm {
			t.Fatalf("controller dir mode = %o, want %o", got, workflow.StateDirPerm)
		}
	}
	// The projection is derived, but it lives beside owner-only state, so it
	// must not be readable by other local users either.
	projPath := filepath.Join(s.controllerDir("alpha"), "controller.md")
	projInfo, err := os.Stat(projPath)
	if err != nil {
		t.Fatalf("stat controller projection: %v", err)
	}
	if runtime.GOOS != "windows" {
		if got := projInfo.Mode().Perm(); got != workflow.StateFilePerm {
			t.Fatalf("controller projection mode = %o, want %o", got, workflow.StateFilePerm)
		}
	}

	// A projection an earlier version wrote readable must be tightened the next
	// time the store re-renders it, not only when it is first created.
	if err := os.Chmod(projPath, 0o644); err != nil {
		t.Fatalf("chmod projection: %v", err)
	}
	if _, err := s.SetDesiredState("alpha", DesiredEnabled, ""); err != nil {
		t.Fatalf("enable: %v", err)
	}
	projInfo, err = os.Stat(projPath)
	if err != nil {
		t.Fatalf("stat re-rendered projection: %v", err)
	}
	if runtime.GOOS != "windows" {
		if got := projInfo.Mode().Perm(); got != workflow.StateFilePerm {
			t.Fatalf("re-rendered projection mode = %o, want %o", got, workflow.StateFilePerm)
		}
	}

	// The event log carries prompts and request tokens, so a legacy readable log
	// must be tightened on the next append.
	logPath := s.eventsPath("alpha")
	if err := os.Chmod(logPath, 0o644); err != nil {
		t.Fatalf("chmod event log: %v", err)
	}
	if _, err := s.SetDesiredState("alpha", DesiredDisabled, "privacy test"); err != nil {
		t.Fatalf("disable: %v", err)
	}
	logInfo, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("stat event log: %v", err)
	}
	if runtime.GOOS != "windows" {
		if got := logInfo.Mode().Perm(); got != workflow.StateFilePerm {
			t.Fatalf("event log mode = %o, want %o", got, workflow.StateFilePerm)
		}
	}
}

func TestCreateIdempotentAndConflict(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)

	first := mustCreate(t, s, "alpha", 4)
	again, err := s.Create("alpha", 4)
	if err != nil {
		t.Fatalf("idempotent re-create: %v", err)
	}
	if again.ControllerID != first.ControllerID || again.MaxInflight != first.MaxInflight ||
		again.Revision != first.Revision || !again.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("re-create returned a different record: %+v vs %+v", again, first)
	}
	if got := len(eventKinds(t, s, "alpha")); got != 1 {
		t.Fatalf("re-create appended events, log has %d lines", got)
	}

	if _, err := s.Create("alpha", 9); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting re-create: got err=%v, want ErrConflict", err)
	}
}

func TestCreateValidation(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)
	for _, id := range []string{"", "a/b", ".hidden", "sp ace"} {
		if _, err := s.Create(id, 1); !errors.Is(err, ErrInvalidController) {
			t.Fatalf("Create(%q): got err=%v, want ErrInvalidController", id, err)
		}
	}
	for _, n := range []int{0, -1} {
		if _, err := s.Create("ok", n); !errors.Is(err, ErrInvalidController) {
			t.Fatalf("Create max_inflight %d: got err=%v, want ErrInvalidController", n, err)
		}
	}
}

func TestCompetingLeadersSequential(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	s1 := NewStoreWithClock(root, time.Now)
	s2 := NewStoreWithClock(root, time.Now)
	mustEnable(t, s1, mustCreate(t, s1, "alpha", 2).ControllerID)

	rec1 := mustAcquire(t, s1, "alpha", "owner-1")
	epoch1 := rec1.OwnerEpoch

	rec2, acquired, err := s2.AcquireLease("alpha", "owner-2")
	if err != nil {
		t.Fatalf("second acquire: %v", err)
	}
	if acquired {
		t.Fatal("second acquire succeeded while lease unexpired")
	}
	if rec2.Leader == nil || rec2.Leader.OwnerID != "owner-1" {
		t.Fatalf("second acquire did not observe the live lease: %+v", rec2.Leader)
	}

	if _, err := s1.ReleaseLease("alpha", rec1.Leader.LeaseID, epoch1); err != nil {
		t.Fatalf("release: %v", err)
	}
	rec2, acquired, err = s2.AcquireLease("alpha", "owner-2")
	if err != nil || !acquired {
		t.Fatalf("acquire after release: acquired=%v err=%v", acquired, err)
	}
	if rec2.Leader.OwnerID != "owner-2" || rec2.Leader.OwnerEpoch != epoch1+1 {
		t.Fatalf("unexpected new lease: %+v", rec2.Leader)
	}
}

// TestConcurrentCompetingLeaders hammers one controller through two store
// handles on the same root with a shared fake clock. Each round expires the
// current lease, then races AcquireLease across both handles: exactly one
// winner per round, owner epochs strictly increase across rounds, and the
// event log has no duplicate sequence numbers. A no-op lockFile would let
// two racers both read the same revision and both "acquire".
func TestConcurrentCompetingLeaders(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	clock := &fakeClock{cur: time.Date(2025, 3, 4, 5, 6, 7, 0, time.UTC)}
	s1 := NewStoreWithClock(root, clock.Now)
	s2 := NewStoreWithClock(root, clock.Now)
	mustEnable(t, s1, mustCreate(t, s1, "alpha", 1).ControllerID)

	const rounds = 5
	const racersPerHandle = 4
	lastEpoch := int64(0)
	for r := 0; r < rounds; r++ {
		clock.Advance(LeaseTTL + time.Second)
		var mu sync.Mutex
		winners := 0
		var winnerEpoch int64
		var wg sync.WaitGroup
		for h := 0; h < 2; h++ {
			s := s1
			if h == 1 {
				s = s2
			}
			for w := 0; w < racersPerHandle; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					owner := fmt.Sprintf("owner-%d-%d", r, w)
					rec, acquired, err := s.AcquireLease("alpha", owner)
					if err != nil {
						t.Errorf("round %d acquire: %v", r, err)
						return
					}
					if acquired {
						mu.Lock()
						winners++
						if rec.Leader.OwnerEpoch <= lastEpoch {
							t.Errorf("round %d: owner epoch %d not strictly greater than %d", r, rec.Leader.OwnerEpoch, lastEpoch)
						}
						if rec.Leader.OwnerEpoch > winnerEpoch {
							winnerEpoch = rec.Leader.OwnerEpoch
						}
						mu.Unlock()
					}
				}()
			}
		}
		wg.Wait()
		if winners != 1 {
			t.Fatalf("round %d: %d winners, want exactly 1", r, winners)
		}
		if winnerEpoch <= lastEpoch {
			t.Fatalf("round %d: winner epoch %d not strictly greater than %d", r, winnerEpoch, lastEpoch)
		}
		lastEpoch = winnerEpoch
	}

	rec, ok, err := s1.Get("alpha")
	if err != nil || !ok {
		t.Fatalf("final get: ok=%v err=%v", ok, err)
	}
	if rec.Leader == nil {
		t.Fatalf("no leader after hammering; lastEpoch=%d", lastEpoch)
	}
	if rec.Leader.OwnerEpoch != lastEpoch {
		t.Fatalf("final leader epoch = %d, want %d", rec.Leader.OwnerEpoch, lastEpoch)
	}

	// The durable event log must record one serialized history: sequence
	// numbers strictly increasing by one, with no duplicates. Interleaved
	// read-modify-write (a lost flock) shows up as duplicate or regressed
	// sequence numbers.
	data, err := os.ReadFile(s1.eventsPath("alpha"))
	if err != nil {
		t.Fatalf("read events: %v", err)
	}
	lastSeq := int64(0)
	seenSeq := map[int64]bool{}
	for i, line := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
		var e ControllerEvent
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatalf("unmarshal event line %d: %v", i, err)
		}
		if e.Seq != lastSeq+1 {
			t.Errorf("event %d: seq = %d, want %d", i, e.Seq, lastSeq+1)
		}
		if seenSeq[e.Seq] {
			t.Errorf("event %d: duplicate seq %d", i, e.Seq)
		}
		seenSeq[e.Seq] = true
		lastSeq = e.Seq
	}
}

func TestRenewReleaseCASConflicts(t *testing.T) {
	t.Parallel()
	s, clock := newTestStore(t)
	mustEnable(t, s, mustCreate(t, s, "alpha", 1).ControllerID)
	rec := mustAcquire(t, s, "alpha", "owner-1")
	epoch := rec.OwnerEpoch
	leaseID := rec.Leader.LeaseID

	if _, err := s.RenewLease("alpha", "wrong-lease", epoch); !errors.Is(err, ErrConflict) {
		t.Fatalf("renew with wrong lease id: got err=%v, want ErrConflict", err)
	}
	if _, err := s.RenewLease("alpha", leaseID, epoch-1); !errors.Is(err, ErrConflict) {
		t.Fatalf("renew with stale epoch: got err=%v, want ErrConflict", err)
	}
	if _, err := s.RenewLease("alpha", leaseID, epoch+1); !errors.Is(err, ErrConflict) {
		t.Fatalf("renew with future epoch: got err=%v, want ErrConflict", err)
	}
	if _, err := s.ReleaseLease("alpha", "wrong-lease", epoch); !errors.Is(err, ErrConflict) {
		t.Fatalf("release with wrong lease id: got err=%v, want ErrConflict", err)
	}
	if _, err := s.ReleaseLease("alpha", leaseID, epoch-1); !errors.Is(err, ErrConflict) {
		t.Fatalf("release with stale epoch: got err=%v, want ErrConflict", err)
	}

	// A successful release invalidates further CAS operations on the old lease.
	if _, err := s.ReleaseLease("alpha", leaseID, epoch); err != nil {
		t.Fatalf("release: %v", err)
	}
	if _, err := s.RenewLease("alpha", leaseID, epoch); !errors.Is(err, ErrConflict) {
		t.Fatalf("renew after release: got err=%v, want ErrConflict", err)
	}
	if _, err := s.ReleaseLease("alpha", leaseID, epoch); !errors.Is(err, ErrConflict) {
		t.Fatalf("double release: got err=%v, want ErrConflict", err)
	}

	// Re-acquire, let the lease expire, then release: an expired lease is
	// gone, not held, so the release is a conflict.
	rec = mustAcquire(t, s, "alpha", "owner-2")
	clock.Advance(LeaseTTL + time.Second)
	if _, err := s.ReleaseLease("alpha", rec.Leader.LeaseID, rec.OwnerEpoch); !errors.Is(err, ErrConflict) {
		t.Fatalf("release of expired lease: got err=%v, want ErrConflict", err)
	}
}

func TestDisableReleasesLiveLease(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)
	mustEnable(t, s, mustCreate(t, s, "alpha", 1).ControllerID)
	rec := mustAcquire(t, s, "alpha", "owner-1")
	epoch := rec.OwnerEpoch

	disabled, err := s.SetDesiredState("alpha", DesiredDisabled, "maintenance")
	if err != nil {
		t.Fatalf("disable: %v", err)
	}
	if disabled.Leader != nil {
		t.Fatalf("disable left a live lease: %+v", disabled.Leader)
	}
	if disabled.DisabledReason != "maintenance" {
		t.Fatalf("disabled reason not recorded: %q", disabled.DisabledReason)
	}

	// Idempotent disable: already disabled with no lease, no new events.
	before := len(eventKinds(t, s, "alpha"))
	if _, err := s.SetDesiredState("alpha", DesiredDisabled, "maintenance"); err != nil {
		t.Fatalf("idempotent disable: %v", err)
	}
	if got := len(eventKinds(t, s, "alpha")); got != before {
		t.Fatalf("idempotent disable appended events: %d -> %d", before, got)
	}

	if _, _, err := s.AcquireLease("alpha", "owner-2"); !errors.Is(err, ErrDisabled) {
		t.Fatalf("acquire while disabled: got err=%v, want ErrDisabled", err)
	}

	mustEnable(t, s, "alpha")
	rec, acquired, err := s.AcquireLease("alpha", "owner-2")
	if err != nil || !acquired {
		t.Fatalf("acquire after re-enable: acquired=%v err=%v", acquired, err)
	}
	if rec.OwnerEpoch != epoch+1 {
		t.Fatalf("owner epoch after re-acquire: got %d, want %d", rec.OwnerEpoch, epoch+1)
	}

	kinds := eventKinds(t, s, "alpha")
	want := []string{EventCreated, EventEnabled, EventLeaderAcquired, EventDisabled, EventLeaderReleased, EventEnabled, EventLeaderAcquired}
	if strings.Join(kinds, ",") != strings.Join(want, ",") {
		t.Fatalf("event kinds: got %v, want %v", kinds, want)
	}
}

// TestDisableEnableClearsCapacityBlocked proves a recorded capacity block
// does not survive a disable/enable round trip: both transitions clear the
// record's CapacityBlocked, and replaying the event log into a fresh store
// (no snapshot) reproduces the cleared state.
func TestDisableEnableClearsCapacityBlocked(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	s := NewStoreWithClock(root, time.Now)
	mustEnable(t, s, mustCreate(t, s, "alpha", 1).ControllerID)

	if _, _, err := s.RecordCapacityBlocked("alpha", "local", "local capacity exhausted"); err != nil {
		t.Fatalf("record capacity blocked: %v", err)
	}
	// Capture the pre-disable snapshot so a fresh store can later be forced
	// to rebuild the record by replaying the disable/enable events.
	stale, err := os.ReadFile(s.snapshotPath("alpha"))
	if err != nil {
		t.Fatalf("read snapshot: %v", err)
	}

	if _, err := s.SetDesiredState("alpha", DesiredDisabled, "maintenance"); err != nil {
		t.Fatalf("disable: %v", err)
	}
	rec, ok, err := s.Get("alpha")
	if err != nil || !ok {
		t.Fatalf("get disabled record: ok=%v err=%v", ok, err)
	}
	if rec.CapacityBlocked != "" {
		t.Fatalf("disabled record keeps capacity block %q, want empty", rec.CapacityBlocked)
	}

	mustEnable(t, s, "alpha")
	rec, ok, err = s.Get("alpha")
	if err != nil || !ok {
		t.Fatalf("get re-enabled record: ok=%v err=%v", ok, err)
	}
	if rec.CapacityBlocked != "" {
		t.Fatalf("re-enabled record keeps capacity block %q, want empty", rec.CapacityBlocked)
	}

	// Restore the pre-disable snapshot so a fresh store must rebuild the
	// record by replaying the disable/enable events from the log; the
	// replayed state must match.
	if err := os.WriteFile(s.snapshotPath("alpha"), stale, 0o644); err != nil {
		t.Fatalf("restore snapshot: %v", err)
	}
	replayed := NewStoreWithClock(root, time.Now)
	rec2, ok, err := replayed.Get("alpha")
	if err != nil || !ok {
		t.Fatalf("get replayed record: ok=%v err=%v", ok, err)
	}
	if rec2.CapacityBlocked != "" {
		t.Fatalf("replayed record keeps capacity block %q, want empty", rec2.CapacityBlocked)
	}
	if rec2.DesiredState != DesiredEnabled || rec2.DisabledReason != "" {
		t.Fatalf("replayed desired state = %q reason = %q, want enabled with no reason", rec2.DesiredState, rec2.DisabledReason)
	}
}

// TestClearCapacityBlockedNoopUnblocked proves ClearCapacityBlocked on a
// record that is not capacity-blocked is a no-op: no error, changed is
// false, and no event is appended.
func TestClearCapacityBlockedNoopUnblocked(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)
	mustCreate(t, s, "alpha", 10)

	rec, changed, err := s.ClearCapacityBlocked("alpha")
	if err != nil {
		t.Fatalf("ClearCapacityBlocked: %v", err)
	}
	if changed {
		t.Fatal("changed = true, want false for an unblocked record")
	}
	if rec.CapacityBlocked != "" {
		t.Fatalf("record capacity block = %q, want empty", rec.CapacityBlocked)
	}
	if kinds := eventKinds(t, s, "alpha"); len(kinds) != 1 || kinds[0] != EventCreated {
		t.Fatalf("event kinds = %v, want exactly [created] (no event appended)", kinds)
	}
}

func TestRecoverExpiresLease(t *testing.T) {
	t.Parallel()
	s, clock := newTestStore(t)
	mustEnable(t, s, mustCreate(t, s, "alpha", 1).ControllerID)
	rec := mustAcquire(t, s, "alpha", "owner-1")
	oldEpoch := rec.OwnerEpoch

	clock.Advance(LeaseTTL + time.Second)
	recovered, err := s.Recover()
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(recovered.Records) != 1 || recovered.Records[0].ControllerID != "alpha" {
		t.Fatalf("recovered records: %+v", recovered)
	}
	if recovered.Records[0].Leader != nil {
		t.Fatalf("recovery left an expired lease: %+v", recovered.Records[0].Leader)
	}
	if reasons := eventReasons(t, s, "alpha", EventLeaderExpired); len(reasons) != 1 || reasons[0] != "recovery" {
		t.Fatalf("leader_expired reasons: %v", reasons)
	}

	rec, acquired, err := s.AcquireLease("alpha", "owner-2")
	if err != nil || !acquired {
		t.Fatalf("acquire after recovery: acquired=%v err=%v", acquired, err)
	}
	if rec.OwnerEpoch != oldEpoch+1 {
		t.Fatalf("owner epoch after recovery: got %d, want %d", rec.OwnerEpoch, oldEpoch+1)
	}
}

func TestAcquireLeaseReplacesExpiredLease(t *testing.T) {
	t.Parallel()
	s, clock := newTestStore(t)
	mustEnable(t, s, mustCreate(t, s, "alpha", 1).ControllerID)
	rec := mustAcquire(t, s, "alpha", "owner-1")
	oldEpoch := rec.OwnerEpoch

	clock.Advance(LeaseTTL + time.Second)

	// Re-acquire directly without Recover: the expired lease must be cleared
	// in place so a new owner can take leadership.
	rec, acquired, err := s.AcquireLease("alpha", "owner-2")
	if err != nil || !acquired {
		t.Fatalf("acquire over expired lease: acquired=%v err=%v", acquired, err)
	}
	if rec.OwnerEpoch != oldEpoch+1 {
		t.Fatalf("owner epoch after re-acquire: got %d, want %d", rec.OwnerEpoch, oldEpoch+1)
	}
	if rec.Leader == nil || rec.Leader.OwnerID != "owner-2" {
		t.Fatalf("new leader not recorded: %+v", rec.Leader)
	}

	kinds := eventKinds(t, s, "alpha")
	want := []string{EventCreated, EventEnabled, EventLeaderAcquired, EventLeaderExpired, EventLeaderAcquired}
	if strings.Join(kinds, ",") != strings.Join(want, ",") {
		t.Fatalf("event kinds: got %v, want %v", kinds, want)
	}
	if reasons := eventReasons(t, s, "alpha", EventLeaderExpired); len(reasons) != 1 || reasons[0] != "timeout" {
		t.Fatalf("leader_expired reasons: got %v, want [timeout]", reasons)
	}
}

func TestTruncatedFinalEventLine(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)
	mustCreate(t, s, "alpha", 1)

	good, err := os.ReadFile(s.eventsPath("alpha"))
	if err != nil {
		t.Fatalf("read events: %v", err)
	}
	if err := os.WriteFile(s.eventsPath("alpha"), append(good, []byte(`{"kind":"enabled","seq":2,"tim`)...), 0o644); err != nil {
		t.Fatalf("append garbage: %v", err)
	}

	if _, ok, err := s.Get("alpha"); err != nil || !ok {
		t.Fatalf("get with truncated final line: ok=%v err=%v", ok, err)
	}
	after, err := os.ReadFile(s.eventsPath("alpha"))
	if err != nil {
		t.Fatalf("re-read events: %v", err)
	}
	if string(after) != string(good) {
		t.Fatalf("truncated line not removed: %q", after)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatalf("recover with truncated final line: %v", err)
	}
}

func TestMidFileCorruptionIsError(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)
	mustEnable(t, s, mustCreate(t, s, "alpha", 1).ControllerID)

	good, err := os.ReadFile(s.eventsPath("alpha"))
	if err != nil {
		t.Fatalf("read events: %v", err)
	}
	lines := strings.Split(strings.TrimRight(string(good), "\n"), "\n")
	corrupt := lines[0] + "\n{not json\n" + lines[1] + "\n"
	if err := os.WriteFile(s.eventsPath("alpha"), []byte(corrupt), 0o644); err != nil {
		t.Fatalf("write corrupt log: %v", err)
	}

	if _, _, err := s.Get("alpha"); err == nil || !strings.Contains(err.Error(), "corrupted") {
		t.Fatalf("get with mid-file corruption: got err=%v, want corruption error", err)
	}
	if _, err := s.Recover(); err == nil || !strings.Contains(err.Error(), "corrupted") {
		t.Fatalf("recover with mid-file corruption: got err=%v, want corruption error", err)
	}
}

func TestProjectionFailureIsolation(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)

	// A directory at the projection path must not block Create...
	projDir := filepath.Join(s.ControllersRoot(), "alpha", "controller.md")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatalf("mkdir projection dir: %v", err)
	}
	if _, err := s.Create("alpha", 1); err != nil {
		t.Fatalf("create with failing projection: %v", err)
	}
	// ...nor SetDesiredState.
	if _, err := s.SetDesiredState("alpha", DesiredEnabled, ""); err != nil {
		t.Fatalf("enable with failing projection: %v", err)
	}
	if _, ok, err := s.Get("alpha"); err != nil || !ok {
		t.Fatalf("get after projection failures: ok=%v err=%v", ok, err)
	}
}

// TestRenewLeaseLogsEveryRenewal proves a renewal inside the old one-minute
// event window still logs its event and bumps the revision.
func TestRenewLeaseLogsEveryRenewal(t *testing.T) {
	t.Parallel()
	s, clock := newTestStore(t)
	mustEnable(t, s, mustCreate(t, s, "alpha", 1).ControllerID)
	acquired := mustAcquire(t, s, "alpha", "owner-1")

	rec := acquired
	for i := 0; i < 2; i++ {
		clock.Advance(RenewInterval)
		var err error
		if rec, err = s.RenewLease("alpha", rec.Leader.LeaseID, rec.OwnerEpoch); err != nil {
			t.Fatalf("renew %d: %v", i, err)
		}
	}
	if got := len(eventReasons(t, s, "alpha", EventLeaderRenewed)); got != 2 {
		t.Fatalf("leader_renewed events after two renewals: got %d, want 2", got)
	}
	if rec.Revision != acquired.Revision+2 {
		t.Fatalf("revision after two renewals: got %d, want %d", rec.Revision, acquired.Revision+2)
	}
	// The lease must expire one TTL after the last renewal's own time, not
	// after the acquisition's.
	if want := clock.Now().Add(LeaseTTL); !rec.Leader.ExpiresAt.Equal(want) {
		t.Fatalf("expiry after the last renewal: got %s, want %s", rec.Leader.ExpiresAt, want)
	}
}

// renewUntilRotation renews until the previous generation starts beyond after,
// returning the record and that first seq.
func renewUntilRotation(t *testing.T, s *ControllerStore, clock *fakeClock, controllerID string, rec ControllerRecord, after int64) (ControllerRecord, int64) {
	t.Helper()
	for i := 0; i < 100; i++ {
		clock.Advance(RenewInterval)
		next, err := s.RenewLease(controllerID, rec.Leader.LeaseID, rec.OwnerEpoch)
		if err != nil {
			t.Fatalf("renew %d: %v", i, err)
		}
		rec = next
		prev := s.prevEventsPath(controllerID)
		if _, err := os.Stat(prev); err == nil {
			if events := readEvents(t, prev); len(events) > 0 && events[0].Seq > after {
				return rec, events[0].Seq
			}
		}
	}
	t.Fatalf("event log never rotated past %d bytes", s.compactThreshold())
	return ControllerRecord{}, 0
}

// rewindSnapshot sets a snapshot's revision back to revision, as a stale or
// restored copy would.
func rewindSnapshot(t *testing.T, s *ControllerStore, controllerID string, revision int64) {
	t.Helper()
	path := s.snapshotPath(controllerID)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read snapshot: %v", err)
	}
	var snap ControllerRecord
	if err := json.Unmarshal(data, &snap); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	snap.Revision = revision
	if data, err = json.Marshal(snap); err != nil {
		t.Fatalf("marshal snapshot: %v", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("rewind snapshot: %v", err)
	}
}

// holeControllerLog keeps only a controller's final event and rewinds its
// snapshot below it, so replay cannot account for the events in between.
func holeControllerLog(t *testing.T, s *ControllerStore, controllerID string) {
	t.Helper()
	unlock, err := s.lockController(controllerID)
	if err != nil {
		t.Fatalf("lock %s: %v", controllerID, err)
	}
	defer unlock()
	path := s.eventsPath(controllerID)
	events := readEvents(t, path)
	last, err := json.Marshal(events[len(events)-1])
	if err != nil {
		t.Fatalf("marshal last event: %v", err)
	}
	if err := os.WriteFile(path, append(last, '\n'), 0o644); err != nil {
		t.Fatalf("write holed log: %v", err)
	}
	rewindSnapshot(t, s, controllerID, 0)
}

// TestRotationDropsActiveLog proves a rotation leaves no active log and the
// next renewal recreates it: replay treats the missing file as empty, so the
// rotation needs no post-rename create.
func TestRotationDropsActiveLog(t *testing.T) {
	s, clock := newTestStore(t)
	s.compactBytes = 1 << 10
	mustEnable(t, s, mustCreate(t, s, "alpha", 1).ControllerID)
	rec, _ := renewUntilRotation(t, s, clock, "alpha", mustAcquire(t, s, "alpha", "owner-1"), 0)

	if _, err := os.Stat(s.eventsPath("alpha")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("active log survived the rotation: err=%v", err)
	}
	clock.Advance(RenewInterval)
	if _, err := s.RenewLease("alpha", rec.Leader.LeaseID, rec.OwnerEpoch); err != nil {
		t.Fatalf("renew with no active log: %v", err)
	}
	if _, err := os.Stat(s.eventsPath("alpha")); err != nil {
		t.Fatalf("renew did not recreate the active log: %v", err)
	}
}

// TestReplayRejectsHistoryHole proves replay never fabricates state across a
// discarded generation: a snapshot older than the previous generation's first
// event fails to load with ErrLogHole naming the missing events, while a
// snapshot one event older replays both generations to the live record.
func TestReplayRejectsHistoryHole(t *testing.T) {
	s, clock := newTestStore(t)
	s.compactBytes = 1 << 10
	mustEnable(t, s, mustCreate(t, s, "alpha", 1).ControllerID)
	acquired := mustAcquire(t, s, "alpha", "owner-1")

	// Two rotations: the previous generation then holds events the snapshot no
	// longer covers, and the renewal after them fills the active log.
	rec, first := renewUntilRotation(t, s, clock, "alpha", acquired, 0)
	rec, second := renewUntilRotation(t, s, clock, "alpha", rec, first)
	clock.Advance(RenewInterval)
	rec, err := s.RenewLease("alpha", rec.Leader.LeaseID, rec.OwnerEpoch)
	if err != nil {
		t.Fatalf("renew after rotation: %v", err)
	}

	// The legal boundary: one revision before the previous generation's first
	// event still replays through both generations.
	rewindSnapshot(t, s, "alpha", second-1)
	boundary, ok, err := s.Get("alpha")
	if err != nil || !ok || boundary.Revision != rec.Revision || boundary.Leader == nil ||
		!boundary.Leader.ExpiresAt.Equal(rec.Leader.ExpiresAt) {
		t.Fatalf("boundary replay: got %+v ok=%v err=%v, want revision %d expiry %s",
			boundary, ok, err, rec.Revision, rec.Leader.ExpiresAt)
	}

	// One missing event is a hole, and the error names it.
	rewindSnapshot(t, s, "alpha", second-2)
	want := fmt.Sprintf("missing events %d-%d", second-1, second-1)
	if _, _, err := s.Get("alpha"); !errors.Is(err, ErrLogHole) || !strings.Contains(err.Error(), want) {
		t.Fatalf("load with one missing event: got err=%v, want ErrLogHole naming %q", err, want)
	}
}

// TestCompactLogThreshold pins the rotation boundary and the default a store
// built without a threshold falls back to.
func TestCompactLogThreshold(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name               string
		compactBytes, size int64
		wantRotated        bool
	}{
		{"at threshold", 64, 64, false},
		{"over threshold", 64, 65, true},
		{"default at threshold", 0, defaultCompactLogBytes, false},
		{"default over threshold", 0, defaultCompactLogBytes + 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := newTestStore(t)
			mustCreate(t, s, "alpha", 1)
			s.compactBytes = tc.compactBytes
			if err := os.Truncate(s.eventsPath("alpha"), tc.size); err != nil {
				t.Fatalf("size log: %v", err)
			}
			if err := s.compactLog("alpha"); err != nil {
				t.Fatalf("compact: %v", err)
			}
			_, err := os.Stat(s.prevEventsPath("alpha"))
			if rotated := err == nil; rotated != tc.wantRotated {
				t.Fatalf("%d-byte log rotated=%v, want %v", tc.size, rotated, tc.wantRotated)
			}
		})
	}
}

// TestCompactionFailureIsNonFatal proves compaction is best-effort: a commit
// that cannot rotate its log still lands and stays loadable, and a later
// commit compacts once the rename can succeed again.
func TestCompactionFailureIsNonFatal(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)
	// Every commit attempts a rotation; a non-empty directory at the previous
	// generation's path blocks that rename.
	s.compactBytes = 1
	if err := os.MkdirAll(filepath.Join(s.prevEventsPath("alpha"), "held"), 0o755); err != nil {
		t.Fatalf("block previous generation: %v", err)
	}
	if _, err := s.Create("alpha", 1); err != nil {
		t.Fatalf("create with failing compaction: %v", err)
	}
	// The snapshot writer only logs a failed rotation; compactLog reports it.
	if err := s.compactLog("alpha"); err == nil {
		t.Fatal("compact with a blocked previous generation: got nil error")
	}
	if err := os.RemoveAll(s.prevEventsPath("alpha")); err != nil {
		t.Fatalf("clear blocking directory: %v", err)
	}
	if rec, ok, err := s.Get("alpha"); err != nil || !ok || rec.Revision != 1 {
		t.Fatalf("load after a failed rotation: rec=%+v ok=%v err=%v", rec, ok, err)
	}
	if _, err := s.SetDesiredState("alpha", DesiredEnabled, ""); err != nil {
		t.Fatalf("enable after compaction recovered: %v", err)
	}
	if _, err := os.Stat(s.prevEventsPath("alpha")); err != nil {
		t.Fatalf("no generation after compaction recovered: %v", err)
	}
}

// TestLogHoleIsolatesOneController proves one unreplayable controller does not
// hide the rest: List and Recover report it by id and keep serving the healthy
// controller.
func TestLogHoleIsolatesOneController(t *testing.T) {
	s, _ := newTestStore(t)
	mustEnable(t, s, mustCreate(t, s, "alpha", 1).ControllerID)
	mustEnable(t, s, mustCreate(t, s, "beta", 1).ControllerID)
	mustAcquire(t, s, "beta", "owner-1")
	holeControllerLog(t, s, "beta")

	for name, read := range map[string]func() (Controllers, error){
		"list":    s.List,
		"recover": s.Recover,
	} {
		got, err := read()
		if err != nil {
			t.Fatalf("%s with one holed controller: %v", name, err)
		}
		if len(got.Records) != 1 || got.Records[0].ControllerID != "alpha" {
			t.Fatalf("%s records: %+v, want only alpha", name, got.Records)
		}
		if len(got.Failures) != 1 || got.Failures[0].ControllerID != "beta" || !errors.Is(got.Failures[0], ErrLogHole) {
			t.Fatalf("%s failures: %+v, want beta with ErrLogHole", name, got.Failures)
		}
	}
}

func TestListSortedAndMissingDir(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)

	listed, err := s.List()
	if err != nil {
		t.Fatalf("list with missing controllers dir: %v", err)
	}
	if len(listed.Records) != 0 {
		t.Fatalf("list with missing controllers dir: got %+v, want empty", listed)
	}

	mustCreate(t, s, "beta", 1)
	mustCreate(t, s, "alpha", 2)
	mustCreate(t, s, "gamma", 3)

	listed, err = s.List()
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	var ids []string
	for _, rec := range listed.Records {
		ids = append(ids, rec.ControllerID)
	}
	if strings.Join(ids, ",") != "alpha,beta,gamma" {
		t.Fatalf("list order: got %v, want [alpha beta gamma]", ids)
	}
}

func TestUnknownControllerIsNotFound(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)
	id := "ghost"

	if _, err := s.SetDesiredState(id, DesiredEnabled, ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("SetDesiredState unknown: got err=%v, want ErrNotFound", err)
	}
	if _, _, err := s.AcquireLease(id, "owner-1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("AcquireLease unknown: got err=%v, want ErrNotFound", err)
	}
	if _, err := s.RenewLease(id, "lease-1", 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("RenewLease unknown: got err=%v, want ErrNotFound", err)
	}
	if _, err := s.ReleaseLease(id, "lease-1", 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ReleaseLease unknown: got err=%v, want ErrNotFound", err)
	}

	// None of the commands should have created the controller directory.
	if _, err := os.Stat(s.controllerDir(id)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("unknown controller commands created the directory: err=%v", err)
	}
}

// TestSubscribeChangesWakeOnCommit proves a committed controller record
// change wakes a subscriber: the wake lands after the commit returns, so a
// woken reader observes the committed state.
func TestSubscribeChangesWakeOnCommit(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)
	ch, cancel := s.SubscribeChanges()
	defer cancel()

	mustCreate(t, s, "alpha", 1)

	select {
	case <-ch:
	default:
		t.Fatal("no wake after a committed record change")
	}
}

// TestSubscribeChangesNeverBlocksCommit proves the wake is a hint, not a
// delivery guarantee: a subscriber that never reads coalesces to one buffered
// signal while every commit still lands, and no commit ever blocks on it.
func TestSubscribeChangesNeverBlocksCommit(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)
	ch, cancel := s.SubscribeChanges()
	defer cancel()

	mustCreate(t, s, "alpha", 1)
	// More commits than the buffer holds; all must return without blocking.
	for i := 0; i < 5; i++ {
		if _, err := s.SetDesiredState("alpha", DesiredEnabled, ""); err != nil {
			t.Fatalf("set desired state %d: %v", i, err)
		}
	}

	select {
	case <-ch:
	default:
		t.Fatal("no buffered wake after commits")
	}
	select {
	case <-ch:
		t.Fatal("more wakes buffered than the coalescing capacity of one")
	default:
	}
}

// TestSubscribeChangesCancelStopsWakes proves the cancel func unsubscribes:
// commits after the cancel leave no signal in the channel.
func TestSubscribeChangesCancelStopsWakes(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)
	ch, cancel := s.SubscribeChanges()

	mustCreate(t, s, "alpha", 1)
	select {
	case <-ch:
	default:
		t.Fatal("no wake before cancel")
	}
	cancel()

	mustEnable(t, s, "alpha")
	select {
	case <-ch:
		t.Fatal("woke a canceled subscriber")
	default:
	}
}

func TestControllerStateFilesAreOwnerOnly(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)
	mustCreate(t, s, "perm", 1)
	mustEnable(t, s, "perm")
	for _, path := range []string{s.snapshotPath("perm"), s.eventsPath("perm")} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat %s: %v", path, err)
		}
		if runtime.GOOS == "windows" {
			continue
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("%s mode = %o, want 600", path, perm)
		}
	}
}

func TestSetMaxInflight(t *testing.T) {
	t.Parallel()
	s, _ := newTestStore(t)
	mustCreate(t, s, "alpha", 4)

	// Same value: a no-op that appends nothing.
	rec, err := s.SetMaxInflight("alpha", 4)
	if err != nil {
		t.Fatalf("no-op SetMaxInflight: %v", err)
	}
	if rec.MaxInflight != 4 {
		t.Fatalf("no-op SetMaxInflight max_inflight = %d, want 4", rec.MaxInflight)
	}
	if got := len(eventKinds(t, s, "alpha")); got != 1 {
		t.Fatalf("no-op SetMaxInflight appended events, log has %d lines", got)
	}

	// A change appends one event and is visible through recovery.
	if _, err := s.SetMaxInflight("alpha", 6); err != nil {
		t.Fatalf("SetMaxInflight: %v", err)
	}
	kinds := eventKinds(t, s, "alpha")
	if len(kinds) != 2 || kinds[1] != EventMaxInflightChanged {
		t.Fatalf("event kinds = %v, want [created %s]", kinds, EventMaxInflightChanged)
	}
	recovered, err := NewStoreWithClock(s.Root(), time.Now).Recover()
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	var got *ControllerRecord
	for _, r := range recovered.Records {
		if r.ControllerID == "alpha" {
			got = &r
		}
	}
	if got == nil || got.MaxInflight != 6 {
		t.Fatalf("recovered alpha = %+v, want max_inflight 6", got)
	}

	// Validation: bad limit and unknown controller.
	if _, err := s.SetMaxInflight("alpha", 0); !errors.Is(err, ErrInvalidController) {
		t.Fatalf("SetMaxInflight 0: got err=%v, want ErrInvalidController", err)
	}
	if _, err := s.SetMaxInflight("no-such", 4); !errors.Is(err, ErrNotFound) {
		t.Fatalf("SetMaxInflight unknown: got err=%v, want ErrNotFound", err)
	}
}
