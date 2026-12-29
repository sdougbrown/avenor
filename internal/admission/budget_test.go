package admission

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func newBudgetFile(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "tree-budget.json")
}

func TestCreateRootInRuntimeState(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)

	b, err := CreateRootInRuntimeState(4)
	if err != nil {
		t.Fatalf("CreateRootInRuntimeState: %v", err)
	}
	path := b.Path()
	defer b.Close()

	wantDir := filepath.Join(home, ".avenor", "sockets")
	if got := filepath.Dir(path); got != wantDir {
		t.Fatalf("budget directory = %q, want %q", got, wantDir)
	}
	if filepath.Ext(path) != ".tree-budget" {
		t.Fatalf("budget path = %q, want .tree-budget suffix", path)
	}
	if info, err := os.Stat(path); err != nil {
		t.Fatalf("stat budget file: %v", err)
	} else if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("budget mode = %o, want 0600", info.Mode().Perm())
	}
}

func TestCreateRootInitialState(t *testing.T) {
	path := newBudgetFile(t)
	b, err := CreateRoot(path, 4)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer b.Close()

	if !b.isRoot {
		t.Fatal("expected root budget")
	}
	if b.RootID() == "" {
		t.Fatal("root id is empty")
	}
	active, cap, rootID := b.Status()
	if active != 0 || cap != 4 || rootID == "" {
		t.Fatalf("Status = (%d, %d, %q), want (0, 4, non-empty)", active, cap, rootID)
	}
}

func TestCreateRootDefaultCapacity(t *testing.T) {
	path := newBudgetFile(t)
	for _, input := range []int{0, -1} {
		b, err := CreateRoot(path, input)
		if err != nil {
			t.Fatalf("CreateRoot(%d): %v", input, err)
		}
		_, cap, _ := b.Status()
		if cap != DefaultTreeBudget {
			b.Close()
			t.Fatalf("capacity(%d) = %d, want default %d", input, cap, DefaultTreeBudget)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close(%d): %v", input, err)
		}
		_ = os.Remove(path)
	}
}

func TestAcquireUntilExhausted(t *testing.T) {
	path := newBudgetFile(t)
	b, err := CreateRoot(path, 3)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer b.Close()

	tokens := make([]string, 3)
	for i := range tokens {
		tok, err := b.Acquire("rt")
		if err != nil {
			t.Fatalf("Acquire %d: %v", i, err)
		}
		tokens[i] = tok
	}
	active, _, _ := b.Status()
	if active != 3 {
		t.Fatalf("active = %d, want 3", active)
	}

	_, err = b.Acquire("rt")
	if err == nil {
		t.Fatal("expected capacity exhaustion error")
	}
	var ce *CapacityError
	if !errors.As(err, &ce) {
		t.Fatalf("error type = %T, want *CapacityError", err)
	}
	if ce.Source != "tree" {
		t.Fatalf("source = %q, want %q", ce.Source, "tree")
	}
	if ce.Limit != 3 || ce.Active != 3 {
		t.Fatalf("CapacityError = %+v, want limit=3 active=3", ce)
	}
	if !ce.Retryable() {
		t.Fatal("CapacityError should be retryable")
	}
}

func TestReleaseFreesSlot(t *testing.T) {
	path := newBudgetFile(t)
	b, err := CreateRoot(path, 2)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer b.Close()

	tok, err := b.Acquire("rt_1")
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if _, err := b.Acquire("rt_2"); err != nil {
		t.Fatalf("second Acquire: %v", err)
	}
	b.Release(tok)
	active, _, _ := b.Status()
	if active != 1 {
		t.Fatalf("after release active = %d, want 1", active)
	}
	// Slot is available again.
	if _, err := b.Acquire("rt_3"); err != nil {
		t.Fatalf("Acquire after release: %v", err)
	}
}

func TestReleaseIdempotent(t *testing.T) {
	path := newBudgetFile(t)
	b, err := CreateRoot(path, 2)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer b.Close()

	tok, _ := b.Acquire("rt")
	b.Release(tok)
	b.Release(tok) // must not panic or corrupt
	b.Release("")  // no-op
	active, _, _ := b.Status()
	if active != 0 {
		t.Fatalf("active = %d, want 0", active)
	}
}

func TestOpenJoinsSharedBudget(t *testing.T) {
	path := newBudgetFile(t)
	root, err := CreateRoot(path, 2)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer root.Close()

	nested, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer nested.Close()

	if nested.isRoot {
		t.Fatal("nested should not be root")
	}
	if nested.RootID() != root.RootID() {
		t.Fatalf("root id mismatch: %q vs %q", nested.RootID(), root.RootID())
	}

	// Root holds one slot; nested should see only one remaining.
	if _, err := root.Acquire("root_rt"); err != nil {
		t.Fatalf("root Acquire: %v", err)
	}
	_, err = nested.Acquire("nested_rt")
	if err != nil {
		t.Fatalf("nested Acquire: %v", err)
	}
	_, err = nested.Acquire("nested_rt2")
	if err == nil {
		t.Fatal("nested should see budget exhausted across processes")
	}
}

func TestConcurrentAcquireNoOversubscribe(t *testing.T) {
	path := newBudgetFile(t)
	b, err := CreateRoot(path, 50)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer b.Close()

	var wg sync.WaitGroup
	tokens := make(chan string, 200)
	errs := make(chan error, 200)
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tok, err := b.Acquire("rt")
			if err != nil {
				errs <- err
				return
			}
			tokens <- tok
		}()
	}
	wg.Wait()
	close(tokens)
	close(errs)

	acquired := 0
	for range tokens {
		acquired++
	}
	exhausted := 0
	for err := range errs {
		var ce *CapacityError
		if !errors.As(err, &ce) {
			t.Fatalf("unexpected error: %v", err)
		}
		exhausted++
	}
	if acquired != 50 {
		t.Fatalf("acquired = %d, want 50 (capacity)", acquired)
	}
	if exhausted != 150 {
		t.Fatalf("exhausted = %d, want 150", exhausted)
	}
	active, _, _ := b.Status()
	if active != 50 {
		t.Fatalf("active = %d, want 50", active)
	}
}

func TestReapRemovesDeadProcess(t *testing.T) {
	path := newBudgetFile(t)
	b, err := CreateRoot(path, 4)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer b.Close()

	// Manually inject a reservation for a dead PID by writing the file.
	if err := lock(b.f); err != nil {
		t.Fatal(err)
	}
	bf, _ := readBudget(b.f)
	bf.Active["dead-tok"] = &reservation{PID: 999999, Holder: "dead", Token: "dead-tok"}
	_ = writeBudget(b.f, bf)
	unlock(b.f)

	active, _, _ := b.Status()
	if active != 1 {
		t.Fatalf("pre-reap active = %d, want 1", active)
	}

	reclaimed := b.Reap()
	if reclaimed != 1 {
		t.Fatalf("reclaimed = %d, want 1", reclaimed)
	}
	active, _, _ = b.Status()
	if active != 0 {
		t.Fatalf("post-reap active = %d, want 0", active)
	}
}

func TestReleaseDoesNotNotifyWhenPersistFails(t *testing.T) {
	path := newBudgetFile(t)
	b, err := CreateRoot(path, 1)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer b.Close()

	tok, err := b.Acquire("rt")
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	ro, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open read-only: %v", err)
	}
	b.mu.Lock()
	original := b.f
	b.f = ro
	b.mu.Unlock()
	defer original.Close()

	notified := false
	b.AddNotifier(func() { notified = true })
	b.Release(tok)
	if notified {
		t.Fatal("Release notified waiters after write failure")
	}
	active, _, _ := b.Status()
	if active != 1 {
		t.Fatalf("active = %d, want 1 after failed release", active)
	}
}

func TestReapDoesNotNotifyWhenPersistFails(t *testing.T) {
	path := newBudgetFile(t)
	b, err := CreateRoot(path, 4)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer b.Close()

	if err := lock(b.f); err != nil {
		t.Fatal(err)
	}
	bf, _ := readBudget(b.f)
	bf.Active["dead-tok"] = &reservation{PID: 999999, Holder: "dead", Token: "dead-tok"}
	_ = writeBudget(b.f, bf)
	unlock(b.f)

	ro, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open read-only: %v", err)
	}
	b.mu.Lock()
	original := b.f
	b.f = ro
	b.mu.Unlock()
	defer original.Close()

	notified := false
	b.AddNotifier(func() { notified = true })
	reclaimed := b.Reap()
	if reclaimed != 0 {
		t.Fatalf("reclaimed = %d, want 0 after failed persist", reclaimed)
	}
	if notified {
		t.Fatal("Reap notified waiters after write failure")
	}
	active, _, _ := b.Status()
	if active != 1 {
		t.Fatalf("active = %d, want 1 after failed reap", active)
	}
}

func TestReapKeepsLiveProcess(t *testing.T) {
	path := newBudgetFile(t)
	b, err := CreateRoot(path, 4)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer b.Close()

	if _, err := b.Acquire("live"); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	reclaimed := b.Reap()
	if reclaimed != 0 {
		t.Fatalf("reclaimed live self = %d, want 0", reclaimed)
	}
	active, _, _ := b.Status()
	if active != 1 {
		t.Fatalf("active = %d, want 1", active)
	}
}

func TestIndependentRootsDoNotShare(t *testing.T) {
	dir := t.TempDir()
	a, err := CreateRoot(filepath.Join(dir, "a.json"), 2)
	if err != nil {
		t.Fatalf("CreateRoot a: %v", err)
	}
	defer a.Close()
	b, err := CreateRoot(filepath.Join(dir, "b.json"), 2)
	if err != nil {
		t.Fatalf("CreateRoot b: %v", err)
	}
	defer b.Close()

	if a.RootID() == b.RootID() {
		t.Fatal("independent roots share a root id")
	}
	if _, err := a.Acquire("rt"); err != nil {
		t.Fatalf("a Acquire: %v", err)
	}
	if _, err := a.Acquire("rt"); err != nil {
		t.Fatalf("a Acquire 2: %v", err)
	}
	// b is independent and unaffected by a's exhaustion.
	if _, err := b.Acquire("rt"); err != nil {
		t.Fatalf("b Acquire should succeed independently: %v", err)
	}
}

func TestBudgetPathRefusesSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.json")
	if err := os.WriteFile(target, []byte("sentinel"), 0o600); err != nil {
		t.Fatalf("write target: %v", err)
	}
	link := filepath.Join(dir, "budget.json")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink not available: %v", err)
	}

	if _, err := CreateRoot(link, 2); err == nil {
		t.Fatal("CreateRoot followed a pre-placed symlink")
	}
	if _, err := Open(link); err == nil {
		t.Fatal("Open followed a pre-placed symlink")
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != "sentinel" {
		t.Fatalf("symlink target = %q (err %v), want the untouched sentinel", data, err)
	}
}

func TestOpenMissingFileFails(t *testing.T) {
	_, err := Open(filepath.Join(t.TempDir(), "nope.json"))
	if err == nil {
		t.Fatal("expected error opening missing budget file")
	}
}

func TestCloseReleasesHandle(t *testing.T) {
	path := newBudgetFile(t)
	b, err := CreateRoot(path, 2)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	rootID := b.RootID()
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Operations after close are safe no-ops / errors.
	b.Release("anything")
	if active, cap, gotRootID := b.Status(); active != 0 || cap != 2 || gotRootID != rootID {
		t.Fatalf("Status after Close = (%d, %d, %q), want (0, 2, %q)", active, cap, gotRootID, rootID)
	}
	if _, err := b.Acquire("rt"); err == nil {
		t.Fatal("Acquire after Close should error")
	} else if !strings.Contains(err.Error(), "budget is closed") {
		t.Fatalf("Acquire error = %q, want to contain %q", err.Error(), "budget is closed")
	}
}

func TestAcquireReleaseAcrossOpenHandles(t *testing.T) {
	path := newBudgetFile(t)
	root, err := CreateRoot(path, 2)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer root.Close()

	nested, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer nested.Close()

	tok, err := root.Acquire("root_rt")
	if err != nil {
		t.Fatalf("root Acquire: %v", err)
	}
	// Releasing from a different handle that shares the file works.
	nested.Release(tok)
	active, _, _ := root.Status()
	if active != 0 {
		t.Fatalf("active = %d, want 0 after cross-handle release", active)
	}
}

func TestBudgetFilePermissions(t *testing.T) {
	path := newBudgetFile(t)
	b, err := CreateRoot(path, 2)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer b.Close()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("perms = %o, want 0600", info.Mode().Perm())
	}
}

// TestReapReclaimsDeadPIDAcrossHandles simulates a nested supervisor that
// acquires a token and crashes. A second handle reaps the stale reservation.
func TestReapReclaimsDeadPIDAcrossHandles(t *testing.T) {
	path := newBudgetFile(t)
	root, err := CreateRoot(path, 4)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer root.Close()

	nested, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer nested.Close()

	// nested acquires a token then "crashes" — we simulate the crash by
	// corrupting its reservation's PID to a dead PID.
	tok, err := nested.Acquire("crashed-child")
	if err != nil {
		t.Fatalf("nested Acquire: %v", err)
	}
	_ = tok

	// Overwrite the reservation PID to a dead PID directly in the file.
	if err := lock(root.f); err != nil {
		t.Fatal(err)
	}
	bf, _ := readBudget(root.f)
	for _, r := range bf.Active {
		r.PID = 999999 // a PID that does not exist
	}
	_ = writeBudget(root.f, bf)
	unlock(root.f)

	active, _, _ := root.Status()
	if active != 1 {
		t.Fatalf("active = %d, want 1 before reap", active)
	}
	reclaimed := root.Reap()
	if reclaimed != 1 {
		t.Fatalf("reclaimed = %d, want 1", reclaimed)
	}
	active, _, _ = root.Status()
	if active != 0 {
		t.Fatalf("active = %d, want 0 after reap", active)
	}
}

// A failed in-place shrink (the write lands over a longer file but the
// truncate never takes effect, #555) leaves a valid JSON object followed
// by the tail of the old, longer file. The budget must stay usable: the
// first value is the latest valid state, and the next write re-truncates
// and repairs the file. Before the fix, every readBudget failed with
// "invalid character after top-level value" and the file never recovered.
func TestBudgetSurvivesFailedShrinkTruncate(t *testing.T) {
	path := newBudgetFile(t)
	b, err := CreateRoot(path, 4)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer b.Close()

	// Occupy a slot so the on-disk file is longer than an empty-active one.
	tok, err := b.Acquire("holder")
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	// Simulate a write that lands but whose truncate fails: overwrite the
	// file at offset 0 with the shorter (slot-released) state and leave the
	// tail of the old, longer file in place.
	if err := lock(b.f); err != nil {
		t.Fatal(err)
	}
	bf, err := readBudget(b.f)
	if err != nil {
		t.Fatal(err)
	}
	delete(bf.Active, tok)
	shorter, err := json.MarshalIndent(bf, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := b.f.Write(shorter); err != nil {
		t.Fatal(err)
	}
	// Deliberately no Truncate: the tail of the old file remains.
	unlock(b.f)

	// The file is now a valid JSON object plus stale trailing bytes. The
	// budget must still read the first value, and a write must
	// re-truncate and repair it. Read the file state directly: Status()
	// falls back to (0, capacity, rootID) on a read error, so it cannot
	// confirm the corrupted file actually decodes.
	if err := lock(b.f); err != nil {
		t.Fatal(err)
	}
	if _, err := b.f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(b.f)
	if err != nil {
		t.Fatal(err)
	}
	if err := unlock(b.f); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &struct{}{}); err == nil {
		t.Fatal("precondition: corrupted file parses strictly, want stale trailing bytes present")
	}
	if err := lock(b.f); err != nil {
		t.Fatal(err)
	}
	bf, err = readBudget(b.f)
	if err != nil {
		t.Fatalf("readBudget after failed shrink = %v, want the first value to decode", err)
	}
	if len(bf.Active) != 0 {
		t.Fatalf("post-corruption active = %d, want 0", len(bf.Active))
	}
	if bf.Capacity != 4 {
		t.Fatalf("post-corruption capacity = %d, want 4", bf.Capacity)
	}
	if err := unlock(b.f); err != nil {
		t.Fatal(err)
	}

	tok2, err := b.Acquire("holder2")
	if err != nil {
		t.Fatalf("Acquire after failed shrink = %v, want the budget usable", err)
	}
	b.Release(tok2)

	// After the write re-truncated the file, the stale trailing bytes are
	// gone: the file must now parse strictly, without any tolerance.
	if err := lock(b.f); err != nil {
		t.Fatal(err)
	}
	if _, err := b.f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	raw, err = io.ReadAll(b.f)
	if err != nil {
		t.Fatal(err)
	}
	if err := unlock(b.f); err != nil {
		t.Fatal(err)
	}
	var repaired budgetFile
	if err := json.Unmarshal(raw, &repaired); err != nil {
		t.Fatalf("post-repair file does not parse strictly = %v, want the write to clear trailing bytes", err)
	}
	if len(repaired.Active) != 0 {
		t.Fatalf("post-repair active = %d, want 0", len(repaired.Active))
	}
}

// A write interrupted mid-object leaves a truncated first value, which has
// no valid state to recover; it must still fail loudly rather than parse
// a partial file.
func TestBudgetFailsOnTruncatedValue(t *testing.T) {
	path := newBudgetFile(t)
	b, err := CreateRoot(path, 4)
	if err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	defer b.Close()

	tok, err := b.Acquire("holder")
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	_ = tok

	// Truncate the file mid-object so the first value is incomplete.
	if err := lock(b.f); err != nil {
		t.Fatal(err)
	}
	if _, err := b.f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	data, rerr := io.ReadAll(b.f)
	if rerr != nil {
		t.Fatal(rerr)
	}
	if len(data) <= 20 {
		t.Fatalf("budget file too short to truncate mid-object: %d bytes", len(data))
	}
	if _, err := b.f.WriteAt(data[:20], 0); err != nil {
		t.Fatal(err)
	}
	if err := b.f.Truncate(20); err != nil {
		t.Fatal(err)
	}
	if err := unlock(b.f); err != nil {
		t.Fatal(err)
	}

	if _, err := b.Acquire("holder2"); err == nil {
		t.Fatal("Acquire after mid-object truncate = success, want a parse error")
	}
}

func TestCapacityErrorFormat(t *testing.T) {
	local := &CapacityError{Source: "local", Limit: 16, Active: 16}
	if msg := local.Error(); msg != "max runtimes (16) reached" {
		t.Fatalf("local Error() = %q, want %q", msg, "max runtimes (16) reached")
	}
	if !local.Retryable() {
		t.Fatal("local CapacityError should be retryable")
	}

	tree := &CapacityError{Source: "tree", Limit: 64, Active: 64, RootID: "abc123"}
	if msg := tree.Error(); msg != "tree budget exhausted (64/64 active)" {
		t.Fatalf("tree Error() = %q, want %q", msg, "tree budget exhausted (64/64 active)")
	}
	if !tree.Retryable() {
		t.Fatal("tree CapacityError should be retryable")
	}
}
