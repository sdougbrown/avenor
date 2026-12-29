package feed

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// nestedSocket is the socket a nested supervisor is dialed at under the test
// root, using the platform path separator filepath.Join produces.
func nestedSocket(pid int) string {
	return filepath.Join("/sockets", fmt.Sprintf("avenor-mcp-%d.sock", pid))
}

func TestCountNestedPerRootCycleAndTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	runs := []map[string]any{{"backend": "pi", "pid": 100, "run_id": "a"}, {"backend": "pi", "pid": 200, "runtime_id": "b"}, {"backend": "pi", "pid": 300, "run_id": "slow"}, {"run_id": "done", "status": "done"}}
	counts := CountNestedPerRoot(ctx, runs, func() (string, error) { return "/sockets", nil }, func(ctx context.Context, socket string) ([]map[string]any, error) {
		switch socket {
		case nestedSocket(100):
			return []map[string]any{runs[0], {"status": "idle"}}, nil
		case nestedSocket(200):
			return []map[string]any{{"status": "running"}, runs[3]}, nil
		default:
			<-ctx.Done()
			return nil, ctx.Err()
		}
	})
	if len(counts) != 3 || counts["a"] != 2 || counts["b"] != 1 || counts["slow"] != 0 {
		t.Fatal(counts)
	}
}

// TestCountNestedWalksActivePiChildren counts every active run on each nested
// supervisor, recursing through pi children and stopping at a seen PID.
func TestCountNestedWalksActivePiChildren(t *testing.T) {
	socketDir := "/sockets"
	graphs := map[string][]map[string]any{
		nestedSocket(100): {
			{"status": "running", "backend": "pi", "pid": float64(200)},
			{"status": "done", "backend": "pi", "pid": float64(201)},
			{"status": "running", "backend": "poo", "pid": float64(202)},
		},
		nestedSocket(200): {
			{"status": "running", "backend": "pi", "pid": float64(100)}, // cycle back to the root
			{"status": "running", "backend": "pi", "pid": float64(300)},
		},
		nestedSocket(300): {
			{"status": "idle", "backend": "pi", "pid": float64(400)},
		},
	}
	dial := func(_ context.Context, socket string) ([]map[string]any, error) {
		return graphs[socket], nil
	}
	runs := []map[string]any{
		{"status": "running", "backend": "pi", "pid": float64(100)},
		{"status": "done", "backend": "pi", "pid": float64(101)},     // terminal, not walked
		{"status": "running", "backend": "poo", "pid": float64(102)}, // not pi, no supervisor
	}
	got := CountNested(context.Background(), runs, func() (string, error) { return socketDir, nil }, dial)
	// 200, 202, 300, 400, and the cycle's 100 are active; 201 is done.
	if got != 5 {
		t.Fatalf("nested count = %d, want 5", got)
	}
}

// TestCountNestedSkipsUnreadableSupervisors proves an unreachable child and a
// failed sockets root contribute nothing without dropping reachable siblings.
func TestCountNestedSkipsUnreadableSupervisors(t *testing.T) {
	runs := []map[string]any{
		{"status": "running", "backend": "pi", "pid": float64(100)},
	}
	dial := func(_ context.Context, socket string) ([]map[string]any, error) {
		if socket == nestedSocket(100) {
			return []map[string]any{
				{"status": "running", "backend": "pi", "pid": float64(200)},
				{"status": "running", "backend": "pi", "pid": float64(300)},
			}, nil
		}
		return nil, errors.New("supervisor gone")
	}
	if got := CountNested(context.Background(), runs, func() (string, error) { return "/sockets", nil }, dial); got != 2 {
		t.Fatalf("nested count = %d, want the two reachable children", got)
	}
	if got := CountNested(context.Background(), runs, func() (string, error) { return "", errors.New("no home") }, dial); got != 0 {
		t.Fatalf("nested count with a failed sockets root = %d, want 0", got)
	}
}

// TestCountNestedWithoutADial proves the optional counter degrades to zero.
func TestCountNestedWithoutADial(t *testing.T) {
	runs := []map[string]any{{"status": "running", "backend": "pi", "pid": 1}}
	if got := CountNested(context.Background(), runs, func() (string, error) { return "/sockets", nil }, nil); got != 0 {
		t.Fatalf("nil dial = %d, want 0", got)
	}
}

// TestCountNestedBoundsSupervisors pins the supervisor cap independently of the
// constant, so lowering the bound cannot turn the test green.
func TestCountNestedBoundsSupervisors(t *testing.T) {
	const wantCap = 256
	var dials atomic.Int32
	dial := func(context.Context, string) ([]map[string]any, error) {
		dials.Add(1)
		return nil, nil
	}
	runs := make([]map[string]any, 0, wantCap+50)
	for pid := 1; pid <= wantCap+50; pid++ {
		runs = append(runs, map[string]any{"status": "running", "backend": "pi", "pid": float64(pid)})
	}
	if got := CountNested(context.Background(), runs, func() (string, error) { return "/sockets", nil }, dial); got != 0 {
		t.Fatalf("nested count = %d, want 0: the roots have no active descendants", got)
	}
	if got := int(dials.Load()); got != wantCap {
		t.Fatalf("dials = %d, want the %d-supervisor cap", got, wantCap)
	}
}

// TestCountNestedDialsConcurrently pins the 16-slot limiter: a wide root set
// fills the slots but never exceeds them.
func TestCountNestedDialsConcurrently(t *testing.T) {
	const wantConcurrent = 16
	const roots = 32 // twice the limiter, so the upper bound is observable
	runs := make([]map[string]any, 0, roots)
	for pid := 1; pid <= roots; pid++ {
		runs = append(runs, map[string]any{"status": "running", "backend": "pi", "pid": float64(pid)})
	}
	started := make(chan struct{}, roots)
	release := make(chan struct{})
	var inFlight, peak atomic.Int32
	dial := func(ctx context.Context, _ string) ([]map[string]any, error) {
		n := inFlight.Add(1)
		for {
			current := peak.Load()
			if n <= current || peak.CompareAndSwap(current, n) {
				break
			}
		}
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
		inFlight.Add(-1)
		return nil, nil
	}
	done := make(chan int, 1)
	go func() {
		done <- CountNested(context.Background(), runs, func() (string, error) { return "/sockets", nil }, dial)
	}()
	deadline := time.After(2 * time.Second)
	for i := 0; i < wantConcurrent; i++ {
		select {
		case <-started:
		case <-deadline:
			close(release)
			t.Fatalf("only %d dials started concurrently, want %d", i, wantConcurrent)
		}
	}
	close(release)
	if got := <-done; got != 0 {
		t.Fatalf("nested count = %d, want 0", got)
	}
	if got := int(peak.Load()); got != wantConcurrent {
		t.Fatalf("peak in-flight dials = %d, want %d", got, wantConcurrent)
	}
}

// TestCountNestedDialsChildrenConcurrently proves a supervisor's children are
// expanded concurrently, not one child at a time.
func TestCountNestedDialsChildrenConcurrently(t *testing.T) {
	const wantConcurrent = 16
	children := make([]map[string]any, 0, wantConcurrent)
	for pid := 200; pid < 200+wantConcurrent; pid++ {
		children = append(children, map[string]any{"status": "running", "backend": "pi", "pid": float64(pid)})
	}
	started := make(chan struct{}, wantConcurrent)
	release := make(chan struct{})
	dial := func(ctx context.Context, socket string) ([]map[string]any, error) {
		if socket == nestedSocket(1) {
			return children, nil
		}
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil, nil
	}
	runs := []map[string]any{{"status": "running", "backend": "pi", "pid": float64(1)}}
	done := make(chan int, 1)
	go func() {
		done <- CountNested(context.Background(), runs, func() (string, error) { return "/sockets", nil }, dial)
	}()
	deadline := time.After(2 * time.Second)
	for i := 0; i < wantConcurrent; i++ {
		select {
		case <-started:
		case <-deadline:
			close(release)
			t.Fatalf("only %d child dials started concurrently, want %d", i, wantConcurrent)
		}
	}
	close(release)
	if got := <-done; got != wantConcurrent {
		t.Fatalf("nested count = %d, want %d", got, wantConcurrent)
	}
}

// TestCountNestedStopsWhenTheWalkContextEnds proves a queued dial does not
// outlive the caller's context.
func TestCountNestedStopsWhenTheWalkContextEnds(t *testing.T) {
	const inFlight = 16
	const roots = inFlight + 1
	runs := make([]map[string]any, 0, roots)
	for pid := 1; pid <= roots; pid++ {
		runs = append(runs, map[string]any{"status": "running", "backend": "pi", "pid": float64(pid)})
	}
	started := make(chan struct{}, roots)
	dial := func(ctx context.Context, _ string) ([]map[string]any, error) {
		started <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		done <- CountNested(ctx, runs, func() (string, error) { return "/sockets", nil }, dial)
	}()
	for i := 0; i < inFlight; i++ {
		<-started
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("walk did not stop after the context was canceled")
	}
}

// TestCountNestedStopsAtTheDepthCap proves a long chain is cut at the depth
// bound instead of dialing on.
func TestCountNestedStopsAtTheDepthCap(t *testing.T) {
	const wantDepth = 99
	var dials atomic.Int32
	var next atomic.Int32
	next.Store(2)
	dial := func(context.Context, string) ([]map[string]any, error) {
		dials.Add(1)
		return []map[string]any{{
			"status":  "running",
			"backend": "pi",
			"pid":     float64(next.Add(1)),
		}}, nil
	}
	runs := []map[string]any{{"status": "running", "backend": "pi", "pid": float64(1)}}
	if got := CountNested(context.Background(), runs, func() (string, error) { return "/sockets", nil }, dial); got != wantDepth {
		t.Fatalf("nested count = %d, want %d", got, wantDepth)
	}
	if got := int(dials.Load()); got != wantDepth {
		t.Fatalf("dials = %d, want %d", got, wantDepth)
	}
}

// TestCountNestedClaimsAChildOnce proves two parents returning the same child
// dial it once; the claim guard is the only thing preventing the duplicate.
func TestCountNestedClaimsAChildOnce(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	var childDials atomic.Int32
	dial := func(_ context.Context, socket string) ([]map[string]any, error) {
		switch socket {
		case nestedSocket(1), nestedSocket(2):
			started <- struct{}{}
			<-release
			return []map[string]any{{"status": "running", "backend": "pi", "pid": float64(3)}}, nil
		case nestedSocket(3):
			childDials.Add(1)
		}
		return nil, nil
	}
	runs := []map[string]any{
		{"status": "running", "backend": "pi", "pid": float64(1)},
		{"status": "running", "backend": "pi", "pid": float64(2)},
	}
	done := make(chan int, 1)
	go func() {
		done <- CountNested(context.Background(), runs, func() (string, error) { return "/sockets", nil }, dial)
	}()
	<-started
	<-started
	close(release)
	if got := <-done; got != 2 {
		t.Fatalf("nested count = %d, want the shared child counted by both parents", got)
	}
	if got := int(childDials.Load()); got != 1 {
		t.Fatalf("shared child dialed %d times, want 1", got)
	}
}

// TestActiveRunDefaultsMissingStatus pins the reference's `run.status ??
// 'running'` default and its explicit-status vocabulary.
func TestActiveRunDefaultsMissingStatus(t *testing.T) {
	for _, run := range []map[string]any{
		{},
		{"status": nil},
		{"status": "running"},
		{"status": "IDLE"},
	} {
		if !activeRun(run) {
			t.Fatalf("activeRun(%v) = false, want active", run)
		}
	}
	for _, run := range []map[string]any{
		{"status": "done"},
		{"status": ""},
		{"status": 5},
	} {
		if activeRun(run) {
			t.Fatalf("activeRun(%v) = true, want inactive", run)
		}
	}
}

// TestNestedPIDReadsNumericShapes accepts the shapes a JSON decode and an
// in-process map can produce.
func TestNestedPIDReadsNumericShapes(t *testing.T) {
	for _, value := range []any{7, int64(7), float64(7)} {
		if pid, ok := nestedPID(value); !ok || pid != 7 {
			t.Fatalf("nestedPID(%T %v) = %d, %v, want 7, true", value, value, pid, ok)
		}
	}
	for _, value := range []any{0, -1, 7.5, "7", nil} {
		if pid, ok := nestedPID(value); ok {
			t.Fatalf("nestedPID(%T %v) = %d, true, want no PID", value, value, pid)
		}
	}
}
