package feed

import (
	"context"
	"errors"
	"testing"
)

// TestCountNestedWalksActivePiChildren counts every active run on each nested
// supervisor, recursing through pi children and stopping at a seen PID.
func TestCountNestedWalksActivePiChildren(t *testing.T) {
	socketDir := "/sockets"
	graphs := map[string][]map[string]any{
		"/sockets/avenor-mcp-100.sock": {
			{"status": "running", "backend": "pi", "pid": float64(200)},
			{"status": "done", "backend": "pi", "pid": float64(201)},
			{"status": "running", "backend": "poo", "pid": float64(202)},
		},
		"/sockets/avenor-mcp-200.sock": {
			{"status": "running", "backend": "pi", "pid": float64(100)}, // cycle back to the root
			{"status": "running", "backend": "pi", "pid": float64(300)},
		},
		"/sockets/avenor-mcp-300.sock": {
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
		if socket == "/sockets/avenor-mcp-100.sock" {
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

// TestCountNestedBoundsSupervisors proves an unbounded fan-out cannot turn one
// refresh into unbounded dials.
func TestCountNestedBoundsSupervisors(t *testing.T) {
	dials := 0
	dial := func(context.Context, string) ([]map[string]any, error) {
		dials++
		return nil, nil
	}
	runs := make([]map[string]any, 0, maxNestedSupervisors+50)
	for pid := 1; pid <= maxNestedSupervisors+50; pid++ {
		runs = append(runs, map[string]any{"status": "running", "backend": "pi", "pid": float64(pid)})
	}
	if got := CountNested(context.Background(), runs, func() (string, error) { return "/sockets", nil }, dial); got != 0 {
		t.Fatalf("nested count = %d, want 0: the roots have no active descendants", got)
	}
	if dials != maxNestedSupervisors {
		t.Fatalf("dials = %d, want the %d-supervisor cap", dials, maxNestedSupervisors)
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
