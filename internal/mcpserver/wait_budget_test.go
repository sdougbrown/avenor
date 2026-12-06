package mcpserver

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func newWaitBudgetServer(t *testing.T, maxWait time.Duration) (*Server, *fakeClient) {
	t.Helper()
	fake := &fakeClient{statusResult: map[string]any{"status": "running", "phase": "working"}}
	s, err := NewServer(Options{
		Transport:     "stdio",
		NoAutostart:   true,
		ControlClient: fake,
		MaxWait:       maxWait,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 7, 31, 0, 0, 0, 0, time.UTC)
	s.clock = func() time.Time { return now }
	s.sleep = func(ctx context.Context, delay time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		now = now.Add(delay)
		return nil
	}
	return s, fake
}

func TestMaxWaitClampsOverMaxStatusWait(t *testing.T) {
	s, _ := newWaitBudgetServer(t, 25*time.Second)
	start := s.clock()
	_, result, err := s.handleAvenorStatus(context.Background(), nil, statusArgs{
		RunID: "run-1", WaitFor: "terminal", Timeout: "10m", View: "lifecycle",
	})
	if err != nil {
		t.Fatal(err)
	}
	status := statusOutputMap(t, result)
	if status["timed_out"] != true || status["wait_clamped"] != true {
		t.Fatalf("status = %#v, want timed_out and wait_clamped", status)
	}
	// The wait polled until the clamp, not just flagged it: the fake clock
	// advanced to at least the budget.
	if elapsed := s.clock().Sub(start); elapsed < 25*time.Second {
		t.Fatalf("clock advanced %v, want at least the 25s budget", elapsed)
	}
}

func TestMaxWaitDoesNotFlagUnderMaxStatusWait(t *testing.T) {
	s, _ := newWaitBudgetServer(t, 25*time.Second)
	start := s.clock()
	_, result, err := s.handleAvenorStatus(context.Background(), nil, statusArgs{
		RunID: "run-1", WaitFor: "terminal", Timeout: "5s", View: "lifecycle",
	})
	if err != nil {
		t.Fatal(err)
	}
	status := statusOutputMap(t, result)
	if status["timed_out"] != true {
		t.Fatalf("status = %#v, want timed_out", status)
	}
	if _, ok := status["wait_clamped"]; ok {
		t.Fatalf("status = %#v, want no wait_clamped", status)
	}
	// The wait stopped at the requested duration, not the budget.
	if elapsed := s.clock().Sub(start); elapsed != 5*time.Second {
		t.Fatalf("clock advanced %v, want exactly the 5s request (not the budget)", elapsed)
	}
}

func TestMaxWaitPermissionInterruptNotFlagged(t *testing.T) {
	s, fake := newWaitBudgetServer(t, 25*time.Second)
	fake.statusResult = map[string]any{"status": "running", "pending_permission": true}
	_, result, err := s.handleAvenorStatus(context.Background(), nil, statusArgs{
		RunID: "run-1", WaitFor: "terminal", View: "lifecycle",
	})
	if err != nil {
		t.Fatal(err)
	}
	status := statusOutputMap(t, result)
	// A pending permission interrupts the wait (timedOut=false), so neither
	// timed_out nor wait_clamped is flagged even under a clamp budget.
	if _, ok := status["timed_out"]; ok {
		t.Fatalf("status = %#v, want no timed_out (permission interrupt)", status)
	}
	if _, ok := status["wait_clamped"]; ok {
		t.Fatalf("status = %#v, want no wait_clamped (permission interrupt)", status)
	}
}

func TestMaxWaitZeroDisablesClamp(t *testing.T) {
	s, _ := newWaitBudgetServer(t, 0)

	// Unbounded wait (no timeout) is not clamped: the fake sleep surfaces
	// context.Canceled to end the otherwise endless poll loop.
	s.sleep = func(context.Context, time.Duration) error { return context.Canceled }
	_, _, err := s.handleAvenorStatus(context.Background(), nil, statusArgs{
		RunID: "run-1", WaitFor: "terminal",
	})
	if err != context.Canceled {
		t.Fatalf("error = %v, want context.Canceled from unbounded wait", err)
	}

	// An explicit timeout still bounds the wait and never flags a clamp.
	s2, _ := newWaitBudgetServer(t, 0)
	_, result, err := s2.handleAvenorStatus(context.Background(), nil, statusArgs{
		RunID: "run-1", WaitFor: "terminal", Timeout: "5s", View: "lifecycle",
	})
	if err != nil {
		t.Fatal(err)
	}
	status := statusOutputMap(t, result)
	if status["timed_out"] != true {
		t.Fatalf("status = %#v, want timed_out", status)
	}
	if _, ok := status["wait_clamped"]; ok {
		t.Fatalf("status = %#v, want no wait_clamped", status)
	}
}

func TestMaxWaitClampsUnboundedResultWait(t *testing.T) {
	s, _ := newWaitBudgetServer(t, 25*time.Second)
	_, value, err := s.handleAvenorResult(context.Background(), nil, resultArgs{RunID: "run-1"})
	if err != nil {
		t.Fatal(err)
	}
	result := value.(map[string]any)
	if result["ready"] != false || result["timed_out"] != true || result["wait_clamped"] != true {
		t.Fatalf("result = %#v, want ready=false, timed_out, wait_clamped", result)
	}
	// The clamp cut the wait: the response nudges the caller at the shell-side
	// await instead of a re-call loop.
	hint, _ := result["wait_hint"].(string)
	if !strings.Contains(hint, "avenor await") || !strings.Contains(hint, "background") {
		t.Fatalf("wait_hint = %#v, want a background avenor await nudge", result["wait_hint"])
	}
}

func TestMaxWaitDoesNotFlagSatisfiedWait(t *testing.T) {
	fake := &fakeClient{statusResult: map[string]any{"status": "done"}}
	s, err := NewServer(Options{
		Transport:     "stdio",
		NoAutostart:   true,
		ControlClient: fake,
		MaxWait:       25 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, result, err := s.handleAvenorStatus(context.Background(), nil, statusArgs{
		RunID: "run-1", WaitFor: "terminal", View: "lifecycle",
	})
	if err != nil {
		t.Fatal(err)
	}
	status := statusOutputMap(t, result)
	if status["status"] != "done" || status["timed_out"] == true {
		t.Fatalf("status = %#v, want satisfied wait", status)
	}
	if _, ok := status["wait_clamped"]; ok {
		t.Fatalf("status = %#v, want no wait_clamped", status)
	}

	_, value, err := s.handleAvenorResult(context.Background(), nil, resultArgs{RunID: "run-1"})
	if err != nil {
		t.Fatal(err)
	}
	res := value.(map[string]any)
	if res["ready"] != true {
		t.Fatalf("result = %#v, want ready", res)
	}
	if _, ok := res["wait_clamped"]; ok {
		t.Fatalf("result = %#v, want no wait_clamped", res)
	}
	if _, ok := res["wait_hint"]; ok {
		t.Fatalf("result = %#v, want no wait_hint without a clamped wait", res)
	}
}

func TestWorkflowWaitClampPassesEffectiveTimeout(t *testing.T) {
	newS := func(maxWait time.Duration) (*Server, *fakeClient) {
		s, fake := newWaitBudgetServer(t, maxWait)
		return s, fake
	}
	call := func(s *Server, args string) map[string]any {
		t.Helper()
		result, err := s.handleAvenorWorkflow(context.Background(), &mcpsdk.CallToolRequest{
			Params: &mcpsdk.CallToolParamsRaw{Arguments: json.RawMessage(args)},
		})
		if err != nil {
			t.Fatal(err)
		}
		return result.StructuredContent.(map[string]any)
	}

	// Clamped: default 30s request exceeds the 25s budget.
	s, fake := newS(25 * time.Second)
	fake.workflowWaitResult = map[string]any{"terminal": false, "timed_out": true}
	result := call(s, `{"action":"wait","workflow_id":"wf-1"}`)
	if got := len(fake.workflowWaitCalls); got != 1 {
		t.Fatalf("workflow wait calls = %d, want 1", got)
	}
	if got := fake.workflowWaitCalls[0].timeout; got != 25*time.Second {
		t.Fatalf("WorkflowWait timeout = %v, want 25s", got)
	}
	if result["wait_clamped"] != true {
		t.Fatalf("result = %#v, want wait_clamped", result)
	}

	// Terminal result inside the budget is never flagged.
	s, fake = newS(25 * time.Second)
	fake.workflowWaitResult = map[string]any{"terminal": true, "timed_out": false}
	result = call(s, `{"action":"wait","workflow_id":"wf-1"}`)
	if _, ok := result["wait_clamped"]; ok {
		t.Fatalf("result = %#v, want no wait_clamped", result)
	}

	// Under-max explicit timeout passes through unflagged.
	s, fake = newS(25 * time.Second)
	fake.workflowWaitResult = map[string]any{"terminal": false, "timed_out": true}
	call(s, `{"action":"wait","workflow_id":"wf-1","timeout":"10s"}`)
	if got := fake.workflowWaitCalls[0].timeout; got != 10*time.Second {
		t.Fatalf("WorkflowWait timeout = %v, want 10s", got)
	}

	// MaxWait=0 passes the raw request through.
	s, fake = newS(0)
	fake.workflowWaitResult = map[string]any{"terminal": false, "timed_out": true}
	call(s, `{"action":"wait","workflow_id":"wf-1"}`)
	if got := fake.workflowWaitCalls[0].timeout; got != 30*time.Second {
		t.Fatalf("WorkflowWait timeout = %v, want 30s", got)
	}
}
