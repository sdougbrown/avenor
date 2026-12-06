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

// An explicit timeout is the caller's own bound: it is honored even past the
// budget, so a backgrounded call waits as long as the work takes.
func TestExplicitStatusTimeoutHonoredPastBudget(t *testing.T) {
	s, _ := newWaitBudgetServer(t, 25*time.Second)
	start := s.clock()
	_, result, err := s.handleAvenorStatus(context.Background(), nil, statusArgs{
		RunID: "run-1", WaitFor: "terminal", Timeout: "10m", View: "lifecycle",
	})
	if err != nil {
		t.Fatal(err)
	}
	status := statusOutputMap(t, result)
	if status["timed_out"] != true {
		t.Fatalf("status = %#v, want timed_out", status)
	}
	if _, ok := status["wait_clamped"]; ok {
		t.Fatalf("status = %#v, want no wait_clamped for an explicit timeout", status)
	}
	if elapsed := s.clock().Sub(start); elapsed < 10*time.Minute {
		t.Fatalf("clock advanced %v, want at least the requested 10m", elapsed)
	}
}

// A call that names no timeout gets the budget as its bound.
func TestMaxWaitClampsDefaultStatusWait(t *testing.T) {
	s, _ := newWaitBudgetServer(t, 25*time.Second)
	start := s.clock()
	_, result, err := s.handleAvenorStatus(context.Background(), nil, statusArgs{
		RunID: "run-1", WaitFor: "terminal", View: "lifecycle",
	})
	if err != nil {
		t.Fatal(err)
	}
	status := statusOutputMap(t, result)
	if status["timed_out"] != true || status["wait_clamped"] != true {
		t.Fatalf("status = %#v, want timed_out and wait_clamped", status)
	}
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

// An explicit result timeout is honored past the budget: a backgrounded call
// waits as long as the caller asked, unflagged.
func TestExplicitResultTimeoutHonoredPastBudget(t *testing.T) {
	s, _ := newWaitBudgetServer(t, 25*time.Second)
	start := s.clock()
	_, value, err := s.handleAvenorResult(context.Background(), nil, resultArgs{RunID: "run-1", Timeout: "10m"})
	if err != nil {
		t.Fatal(err)
	}
	result := value.(map[string]any)
	if result["ready"] != false || result["timed_out"] != true {
		t.Fatalf("result = %#v, want ready=false, timed_out", result)
	}
	if _, ok := result["wait_clamped"]; ok {
		t.Fatalf("result = %#v, want no wait_clamped for an explicit timeout", result)
	}
	if _, ok := result["wait_hint"]; ok {
		t.Fatalf("result = %#v, want no wait_hint without a clamped wait", result)
	}
	if elapsed := s.clock().Sub(start); elapsed < 10*time.Minute {
		t.Fatalf("clock advanced %v, want at least the requested 10m", elapsed)
	}
}

// An HTTP client cannot run a shell command naming the local socket, so the
// clamped hint guides another result call instead of the shell-side await.
func TestMaxWaitHTTPResultHintNamesResultCall(t *testing.T) {
	fake := &fakeClient{statusResult: map[string]any{"status": "running", "phase": "working"}}
	s, err := NewServer(Options{
		Transport:     "http",
		AuthToken:     "test-token",
		NoAutostart:   true,
		ControlClient: fake,
		MaxWait:       25 * time.Second,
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

	_, value, err := s.handleAvenorResult(context.Background(), nil, resultArgs{RunID: "run-1"})
	if err != nil {
		t.Fatal(err)
	}
	result := value.(map[string]any)
	if result["wait_clamped"] != true {
		t.Fatalf("result = %#v, want wait_clamped", result)
	}
	hint, _ := result["wait_hint"].(string)
	if !strings.Contains(hint, "result") || !strings.Contains(hint, "timeout") {
		t.Fatalf("wait_hint = %#v, want a backgrounded result-call nudge", result["wait_hint"])
	}
	if strings.Contains(hint, "avenor await") || strings.Contains(hint, "socket") {
		t.Fatalf("wait_hint = %#v, want no shell command an HTTP client cannot run", result["wait_hint"])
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

// TestWorkflowWaitClampPassesEffectiveTimeout pins the workflow wait's bound:
// the budget supplies it when the caller names no timeout, an explicit
// timeout passes through, and MaxWait=0 leaves the tool's 30s default.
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

	// Clamped: the caller named no timeout, so the budget supplies the bound.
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
