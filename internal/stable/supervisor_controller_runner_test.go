package stable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/workflow"
	"github.com/sdougbrown/avenor/internal/workflowcontroller"
)

// runnerExecutor is a workflow.Executor fake for controller-runner integration
// tests. It records every dispatched ExecutorContext, blocks the dispatch
// until the test releases it, and then either completes the workflow node with
// the granted lease (the machine handoff a real child runtime performs) or,
// when abandoned, returns without touching workflow state so the attempt stays
// durably live across a simulated supervisor death.
type runnerExecutor struct {
	mgr       func() *workflow.Manager
	started   chan workflow.ExecutorContext
	pending   chan chan struct{}
	failFirst atomic.Int32 // number of initial calls that fail (start failure)
	abandon   atomic.Bool  // released dispatches leave the attempt live
}

func newRunnerExecutor(mgr func() *workflow.Manager) *runnerExecutor {
	return &runnerExecutor{
		mgr:     mgr,
		started: make(chan workflow.ExecutorContext, 64),
		pending: make(chan chan struct{}, 64),
	}
}

func (e *runnerExecutor) Dispatch(_ context.Context, ec workflow.ExecutorContext) error {
	if n := e.failFirst.Add(-1); n >= 0 {
		return fmt.Errorf("injected executor start failure (%d remaining)", n)
	}
	select {
	case e.started <- ec:
	default:
	}
	done := make(chan struct{})
	e.pending <- done
	<-done
	if e.abandon.Load() {
		// Leave the attempt durably live: no completion, no termination.
		return nil
	}
	payload, err := json.Marshal(map[string]any{
		"op":            "complete",
		"node_id":       string(ec.NodeID),
		"activation_id": string(ec.ActivationID),
		"attempt_id":    string(ec.AttemptID),
		"lease_id":      ec.LeaseID,
		"owner_token":   ec.OwnerToken,
		"outcome":       "done",
	})
	if err != nil {
		return err
	}
	_, err = e.mgr().WorkflowCommand(string(ec.WorkflowID), payload)
	return err
}

// finish releases one blocked dispatch, completing (or abandoning) it.
func (e *runnerExecutor) finish() {
	done := <-e.pending
	close(done)
}

// drainFinished unblocks every dispatch blocked at cleanup time. Callers must
// have disabled the controller first so released workers are not replaced by
// fresh dispatches.
func (e *runnerExecutor) drainFinished() {
	deadline := time.Now().Add(2 * time.Second)
	quiescent := 0
	for quiescent < 2 && time.Now().Before(deadline) {
		select {
		case done := <-e.pending:
			close(done)
			quiescent = 0
		default:
			quiescent++
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// runnerFixture wires a supervisor over a workflow root with either a blocking
// admission provider (real runtimes) or a runnerExecutor (controller-dispatch
// without real runtimes).
type runnerFixture struct {
	sup          *Supervisor
	mgr          *workflow.Manager
	cstore       *workflowcontroller.ControllerStore
	controllerID string        // controller this fixture owns and disables at cleanup
	release      chan struct{} // real-provider mode gate
	closeOnce    sync.Once
	exec         *runnerExecutor
	workflowIDs  []string // workflows created by the test, in order
}

// releaseProvider unblocks every runtime blocked in the admission provider
// (idempotent).
func (f *runnerFixture) releaseProvider() { f.closeOnce.Do(func() { close(f.release) }) }

// newRunnerFixture builds a supervisor on the given workflow root ("" for a
// fresh temp dir). realProvider selects the provider mode; the executor mode
// registers a runnerExecutor as the run action's executor.
func newRunnerFixture(t *testing.T, name, root string, maxRuntimes, maxTreeBudget int, realProvider bool) *runnerFixture {
	t.Helper()
	if root == "" {
		root = filepath.Join(t.TempDir(), "wfroot")
	}
	sup := newTestSupervisor(t, Config{
		ControlSocket:   newStableSocketPath(t, name),
		MaxRuntimes:     maxRuntimes,
		MaxTreeBudget:   maxTreeBudget,
		ShutdownTimeout: 0,
		WorkflowRoot:    root,
	})
	// The startup barrier starts leader loops for recovered enabled
	// controllers, so the fast test cadence must be set before the barrier
	// runs.
	sup.controllerRenewInterval = 25 * time.Millisecond
	mgr, cstore, err := sup.workflowBarrierResult()
	if err != nil {
		t.Fatalf("workflow barrier: %v", err)
	}
	f := &runnerFixture{sup: sup, mgr: mgr, cstore: cstore, controllerID: "c1", release: make(chan struct{})}
	if realProvider {
		sup.newProviderFunc = func(_ runtime.StartOptions, _ string) (runtime.Provider, error) {
			return &blockingAdmissionProvider{release: f.release}, nil
		}
	} else {
		f.exec = newRunnerExecutor(func() *workflow.Manager { return sup.workflowManager() })
		mgr.RegisterExecutor(workflow.ActionRun, f.exec)
	}
	t.Cleanup(func() { f.stop(t) })
	return f
}

// stop tears the fixture down in a deadlock-free order: disable controllers so
// no fresh dispatch starts, unblock in-flight dispatches, stop the leader
// loops, then cancel any real runtimes before the workflow root disappears.
func (f *runnerFixture) stop(t *testing.T) {
	t.Helper()
	// Disable first so no canceled attempt's retry re-arm triggers a fresh
	// dispatch during teardown.
	if _, err := f.cstore.SetDesiredState(f.controllerID, workflowcontroller.DesiredDisabled, "test cleanup"); err != nil {
		t.Logf("cleanup disable: %v", err)
	}
	if f.exec != nil {
		f.exec.drainFinished()
	}
	f.releaseProvider()
	f.sup.stopControllerLoops()
	for _, rt := range f.sup.listRuntimes() {
		if id, ok := rt["runtime_id"].(string); ok {
			_ = f.sup.cancelRuntime(id)
		}
	}
	waitFor(t, f.sup.supervisorIdentity()+" runtimes terminal at cleanup", func() bool {
		return activeRuntimeCount(f.sup) == 0
	})
	// The terminal attempt-termination write lags the runtime's completed
	// flag; give it the same settle window the dispatch tests use.
	time.Sleep(100 * time.Millisecond)
	_ = f.sup.broker.Stop()
	f.sup.stopReaper()
}

// waitForReason is waitFor with a state dump on timeout, so a load-shaped
// failure reports the controller's outcome, backoff, and capacity fields
// instead of only the fact that the predicate never held.
func waitForReason(t *testing.T, what string, cond func() bool, reason func() string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s (%s)", what, reason())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// addWorkflow registers the standard one-node auto-dispatch template under a
// unique id, instantiates it, and returns the workflow id.
func (f *runnerFixture) addWorkflow(t *testing.T, name, controllerID, concurrencyKey string) string {
	t.Helper()
	tmplID := "tmpl-runner-" + name
	if _, err := f.mgr.WorkflowCreate(dispatchTemplateJSONTTL(t, tmplID, controllerID, concurrencyKey, 900)); err != nil {
		t.Fatalf("WorkflowCreate %s: %v", tmplID, err)
	}
	out, err := f.mgr.WorkflowInstantiate(mustJSON(t, map[string]string{"template_id": tmplID, "template_version": "1"}))
	if err != nil {
		t.Fatalf("WorkflowInstantiate %s: %v", tmplID, err)
	}
	wf, ok := out.(map[string]any)["workflow_id"].(string)
	if !ok || wf == "" {
		t.Fatalf("instantiate result missing workflow_id: %#v", out)
	}
	return wf
}

// enableController creates (unless it already exists, as after a restart),
// enables, and starts the leader loop for the controller with a fast renew
// cadence.
func (f *runnerFixture) enableController(t *testing.T, id string, maxInflight int) {
	t.Helper()
	if _, err := f.sup.WorkflowControllerCreate(createControllerParams(t, id, maxInflight)); err != nil &&
		!errors.Is(err, workflowcontroller.ErrConflict) {
		t.Fatalf("controller create: %v", err)
	}
	if _, err := f.sup.WorkflowControllerEnable(id); err != nil {
		t.Fatalf("controller enable: %v", err)
	}
	waitForControllerLeader(t, f.cstore, id, func(rec workflowcontroller.ControllerRecord) bool {
		return rec.Leader.OwnerID == f.sup.supervisorIdentity()
	})
}

// workflowInstance reads the instance snapshot for a workflow.
func (f *runnerFixture) workflowInstance(t *testing.T, wf string) workflow.WorkflowInstance {
	t.Helper()
	insp, err := f.mgr.WorkflowInspect(wf)
	if err != nil {
		t.Fatalf("WorkflowInspect %s: %v", wf, err)
	}
	inst, ok := insp.(map[string]any)["instance"].(workflow.WorkflowInstance)
	if !ok {
		t.Fatalf("inspect %s missing instance: %#v", wf, insp)
	}
	return inst
}

// runningAttempts returns the workflow's attempts in starting/running status.
func (f *runnerFixture) runningAttempts(t *testing.T, wf string) []workflow.Attempt {
	t.Helper()
	var out []workflow.Attempt
	for _, a := range f.workflowInstance(t, wf).Attempts {
		if a.Status == workflow.AttemptStarting || a.Status == workflow.AttemptRunning {
			out = append(out, a)
		}
	}
	return out
}

// waitRunning polls until the workflow has exactly one live attempt.
func (f *runnerFixture) waitRunning(t *testing.T, wf string) {
	t.Helper()
	waitFor(t, "workflow "+wf+" running attempt", func() bool {
		return len(f.runningAttempts(t, wf)) == 1
	})
}

// exhaustTreeBudget acquires a tree-budget slot and signals the capacity
// change, returning a release func that frees the slot (and signals the
// release). It lets a test exhaust the tree budget without touching the
// supervisor's tree-budget fields directly. The controller's dispatch retry
// loop acquires and releases the same slot on every pass, so a single attempt
// can lose that race; retry until the slot is held.
func (f *runnerFixture) exhaustTreeBudget(t *testing.T) (release func()) {
	t.Helper()
	var token string
	waitFor(t, "free tree budget slot", func() bool {
		tok, err := f.sup.acquireTreeAdmission()
		if err != nil {
			return false
		}
		token = tok
		return true
	})
	f.sup.signalCapacityChange()
	return func() {
		f.sup.treeBudgetMu.Lock()
		b := f.sup.treeBudget
		f.sup.treeBudgetMu.Unlock()
		if b != nil {
			b.Release(token)
		}
		f.sup.signalCapacityChange()
	}
}

// TestControllerRunnerAutoProgressesMultipleWorkflows proves several
// independent controller-dispatched workflows run to terminal completion with
// no manual start: the runner dispatches every ready candidate, the executor
// handoff completes each node with its granted lease, and all instances reach
// completed.
func TestControllerRunnerAutoProgressesMultipleWorkflows(t *testing.T) {
	t.Parallel()
	f := newRunnerFixture(t, "runner-auto", "", 4, 4, false)
	var wfs []string
	for _, name := range []string{"alpha", "beta", "gamma"} {
		wfs = append(wfs, f.addWorkflow(t, "auto-"+name, "c1", ""))
	}
	f.enableController(t, "c1", 5)

	// All three workflows dispatch automatically, with no manual start.
	waitFor(t, "three automatic dispatches", func() bool { return len(f.exec.started) >= 3 })
	for _, wf := range wfs {
		f.waitRunning(t, wf)
		if got := len(f.workflowInstance(t, wf).Attempts); got != 1 {
			t.Fatalf("workflow %s has %d attempts, want exactly one automatic dispatch", wf, got)
		}
	}

	// Release each attempt: the executor completes the node with the lease
	// the runner's dispatch granted.
	for range wfs {
		f.exec.finish()
	}
	for _, wf := range wfs {
		waitFor(t, "workflow "+wf+" terminal", func() bool {
			return f.workflowInstance(t, wf).Status == workflow.WorkflowCompleted
		})
		if outcome := f.workflowInstance(t, wf).TerminalOutcome; outcome != "done" {
			t.Fatalf("workflow %s terminal outcome = %q, want done", wf, outcome)
		}
	}
}

// TestControllerRunnerNeverExceedsMaxInflight proves concurrent controller
// dispatching never exceeds max_inflight or the supervisor's local admission:
// with max_inflight=2 and four ready workflows, only two runtimes are ever
// live at once, and the remaining two dispatch only as earlier attempts go
// terminal.
func TestControllerRunnerNeverExceedsMaxInflight(t *testing.T) {
	t.Parallel()
	f := newRunnerFixture(t, "runner-bound", "", 4, 4, true)
	for _, name := range []string{"w1", "w2", "w3", "w4"} {
		f.workflowIDs = append(f.workflowIDs, f.addWorkflow(t, "bound-"+name, "c1", ""))
	}
	f.enableController(t, "c1", 2)

	// Sample the live-runtime bound continuously while the runner works.
	var maxActive atomic.Int32
	sampling := make(chan struct{})
	go func() {
		defer close(sampling)
		for {
			n := int32(activeRuntimeCount(f.sup))
			for {
				cur := maxActive.Load()
				if n <= cur || maxActive.CompareAndSwap(cur, n) {
					break
				}
			}
			select {
			case <-f.release:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()

	waitFor(t, "first two dispatches", func() bool { return activeRuntimeCount(f.sup) == 2 })
	// Several fast passes must not exceed the bound while two runtimes are
	// unreported.
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if n := activeRuntimeCount(f.sup); n > 2 {
			t.Fatalf("%d live runtimes with max_inflight=2", n)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Release the first two: they go terminal and the remaining two
	// dispatch automatically.
	f.releaseProvider()
	<-sampling
	if max := maxActive.Load(); max > 2 {
		t.Fatalf("peak live runtimes = %d, want <= max_inflight (2) and <= local admission", max)
	}
	// The second pair dispatches as the first pair goes terminal. The second
	// pair can dispatch and finish between two samples: the runtime count only
	// drops after each released child finishes teardown, and the executor
	// completes its node immediately. So the fact to wait on is the durable
	// one, all four attempts recorded, not "exactly two live" (which can be
	// true only for an instant). The sampled peak above still proves the bound.
	waitForReason(t, "all four attempts recorded", func() bool {
		total := 0
		for _, wf := range f.workflowIDs {
			total += len(f.workflowInstance(t, wf).Attempts)
		}
		return total == 4
	}, func() string {
		status, err := f.sup.WorkflowControllerStatus("c1")
		if err != nil {
			return fmt.Sprintf("controller status: %v; runtimes=%d", err, activeRuntimeCount(f.sup))
		}
		return fmt.Sprintf("runtimes=%d controller=%v", activeRuntimeCount(f.sup), status)
	})
	// Let the final two runtimes park before cleanup re-closes release.
}

// TestControllerRunnerReplenishesAfterTerminalAttempt proves replenishment:
// with max_inflight=1 and two ready workflows, the second dispatches as soon
// as the first attempt terminates, driven by the manager's change
// notification on the terminal attempt — no external signal from the test.
func TestControllerRunnerReplenishesAfterTerminalAttempt(t *testing.T) {
	t.Parallel()
	f := newRunnerFixture(t, "runner-replenish", "", 4, 4, false)
	wf1 := f.addWorkflow(t, "replenish-1", "c1", "")
	wf2 := f.addWorkflow(t, "replenish-2", "c1", "")
	f.enableController(t, "c1", 1)

	// Only the first workflow dispatches at max_inflight=1.
	waitFor(t, "first dispatch", func() bool { return len(f.exec.started) >= 1 })
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if n := len(f.exec.started); n > 1 {
			t.Fatalf("%d dispatches with max_inflight=1", n)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Terminate the first attempt: its completion commits a workflow
	// transition, the change notification wakes the runner, and the second
	// workflow dispatches without any test-driven signal.
	f.exec.finish()
	waitFor(t, "second dispatch after replenishment", func() bool {
		return len(f.exec.started) >= 2
	})
	f.waitRunning(t, wf2)
	waitFor(t, "first attempt no longer live", func() bool {
		for _, la := range f.mgr.LiveAttempts() {
			if string(la.Identity.WorkflowID) == wf1 {
				return false
			}
		}
		return true
	})
	if f.workflowInstance(t, wf1).Status != workflow.WorkflowCompleted {
		t.Fatalf("first workflow status = %q, want completed", f.workflowInstance(t, wf1).Status)
	}

	// The second completes the same way.
	f.exec.finish()
	waitFor(t, "second workflow terminal", func() bool {
		return f.workflowInstance(t, wf2).Status == workflow.WorkflowCompleted
	})
}

// waitBlockedSource polls the controller status until the runner reports a
// capacity block from the given source.
func waitBlockedSource(t *testing.T, f *runnerFixture, id, source string) {
	t.Helper()
	waitFor(t, "capacity blocked ("+source+") in runner status", func() bool {
		st, err := f.sup.WorkflowControllerStatus(id)
		if err != nil {
			return false
		}
		blocked, ok := st.(map[string]any)["capacity_blocked"].(map[string]any)
		return ok && blocked["source"] == source
	})
}

// TestControllerRunnerFullCapacityWaitThenProgress proves the runner waits
// when admission is exhausted and dispatches as soon as capacity frees: no
// dispatch while a manual runtime holds the only local slot, then an
// automatic dispatch after it is canceled.
func TestControllerRunnerFullCapacityWaitThenProgress(t *testing.T) {
	t.Parallel()
	f := newRunnerFixture(t, "runner-capacity", "", 1, 4, true)
	wf := f.addWorkflow(t, "capacity-1", "c1", "")
	// Exhaust the single local slot with an ordinary runtime before the
	// controller leads.
	res, err := f.sup.spawn(SpawnParams{Prompt: "occupy", Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("occupy spawn: %v", err)
	}
	f.enableController(t, "c1", 5)

	// The runner observes the capacity block and does not dispatch.
	waitBlockedSource(t, f, "c1", "local")
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if n := len(f.runningAttempts(t, wf)); n > 0 {
			t.Fatalf("workflow dispatched while local admission was exhausted")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Free the slot: the runtime parks, capacity signals fire, and the
	// runner dispatches the workflow without any workflow-store change from
	// the test.
	_ = f.sup.cancelRuntime(res.RuntimeID)
	f.waitRunning(t, wf)
	if got := len(f.workflowInstance(t, wf).Attempts); got != 1 {
		t.Fatalf("workflow has %d attempts after capacity freed, want 1", got)
	}
}

// TestControllerRunnerRetriesFailedAttempt proves retry readiness
// re-dispatches: a failed executor start records the terminal failure, the
// retry policy re-arms the activation, and the runner re-dispatches it
// automatically.
func TestControllerRunnerRetriesFailedAttempt(t *testing.T) {
	t.Parallel()
	f := newRunnerFixture(t, "runner-retry", "", 4, 4, false)
	f.exec.failFirst.Store(1)
	wf := f.addWorkflow(t, "retry-1", "c1", "")
	f.enableController(t, "c1", 2)

	// The first dispatch fails pre-start; the retry policy re-arms and the
	// runner dispatches a second attempt with no external signal. (The
	// failed call never reaches the executor body, so one started record
	// is the successful retry.)
	waitFor(t, "retry re-dispatch after failed start", func() bool {
		return len(f.exec.started) >= 1 && len(f.workflowInstance(t, wf).Attempts) >= 2
	})
	inst := f.workflowInstance(t, wf)
	if got := len(inst.Attempts); got != 2 {
		t.Fatalf("attempts = %d, want 2 (failed first + retry)", got)
	}
	if inst.Attempts[0].Status != workflow.AttemptFailed {
		t.Fatalf("first attempt status = %q, want failed", inst.Attempts[0].Status)
	}
	f.waitRunning(t, wf)

	f.exec.finish()
	waitFor(t, "workflow terminal after retry", func() bool {
		return f.workflowInstance(t, wf).Status == workflow.WorkflowCompleted
	})
}

// TestControllerRunnerGateParkedActivationNeverDispatched proves a parked
// activation is not a dispatch candidate: after the node's completion is
// parked on a required gate (the same non-claimable-status rule checkpoint
// parking rests on — see claimableActivationStatus), the runner never
// dispatches it again.
func TestControllerRunnerGateParkedActivationNeverDispatched(t *testing.T) {
	t.Parallel()
	f := newRunnerFixture(t, "runner-parked", "", 4, 4, false)
	tmplID := "tmpl-runner-parked"
	gated := map[string]any{
		"schema_version":   1,
		"template_id":      tmplID,
		"template_version": "1",
		"entry_nodes":      []string{"start"},
		"nodes": []any{map[string]any{
			"id":           "start",
			"action":       map[string]any{"type": "run", "prompt": "do the thing"},
			"dispatch":     map[string]any{"mode": "auto", "controller_id": "c1"},
			"gates":        []any{map[string]any{"id": "review", "type": "human", "required": true}},
			"retry_policy": map[string]any{"max_attempts": 3, "exhaustion": "block"},
		}},
		"terminal_outcomes":    []string{"done"},
		"default_lease_policy": map[string]any{"ttl_seconds": 900},
	}
	if _, err := f.mgr.WorkflowCreate(mustJSON(t, gated)); err != nil {
		t.Fatalf("WorkflowCreate: %v", err)
	}
	out, err := f.mgr.WorkflowInstantiate(mustJSON(t, map[string]string{"template_id": tmplID, "template_version": "1"}))
	if err != nil {
		t.Fatalf("WorkflowInstantiate: %v", err)
	}
	wf := out.(map[string]any)["workflow_id"].(string)
	f.enableController(t, "c1", 5)

	waitFor(t, "gated node dispatched", func() bool { return len(f.exec.started) >= 1 })
	f.waitRunning(t, wf)

	// Completing parks the activation awaiting the unresolved required gate.
	f.exec.finish()
	waitFor(t, "activation parked awaiting_gate", func() bool {
		insp, err := f.mgr.WorkflowInspect(wf)
		if err != nil {
			return false
		}
		acts := insp.(map[string]any)["activations"].([]workflow.Activation)
		for _, act := range acts {
			if string(act.NodeID) == "start" && act.Status == workflow.ActivationAwaitingGate {
				return true
			}
		}
		return false
	})

	// The parked activation is not a candidate and is never re-dispatched,
	// across several fast reconcile passes.
	cands, err := f.mgr.CandidatesForController("c1", 10)
	if err != nil {
		t.Fatalf("CandidatesForController: %v", err)
	}
	if len(cands) != 0 {
		t.Fatalf("parked activation returned %d candidates, want 0", len(cands))
	}
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if n := len(f.exec.started); n > 1 {
			t.Fatalf("parked activation re-dispatched: %d executor starts", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := len(f.workflowInstance(t, wf).Attempts); got != 1 {
		t.Fatalf("attempts = %d, want exactly the one parked attempt", got)
	}
}

// TestControllerRunnerRestartResumesWithoutDuplicateDispatch proves a
// supervisor restart on the same workflow root resumes leadership and
// continues progress without duplicating an already-running attempt: the
// surviving live attempt from the old supervisor is stale for selection and
// only the new workflow is dispatched.

// waitForDeadline is waitFor with a caller-supplied deadline.
func waitForDeadline(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestControllerRunnerRestartResumesWithoutDuplicateDispatch(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), "wfroot")
	store := workflowcontroller.NewStore(root)

	fa := newRunnerFixture(t, "runner-restart-a", root, 4, 4, false)
	wf1 := fa.addWorkflow(t, "restart-1", "c1", "")
	fa.enableController(t, "c1", 4)
	waitFor(t, "first supervisor dispatched wf1", func() bool { return len(fa.exec.started) >= 1 })
	fa.waitRunning(t, wf1)

	// The old supervisor "dies": its in-flight dispatch abandons (the
	// attempt stays durably live) and its leader loop stops.
	fa.exec.abandon.Store(true)
	fa.exec.finish()
	fa.sup.stopControllerLoops()
	if rec, _, err := store.Get("c1"); err != nil || rec.Leader != nil {
		t.Fatalf("lease not released on restart: rec=%+v err=%v", rec, err)
	}

	// A new supervisor on the same root recovers state, re-acquires
	// leadership, and continues progress.
	fb := newRunnerFixture(t, "runner-restart-b", root, 4, 4, false)
	wf2 := fb.addWorkflow(t, "restart-2", "c1", "")
	fb.enableController(t, "c1", 4)
	if rec := waitForControllerLeader(t, store, "c1", func(rec workflowcontroller.ControllerRecord) bool {
		return rec.Leader.OwnerID == fb.sup.supervisorIdentity()
	}); rec.Leader.OwnerEpoch != 2 {
		t.Fatalf("restarted leader epoch = %d, want 2", rec.Leader.OwnerEpoch)
	}

	// The new workflow dispatches under the new supervisor; the surviving
	// attempt is never duplicated.
	// The manager's change notification is a coalescing hint (it may be
	// dropped when commits land during a pass), so continued progress after
	// the restart is bounded by the runner's 5s anti-entropy refresh rather
	// than instant signal delivery.
	waitForDeadline(t, 12*time.Second, "restarted supervisor dispatched wf2", func() bool {
		return len(fb.exec.started) >= 1
	})
	fb.waitRunning(t, wf2)
	inst1 := fb.workflowInstance(t, wf1)
	if got := len(inst1.Attempts); got != 1 {
		t.Fatalf("surviving workflow has %d attempts after restart, want exactly 1 (no duplicate dispatch)", got)
	}
	if st := inst1.Attempts[0].Status; st != workflow.AttemptRunning && st != workflow.AttemptStarting {
		t.Fatalf("surviving attempt status = %q, want still live", st)
	}
	if got := len(fb.exec.started); got != 1 {
		t.Fatalf("restarted supervisor dispatched %d workflows, want only the new one", got)
	}
}

// TestControllerRunnerCollidingRuntimeIDsIndependentProgress proves two
// supervisors whose runtimes both expose the colliding rt_1 id do not
// cross-correlate in-flight views: each supervisor's runner dispatches and
// tracks only its own controller's workflow, and both progress concurrently.
func TestControllerRunnerCollidingRuntimeIDsIndependentProgress(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), "wfroot")
	f1 := newRunnerFixture(t, "runner-rt-a", root, 2, 4, true)
	f2 := newRunnerFixture(t, "runner-rt-b", root, 2, 4, true)
	f2.controllerID = "c2"
	wf1 := f1.addWorkflow(t, "rt-1", "c1", "")
	wf2 := f2.addWorkflow(t, "rt-2", "c2", "")
	f1.enableController(t, "c1", 1)
	f2.enableController(t, "c2", 1)

	waitFor(t, "both supervisors dispatched their own workflow", func() bool {
		return activeRuntimeCount(f1.sup) == 1 && activeRuntimeCount(f2.sup) == 1
	})

	// Both runtimes exist under the colliding id rt_1.
	for _, f := range []*runnerFixture{f1, f2} {
		rts := f.sup.listRuntimes()
		if len(rts) != 1 || rts[0]["runtime_id"] != "rt_1" {
			t.Fatalf("runtime list = %+v, want exactly one runtime with the colliding id rt_1", rts)
		}
	}

	// Each attempt records its own workflow identity with the colliding
	// runtime id, and neither supervisor's runner touches the other's
	// workflow across reconcile passes. Assert the fact now, then keep
	// checking it while both runners actually reconcile: a sleep window
	// proves nothing on a loaded runner, where the passes it was meant to
	// cover may not have run before it ended.
	assertOwnAttempt := func() {
		t.Helper()
		for _, tc := range []struct {
			f  *runnerFixture
			wf string
		}{{f1, wf1}, {f2, wf2}} {
			att := tc.f.runningAttempts(t, tc.wf)
			if len(att) != 1 {
				t.Fatalf("workflow %s has %d live attempts, want exactly its own 1", tc.wf, len(att))
			}
		}
	}
	assertOwnAttempt()
	lastReconcile := func(f *runnerFixture) time.Time {
		t.Helper()
		st, err := f.sup.WorkflowControllerStatus(f.controllerID)
		if err != nil {
			t.Fatalf("controller status: %v", err)
		}
		at, _ := st.(map[string]any)["last_reconcile"].(time.Time)
		return at
	}
	f1Before, f2Before := lastReconcile(f1), lastReconcile(f2)
	waitForDeadline(t, 12*time.Second, "both runners reconciled again", func() bool {
		return lastReconcile(f1).After(f1Before) && lastReconcile(f2).After(f2Before)
	})
	assertOwnAttempt()
	for _, tc := range []struct {
		f  *runnerFixture
		wf string
	}{{f1, wf1}, {f2, wf2}} {
		att := tc.f.workflowInstance(t, tc.wf).Attempts
		if len(att) != 1 || att[0].Identity.RuntimeID != "rt_1" {
			t.Fatalf("workflow %s attempts = %+v, want one attempt identified as rt_1", tc.wf, att)
		}
	}

	// Each supervisor's in-flight view comes from its own candidate index;
	// after a refresh (what the runner's anti-entropy pass performs) both
	// live attempts are visible, keyed by full identity: two distinct
	// workflow ids with their own controller ids, no cross-workflow merge.
	if err := f1.mgr.RebuildCandidateIndex(f1.sup.supervisorIdentity()); err != nil {
		t.Fatalf("RebuildCandidateIndex: %v", err)
	}
	live := f1.mgr.LiveAttempts()
	byWorkflow := map[string]string{}
	for _, la := range live {
		byWorkflow[string(la.Identity.WorkflowID)] = la.ControllerID
	}
	if byWorkflow[wf1] != "c1" || byWorkflow[wf2] != "c2" {
		t.Fatalf("live attempts after refresh = %+v, want wf1 under c1 and wf2 under c2 (independent identities)", byWorkflow)
	}

	// Candidate identities carry the full execution identity — supervisor ID
	// plus workflow, node, and activation — and controller c1's candidate
	// query and in-flight count cover only its own workflow despite the
	// shared colliding runtime id.
	cands, err := f1.mgr.CandidatesForController("c1", 0)
	if err != nil {
		t.Fatalf("CandidatesForController: %v", err)
	}
	for _, c := range cands {
		if c.Identity.SupervisorID != f1.sup.supervisorIdentity() {
			t.Fatalf("candidate identity supervisor = %q, want %q", c.Identity.SupervisorID, f1.sup.supervisorIdentity())
		}
		if c.Identity.WorkflowID != workflow.WorkflowID(wf1) {
			t.Fatalf("controller c1 candidate for foreign workflow %s", c.Identity.WorkflowID)
		}
	}
	owned := 0
	for _, la := range live {
		if la.ControllerID == "c1" {
			owned++
		}
	}
	if owned != 1 {
		t.Fatalf("controller c1 in-flight count = %d, want exactly its own 1", owned)
	}

	// Releasing one supervisor's runtime does not disturb the other's
	// progress.
	_ = f1.sup.cancelRuntime("rt_1")
	waitFor(t, "wf1 attempt terminal", func() bool {
		return len(f1.runningAttempts(t, wf1)) == 0
	})
	if got := len(f2.runningAttempts(t, wf2)); got != 1 {
		t.Fatalf("wf2 live attempts after wf1 termination = %d, want its own attempt untouched", got)
	}
}

// TestControllerViewsIsolatedAcrossSupervisorRoots proves two supervisors on
// separate workflow roots whose first runtimes share the colliding id rt_1
// keep their controller views distinct: candidate identities and the
// live-attempt view are keyed by supervisor ID plus workflow, node,
// activation, and attempt, so the controller on supervisor A never counts or
// selects supervisor B's rt_1 attempt.
func TestControllerViewsIsolatedAcrossSupervisorRoots(t *testing.T) {
	t.Parallel()
	f1 := newRunnerFixture(t, "runner-iso-a", filepath.Join(t.TempDir(), "root-a"), 2, 4, true)
	f1.controllerID = "c1"
	wf1 := f1.addWorkflow(t, "iso-a", "c1", "")
	// The workflow package resolves dispatch policies through the most
	// recently constructed manager, so supervisor B and its workflow are
	// created only after supervisor A's workflow snapshot exists.
	f2 := newRunnerFixture(t, "runner-iso-b", filepath.Join(t.TempDir(), "root-b"), 2, 4, true)
	f2.controllerID = "c2"
	wf2 := f2.addWorkflow(t, "iso-b", "c2", "")

	// Before any dispatch, each supervisor's candidate index holds only its
	// own workflow's activation, identified by its own supervisor identity,
	// and controller c2's candidates are invisible to supervisor A.
	for _, f := range []*runnerFixture{f1, f2} {
		if err := f.mgr.RebuildCandidateIndex(f.sup.supervisorIdentity()); err != nil {
			t.Fatalf("RebuildCandidateIndex: %v", err)
		}
	}
	cands, err := f1.mgr.CandidatesForController("c1", 0)
	if err != nil {
		t.Fatalf("CandidatesForController on A: %v", err)
	}
	if len(cands) != 1 || cands[0].Identity.WorkflowID != workflow.WorkflowID(wf1) || cands[0].Identity.SupervisorID != f1.sup.supervisorIdentity() {
		t.Fatalf("candidates on A = %+v, want exactly its own workflow under supervisor %q", cands, f1.sup.supervisorIdentity())
	}
	if foreign, err := f1.mgr.CandidatesForController("c2", 0); err != nil || len(foreign) != 0 {
		t.Fatalf("candidates on A for B's controller = %+v (err %v), want none", foreign, err)
	}

	f1.enableController(t, "c1", 4)
	f2.enableController(t, "c2", 4)
	waitFor(t, "both supervisors dispatched their own workflow", func() bool {
		return activeRuntimeCount(f1.sup) == 1 && activeRuntimeCount(f2.sup) == 1
	})

	// Both runtimes exist under the colliding id rt_1, one per supervisor.
	for _, f := range []*runnerFixture{f1, f2} {
		rts := f.sup.listRuntimes()
		if len(rts) != 1 || rts[0]["runtime_id"] != "rt_1" {
			t.Fatalf("runtime list = %+v, want exactly one runtime with the colliding id rt_1", rts)
		}
	}

	// The runner's anti-entropy refresh rebuilds the index; the live-attempt
	// view must still carry exactly one attempt per supervisor, keyed by the
	// full identity tuple rather than the runtime id.
	for _, f := range []*runnerFixture{f1, f2} {
		if err := f.mgr.RebuildCandidateIndex(f.sup.supervisorIdentity()); err != nil {
			t.Fatalf("RebuildCandidateIndex: %v", err)
		}
	}
	for _, tc := range []struct {
		f          *runnerFixture
		wf         string
		controller string
	}{{f1, wf1, "c1"}, {f2, wf2, "c2"}} {
		live := tc.f.mgr.LiveAttempts()
		if len(live) != 1 {
			t.Fatalf("live attempts on %s = %+v, want exactly its own one", tc.f.sup.supervisorIdentity(), live)
		}
		att := tc.f.runningAttempts(t, tc.wf)
		if len(att) != 1 {
			t.Fatalf("workflow %s live attempts = %d, want exactly 1", tc.wf, len(att))
		}
		la := live[0]
		if la.Identity.SupervisorID != tc.f.sup.supervisorIdentity() ||
			la.Identity.WorkflowID != workflow.WorkflowID(tc.wf) ||
			la.Identity.NodeID != att[0].Identity.NodeID ||
			la.Identity.ActivationID != att[0].Identity.ActivationID ||
			la.AttemptID != att[0].ID ||
			la.ControllerID != tc.controller {
			t.Fatalf("live attempt identity = %+v attempt %s, want supervisor %q workflow %s node %s activation %s attempt %s controller %s",
				la.Identity, la.AttemptID, tc.f.sup.supervisorIdentity(), tc.wf,
				att[0].Identity.NodeID, att[0].Identity.ActivationID, att[0].ID, tc.controller)
		}
	}

	// The controller status on A reports exactly its own in-flight attempt
	// even though supervisor B's live attempt carries the same runtime id.
	waitFor(t, "controller c1 inflight = its own single attempt", func() bool {
		status, err := f1.sup.WorkflowControllerStatus("c1")
		if err != nil {
			return false
		}
		sm, ok := status.(map[string]any)
		if !ok {
			return false
		}
		n, _ := sm["inflight"].(int)
		return n == 1
	})

	// Both controllers keep their single attempt across several reconcile
	// passes: no cross-counted dispatch and no duplicate replacement.
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		for _, tc := range []struct {
			f  *runnerFixture
			wf string
		}{{f1, wf1}, {f2, wf2}} {
			if got := len(tc.f.runningAttempts(t, tc.wf)); got != 1 {
				t.Fatalf("workflow %s live attempts = %d during reconcile passes, want exactly 1", tc.wf, got)
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestControllerInflightViewDistinguishesSupervisorsOnSharedRoot proves two
// supervisors on the SAME workflow root whose first runtimes both expose the
// colliding id rt_1 keep their in-flight views distinct: after a refresh that
// makes one supervisor's manager see both snapshots, LiveAttempts returns two
// entries keyed by the full identity (supervisor, workflow, node, activation,
// attempt) rather than collapsing the two rt_1 attempts into one, and a
// controller that owns only one of the attempts counts exactly one in flight.
func TestControllerInflightViewDistinguishesSupervisorsOnSharedRoot(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), "wfroot")
	f1 := newRunnerFixture(t, "runner-shared-a", root, 2, 4, true)
	f1.controllerID = "c1"
	f2 := newRunnerFixture(t, "runner-shared-b", root, 2, 4, true)
	f2.controllerID = "c2"
	wf1 := f1.addWorkflow(t, "shared-a", "c1", "")
	wf2 := f2.addWorkflow(t, "shared-b", "c2", "")
	f1.enableController(t, "c1", 1)
	f2.enableController(t, "c2", 1)

	waitFor(t, "both supervisors dispatched their own workflow", func() bool {
		return activeRuntimeCount(f1.sup) == 1 && activeRuntimeCount(f2.sup) == 1
	})

	// Both runtimes exist under the colliding id rt_1, one per supervisor.
	for _, f := range []*runnerFixture{f1, f2} {
		rts := f.sup.listRuntimes()
		if len(rts) != 1 || rts[0]["runtime_id"] != "rt_1" {
			t.Fatalf("runtime list = %+v, want exactly one runtime with the colliding id rt_1", rts)
		}
	}

	// Refresh f1's candidate index so its manager sees BOTH snapshots from the
	// shared root. The in-flight view must return two entries — one per
	// supervisor — keyed by the full identity rather than the runtime id.
	if err := f1.mgr.RebuildCandidateIndex(f1.sup.supervisorIdentity()); err != nil {
		t.Fatalf("RebuildCandidateIndex: %v", err)
	}
	live := f1.mgr.LiveAttempts()
	if len(live) != 2 {
		t.Fatalf("live attempts after refresh = %+v, want two entries (one per supervisor), not one", live)
	}

	// The two entries are distinct by workflow, activation, and attempt — the
	// full identity tuple the view keys on — even though both carry the
	// colliding runtime id rt_1.
	var id1, id2 workflow.ExecutionIdentity
	var att1, att2 workflow.AttemptID
	for _, la := range live {
		switch string(la.Identity.WorkflowID) {
		case wf1:
			id1, att1 = la.Identity, la.AttemptID
		case wf2:
			id2, att2 = la.Identity, la.AttemptID
		default:
			t.Fatalf("live attempts after refresh include foreign workflow %s: %+v", la.Identity.WorkflowID, live)
		}
	}
	if id1.WorkflowID == id2.WorkflowID || id1.ActivationID == id2.ActivationID {
		t.Fatalf("live attempts share workflow/activation identity: %+v vs %+v", id1, id2)
	}
	if att1 == att2 {
		t.Fatalf("live attempts share attempt id %s, want distinct", att1)
	}

	// A controller that owns only one of the attempts counts exactly one in
	// flight, not the other supervisor's colliding rt_1 attempt.
	owned := 0
	for _, la := range live {
		if la.ControllerID == "c1" {
			owned++
		}
	}
	if owned != 1 {
		t.Fatalf("controller c1 in-flight count = %d, want exactly its own 1", owned)
	}
}

// TestControllerRunnerCapacityBlockedEventDedup proves capacity_blocked
// controller events are appended once per reason change: many blocked passes
// under one reason append a single event, a reason change local→tree appends
// the second, a revert tree→local (the tree freed while the local slot is
// still occupied) appends the third, and a successful dispatch clears the
// block with one capacity_cleared event.
func TestControllerRunnerCapacityBlockedEventDedup(t *testing.T) {
	t.Parallel()
	f := newRunnerFixture(t, "runner-cap-event", "", 1, 2, true)
	wf := f.addWorkflow(t, "cap-event-1", "c1", "")
	// Occupy the only local slot; the tree budget keeps one free slot so the
	// first block reason is local.
	res, err := f.sup.spawn(SpawnParams{Prompt: "occupy", Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("occupy spawn: %v", err)
	}
	f.enableController(t, "c1", 5)

	waitBlocked := func(reason string) {
		t.Helper()
		waitFor(t, "capacity blocked as "+reason, func() bool {
			rec, ok, err := f.cstore.Get("c1")
			return err == nil && ok && rec.CapacityBlocked == reason
		})
	}
	capacityEvents := func(t *testing.T) (blocked []string, cleared int) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(f.cstore.Root(), "controllers", "c1", "events.ndjson"))
		if err != nil {
			t.Fatalf("read controller events: %v", err)
		}
		for _, line := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
			var e workflowcontroller.ControllerEvent
			if err := json.Unmarshal([]byte(line), &e); err != nil {
				t.Fatalf("unmarshal event: %v", err)
			}
			switch e.Kind {
			case workflowcontroller.EventCapacityBlocked:
				blocked = append(blocked, e.BlockedReason)
			case workflowcontroller.EventCapacityCleared:
				cleared++
			}
		}
		return blocked, cleared
	}

	waitBlocked("local")
	// Extra passes under the unchanged block append nothing: the runner's
	// blocked pass never re-records an unchanged reason, so the log still
	// holds exactly one local capacity_blocked event.
	for i := 0; i < 3; i++ {
		f.sup.signalCapacityChange()
	}
	blocked, _ := capacityEvents(t)
	if len(blocked) != 1 || blocked[0] != "local" {
		t.Fatalf("capacity_blocked events = %v, want exactly [local]", blocked)
	}
	if got := len(f.runningAttempts(t, wf)); got != 0 {
		t.Fatalf("workflow dispatched despite exhausted admission")
	}

	// Exhaust the tree budget too: the composed capacity changed, so the
	// capacity-change signal fires (the budget notifier only announces
	// releases) and the next pass re-attempts dispatch, changing the reason
	// to tree and appending the second event.
	releaseTree := f.exhaustTreeBudget(t)
	waitBlocked("tree")
	blocked, _ = capacityEvents(t)
	if len(blocked) != 2 || blocked[0] != "local" || blocked[1] != "tree" {
		t.Fatalf("capacity_blocked events = %v, want [local tree]", blocked)
	}

	// Free the tree budget before the local slot: the next pass runs while the
	// occupied runtime is still alive, so the block reason reverts to local and
	// appends the third event. Waiting for the revert pins the pass that a CI
	// run once raced into the final assertion (#722's family).
	releaseTree()
	waitBlocked("local")

	// Free the local slot too: the next dispatch succeeds, clears the block,
	// and appends exactly one capacity_cleared event.
	_ = f.sup.cancelRuntime(res.RuntimeID)
	f.waitRunning(t, wf)
	waitFor(t, "capacity cleared", func() bool {
		rec, ok, err := f.cstore.Get("c1")
		return err == nil && ok && rec.CapacityBlocked == ""
	})
	blocked, cleared := capacityEvents(t)
	if len(blocked) != 3 || blocked[0] != "local" || blocked[1] != "tree" || blocked[2] != "local" {
		t.Fatalf("capacity_blocked events = %v, want [local tree local]", blocked)
	}
	if cleared != 1 {
		t.Fatalf("capacity_cleared events = %d, want exactly 1", cleared)
	}
}

// TestControllerRunnerRenewsLeaseWhileStartBlocked proves the leader loop
// keeps renewing its lease while a dispatch worker is held inside provider
// start: across a window spanning many renew intervals, RenewedAt keeps
// advancing and ExpiresAt always sits beyond the wall clock, so the lease
// never lapses even though the outstanding worker never reports back.
func TestControllerRunnerRenewsLeaseWhileStartBlocked(t *testing.T) {
	t.Parallel()
	f := newRunnerFixture(t, "runner-renew-blocked", "", 4, 4, false)
	f.sup.controllerRenewInterval = 15 * time.Millisecond
	wf := f.addWorkflow(t, "renew-1", "c1", "")
	f.enableController(t, "c1", 2)

	// The dispatch worker blocks inside the executor's start.
	waitFor(t, "dispatch blocked in provider start", func() bool { return len(f.exec.started) >= 1 })

	// The renewal is the durable fact: sample the lease and wait until
	// RenewedAt has advanced by five renew intervals. A fixed sampling window
	// instead raced the renew goroutine against the wall clock, so a loaded
	// runner could end the window before five renewals landed and fail a
	// healthy lease.
	lease := func() (renewed, expires time.Time) {
		t.Helper()
		st, err := f.sup.WorkflowControllerStatus("c1")
		if err != nil {
			t.Fatalf("controller status: %v", err)
		}
		leader, ok := st.(map[string]any)["leader"].(map[string]any)
		if !ok || leader == nil {
			t.Fatal("leader lease missing while the controller leads")
		}
		return leader["renewed_at"].(time.Time), leader["expires_at"].(time.Time)
	}
	firstRenewed, _ := lease()
	var lastRenewed time.Time
	const renewInterval = 15 * time.Millisecond
	waitForDeadline(t, 12*time.Second, "five lease renewals while the start was blocked", func() bool {
		renewed, expires := lease()
		if !lastRenewed.IsZero() && renewed.Before(lastRenewed) {
			t.Fatalf("RenewedAt went backwards: %s after %s", renewed, lastRenewed)
		}
		if !time.Now().Before(expires) {
			t.Fatalf("lease expired while the start was blocked: expires %s", expires)
		}
		lastRenewed = renewed
		return renewed.Sub(firstRenewed) >= 5*renewInterval
	})

	// Unblock the start: the attempt completes and the workflow reaches its
	// terminal outcome under the still-live lease.
	f.exec.finish()
	f.waitRunning(t, wf)
	waitFor(t, "workflow terminal after unblock", func() bool {
		return f.workflowInstance(t, wf).Status == workflow.WorkflowCompleted
	})
}

// TestControllerRunnerDisableReleasesLeaseAndStopsDispatch proves disabling
// a leading controller durably releases its lease and stops dispatching:
// immediately after WorkflowControllerDisable — before any fixture cleanup —
// the persisted record has no leader and desired state disabled, and newly
// ready candidates are never dispatched.
func TestControllerRunnerDisableReleasesLeaseAndStopsDispatch(t *testing.T) {
	t.Parallel()
	f := newRunnerFixture(t, "runner-disable", "", 4, 4, false)
	f.sup.controllerRenewInterval = 15 * time.Millisecond
	wf := f.addWorkflow(t, "disable-1", "c1", "")
	f.enableController(t, "c1", 2)

	// The dispatch worker blocks inside the executor's start while the
	// controller leads and holds the lease.
	waitFor(t, "dispatch blocked in provider start", func() bool { return len(f.exec.started) >= 1 })
	if rec, ok, err := f.cstore.Get("c1"); err != nil || !ok || rec.Leader == nil {
		t.Fatalf("leader lease before disable: rec=%+v ok=%v err=%v", rec, ok, err)
	}

	// Disable persists the disabled state (durably releasing the lease)
	// before stopping this process's leader loop, and the loop's stop waits
	// for the held dispatch to finish — so run it concurrently and assert the
	// persisted record while the stop is still draining.
	disabled := make(chan error, 1)
	go func() {
		_, err := f.sup.WorkflowControllerDisable("c1", mustJSON(t, map[string]string{"reason": "test disable"}))
		disabled <- err
	}()
	waitFor(t, "lease released and desired disabled", func() bool {
		rec, ok, err := f.cstore.Get("c1")
		return err == nil && ok && rec.Leader == nil && rec.DesiredState == workflowcontroller.DesiredDisabled
	})
	rec, ok, err := f.cstore.Get("c1")
	if err != nil || !ok {
		t.Fatalf("get after disable: ok=%v err=%v", ok, err)
	}
	if rec.Leader != nil {
		t.Fatalf("disable left a live lease: %+v", rec.Leader)
	}
	if rec.DesiredState != workflowcontroller.DesiredDisabled {
		t.Fatalf("desired state after disable = %q, want disabled", rec.DesiredState)
	}

	// A new workflow becomes ready; with the leader loop stopped it is never
	// dispatched, across several would-be reconcile passes.
	wf2 := f.addWorkflow(t, "disable-2", "c1", "")
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if n := len(f.exec.started); n > 1 {
			t.Fatalf("%d executor starts after disable, want only the pre-disable one", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := len(f.workflowInstance(t, wf2).Attempts); got != 0 {
		t.Fatalf("workflow dispatched %d attempts after disable, want 0", got)
	}

	// Release the held start: the disable's loop stop drains it and returns.
	f.exec.finish()
	if err := <-disabled; err != nil {
		t.Fatalf("disable: %v", err)
	}
	waitFor(t, "first workflow terminal after disable", func() bool {
		return f.workflowInstance(t, wf).Status == workflow.WorkflowCompleted
	})
}
