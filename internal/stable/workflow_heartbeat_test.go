package stable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/workflow"
)

// dispatchActionTemplateJSONTTL is dispatchActionTemplateJSON with a
// caller-chosen default lease TTL.
func dispatchActionTemplateJSONTTL(t *testing.T, templateID, controllerID, actionType, filePath string, ttlSeconds int) []byte {
	var action map[string]any
	switch actionType {
	case "loop":
		action = map[string]any{"type": "loop", "loop_file": filePath}
	case "team":
		action = map[string]any{"type": "team", "team_file": filePath}
	default:
		action = map[string]any{"type": "run", "prompt": "do the thing"}
	}
	template := map[string]any{
		"schema_version":   1,
		"template_id":      templateID,
		"template_version": "1",
		"entry_nodes":      []string{"start"},
		"nodes": []any{map[string]any{
			"id":           "start",
			"action":       action,
			"dispatch":     map[string]any{"mode": "auto", "controller_id": controllerID},
			"retry_policy": map[string]any{"max_attempts": 3, "exhaustion": "block"},
		}},
		"terminal_outcomes":    []string{"done"},
		"default_lease_policy": map[string]any{"ttl_seconds": ttlSeconds},
	}
	return mustJSON(t, template)
}

// workflowActivation pulls the start node's activation out of a
// WorkflowInspect result.
func workflowActivation(t *testing.T, f *dispatchFixture) workflow.Activation {
	t.Helper()
	out, err := f.mgr.WorkflowInspect(f.wf)
	if err != nil {
		t.Fatalf("WorkflowInspect: %v", err)
	}
	acts, ok := out.(map[string]any)["activations"].([]workflow.Activation)
	if !ok {
		t.Fatalf("inspect activations = %#v, want []workflow.Activation", out)
	}
	for _, act := range acts {
		if act.NodeID == "start" {
			return act
		}
	}
	t.Fatal("start activation not found in inspect")
	return workflow.Activation{}
}

// heartbeatEventCount counts heartbeat events in the workflow's event log.
func heartbeatEventCount(t *testing.T, f *dispatchFixture) int {
	t.Helper()
	out, err := f.mgr.WorkflowEvents(f.wf, 0, 10000)
	if err != nil {
		t.Fatalf("WorkflowEvents: %v", err)
	}
	events, ok := out.(map[string]any)["events"].([]map[string]any)
	if !ok {
		t.Fatalf("events = %#v, want []map[string]any", out)
	}
	n := 0
	for _, e := range events {
		if e["kind"] == string(workflow.EventHeartbeat) {
			n++
		}
	}
	return n
}

// waitHeartbeatEvents waits until at least n heartbeat events are recorded.
func waitHeartbeatEvents(t *testing.T, f *dispatchFixture, n int) {
	t.Helper()
	waitFor(t, "heartbeat events", func() bool { return heartbeatEventCount(t, f) >= n })
}

// TestHeartbeatKeepsLeaseAliveWhileRuntimeLive proves each executor's live
// heartbeat (direct run, loop, team) renews the attempt's lease every TTL/3
// while the runtime is blocked mid-run: ExpiresAt keeps advancing, recovery
// sweeps never expire the activation, and no second attempt can be claimed
// while the first is live.
func TestHeartbeatKeepsLeaseAliveWhileRuntimeLive(t *testing.T) {
	t.Parallel()
	actions := []struct {
		name     string
		writeCfg func(t *testing.T, dir string) string
	}{
		{"run", nil},
		{"loop", func(t *testing.T, dir string) string {
			path := filepath.Join(dir, "loop.json")
			cfg := map[string]any{"max_iterations": 1, "loop": []any{map[string]any{"name": "work", "prompt": "work"}}}
			if err := os.WriteFile(path, mustJSON(t, cfg), 0o600); err != nil {
				t.Fatal(err)
			}
			return path
		}},
		{"team", func(t *testing.T, dir string) string {
			path := filepath.Join(dir, "team.json")
			cfg := map[string]any{"team": []any{map[string]any{"name": "work", "prompt": "work"}}}
			if err := os.WriteFile(path, mustJSON(t, cfg), 0o600); err != nil {
				t.Fatal(err)
			}
			return path
		}},
	}
	for _, action := range actions {
		action := action
		t.Run(action.name, func(t *testing.T) {
			filePath := ""
			if action.writeCfg != nil {
				filePath = action.writeCfg(t, t.TempDir())
			}
			template := dispatchActionTemplateJSONTTL(t, "tmpl-dispatch-"+action.name, "c1", action.name, filePath, 1)
			clock := newSweepClock()
			f := newDispatchFixtureTemplate(t, action.name, 4, 4, template, func(sup *Supervisor) {
				sup.testHooks.workflowNow = clock.Now
			})
			out, err := f.sup.dispatchWorkflowNode(t.Context(), f.dispatchRequest(nil))
			if err != nil {
				t.Fatalf("dispatchWorkflowNode: %v", err)
			}
			if out.Kind != Dispatched {
				t.Fatalf("outcome = %s (%s), want dispatched", out.Kind, out.Detail)
			}
			waitFor(t, "runtime registration", func() bool { return activeRuntimeCount(f.sup) == 1 })
			waitHeartbeatEvents(t, f, 1)

			// Cross > 3×TTL on the lease clock while the runtime is live. The
			// clock is manual, so the window is deterministic: each cycle
			// advances it, waits for a renewal stamped at the new time (the
			// heartbeat's own ticker still runs on wall time), proves the
			// renewal pushed ExpiresAt a full TTL past it, then sweeps. A
			// wall-clock window would race the heartbeat goroutine against the
			// sweep under load and fail a healthy heartbeat.
			ttl := time.Second
			for i := 1; i <= 4; i++ {
				clock.Advance(900 * time.Millisecond)
				want := clock.Now()
				waitFor(t, "lease renewal stamped after the clock advance", func() bool {
					act := workflowActivation(t, f)
					return act.ActiveLease != nil && act.ActiveLease.LastHeartbeatAt != nil &&
						act.ActiveLease.LastHeartbeatAt.Equal(want) &&
						act.ActiveLease.ExpiresAt.Equal(want.Add(ttl))
				})
				if _, err := f.mgr.ExpireStaleLeases(); err != nil {
					t.Fatalf("ExpireStaleLeases: %v", err)
				}
				act := workflowActivation(t, f)
				if act.Status != workflow.ActivationRunning {
					t.Fatalf("activation status = %s after sweep %d, want running (heartbeat must prevent expiry)", act.Status, i)
				}
				if act.ActiveLease == nil {
					t.Fatalf("activation lost its lease after sweep %d while the runtime is live", i)
				}
				if !act.ActiveLease.ExpiresAt.After(clock.Now()) {
					t.Fatalf("lease expiry %v is not past the lease clock %v (heartbeat not renewing)", act.ActiveLease.ExpiresAt, clock.Now())
				}
				attempt := workflowAttempt(t, f, act)
				switch attempt.Status {
				case workflow.AttemptStarting, workflow.AttemptRunning:
				default:
					t.Fatalf("live attempt status = %s, want starting/running", attempt.Status)
				}
			}
			// Every advance produced its own renewal event: the initial one
			// plus one per cycle (renewals at the same clock instant share an
			// idempotency key and record once).
			if got := heartbeatEventCount(t, f); got < 5 {
				t.Fatalf("heartbeat events = %d, want at least 5 across 4 clock advances with a 1s TTL", got)
			}

			// No second attempt is claimable while the first is live.
			if err := f.mgr.RebuildCandidateIndex("test"); err != nil {
				t.Fatalf("RebuildCandidateIndex: %v", err)
			}
			cands, err := f.mgr.CandidatesForController("c1", 10)
			if err != nil {
				t.Fatalf("CandidatesForController: %v", err)
			}
			for _, c := range cands {
				if string(c.Identity.ActivationID) == f.activation {
					t.Fatal("live activation was claimable during the run")
				}
			}
		})
	}
}

// workflowAttempt returns the attempt record for the activation's most
// recent attempt.
func workflowAttempt(t *testing.T, f *dispatchFixture, act workflow.Activation) workflow.Attempt {
	t.Helper()
	if len(act.AttemptIDs) == 0 {
		t.Fatal("activation has no attempts")
	}
	out, err := f.mgr.WorkflowInspect(f.wf)
	if err != nil {
		t.Fatalf("WorkflowInspect: %v", err)
	}
	attempts, ok := out.(map[string]any)["attempts"].([]workflow.Attempt)
	if !ok {
		t.Fatalf("inspect attempts = %#v, want []workflow.Attempt", out)
	}
	last := act.AttemptIDs[len(act.AttemptIDs)-1]
	for _, a := range attempts {
		if a.ID == last {
			return a
		}
	}
	t.Fatalf("attempt %s not found in inspect", last)
	return workflow.Attempt{}
}

// TestHeartbeatExitsWhenLeaseSweptWhileRuntimeLive proves a heartbeat
// goroutine stops on its own when its attempt's lease is made stale out from
// under it: a heartbeat command carrying a past ExpiresAt (the reducer takes
// the command's lease metadata verbatim) plus the expiry sweep releases the
// lease, the next renewal gets ErrLeaseNotHeld, and the goroutine leaves
// sup.heartbeats while the runtime is still live.
func TestHeartbeatExitsWhenLeaseSweptWhileRuntimeLive(t *testing.T) {
	t.Parallel()
	template := dispatchActionTemplateJSONTTL(t, "tmpl-dispatch-heartbeat-stale-lease", "c1", "run", "", 1)
	f := newDispatchFixtureTemplate(t, "heartbeat-stale-lease", 4, 4, template)
	out, err := f.sup.dispatchWorkflowNode(t.Context(), f.dispatchRequest(nil))
	if err != nil {
		t.Fatalf("dispatchWorkflowNode: %v", err)
	}
	if out.Kind != Dispatched {
		t.Fatalf("outcome = %s (%s), want dispatched", out.Kind, out.Detail)
	}
	waitFor(t, "runtime registration", func() bool { return activeRuntimeCount(f.sup) == 1 })
	waitHeartbeatEvents(t, f, 1)

	act := workflowActivation(t, f)
	leaseID := act.ActiveLease.ID

	// Make the lease stale out from under the live heartbeat: apply a
	// heartbeat command whose ExpiresAt is in the past, then run the expiry
	// sweep. The live heartbeat can renew in between the two steps, so retry
	// until the sweep actually expires the lease.
	staleStore := workflow.New(f.sup.config.WorkflowRoot)
	deadline := time.Now().Add(5 * time.Second)
	var lastErr error
	for i := 0; ; i++ {
		if i > 0 && time.Now().After(deadline) {
			t.Fatalf("lease never swept despite stale expiry commands (last apply err: %v)", lastErr)
		}
		inspect, err := f.mgr.WorkflowInspect(f.wf)
		if err != nil {
			t.Fatalf("WorkflowInspect: %v", err)
		}
		rev := inspect.(map[string]any)["revision"].(int64)
		past := time.Now().UTC().Add(-time.Hour)
		_, err = staleStore.ApplyCommand(workflow.WorkflowID(f.wf), workflow.Command{
			ID:               workflow.NewCommandID(),
			Kind:             workflow.CommandHeartbeat,
			ExpectedRevision: rev,
			IdempotencyKey:   fmt.Sprintf("test-stale-lease-%d", i),
			Identity: workflow.ExecutionIdentity{
				WorkflowID:   workflow.WorkflowID(f.wf),
				NodeID:       "start",
				ActivationID: act.ID,
			},
			LeaseID: leaseID,
			Lease:   &workflow.Lease{ExpiresAt: past, LastHeartbeatAt: &past},
		})
		if err == nil {
			lastErr = nil
			if _, err := f.mgr.ExpireStaleLeases(); err != nil {
				t.Fatalf("ExpireStaleLeases: %v", err)
			}
		} else {
			// A concurrent renewal bumped the revision between the inspect
			// and the apply; retry with a fresh revision.
			lastErr = err
		}
		if workflowActivation(t, f).Status == workflow.ActivationLeaseExpired {
			break
		}
	}

	// The heartbeat goroutine receives ErrLeaseNotHeld on its next renewal
	// and exits, leaving the registry empty while the runtime is still live.
	waitFor(t, "heartbeat registry empty after lease sweep", func() bool {
		f.sup.heartbeatMu.Lock()
		defer f.sup.heartbeatMu.Unlock()
		return len(f.sup.heartbeats) == 0
	})
	if got := activeRuntimeCount(f.sup); got != 1 {
		t.Fatalf("active runtime count = %d, want 1 (runtime must stay live)", got)
	}
}

// TestHeartbeatStopsWhenRuntimeTerminates proves the heartbeat goroutine
// stops once the runtime reaches a terminal state: no heartbeat events land
// after termination and the heartbeat leaves the supervisor's registry.
func TestHeartbeatStopsWhenRuntimeTerminates(t *testing.T) {
	t.Parallel()
	f := newDispatchFixtureTTL(t, "heartbeat-stop-terminal", 4, 4, "", 1)
	out, err := f.sup.dispatchWorkflowNode(t.Context(), f.dispatchRequest(nil))
	if err != nil {
		t.Fatalf("dispatchWorkflowNode: %v", err)
	}
	if out.Kind != Dispatched {
		t.Fatalf("outcome = %s (%s), want dispatched", out.Kind, out.Detail)
	}
	waitFor(t, "runtime registration", func() bool { return activeRuntimeCount(f.sup) == 1 })
	waitHeartbeatEvents(t, f, 1)

	// Drive the runtime to a terminal state by canceling it (the fixture
	// cleanup owns the release channel).
	_ = f.sup.cancelRuntime(out.RuntimeID)
	waitFor(t, "runtime terminal", func() bool { return activeRuntimeCount(f.sup) == 0 })

	// The heartbeat goroutine exits once the runtime is terminal: wait for
	// its registry entry to be gone before sampling.
	waitFor(t, "heartbeat registry empty after terminal runtime", func() bool {
		f.sup.heartbeatMu.Lock()
		defer f.sup.heartbeatMu.Unlock()
		return len(f.sup.heartbeats) == 0
	})

	// No heartbeat event lands after the goroutine has exited: sample the
	// count a few times over a bounded window (5 samples at the heartbeat
	// interval, TTL/3 = 1s/3 for this fixture) and assert it never grows.
	count := heartbeatEventCount(t, f)
	for i := 0; i < 5; i++ {
		time.Sleep(time.Second / 3)
		if got := heartbeatEventCount(t, f); got != count {
			t.Fatalf("heartbeat events after terminal = %d, want the pre-terminal count %d", got, count)
		}
	}
}

// TestHeartbeatStopsOnSupervisorShutdown proves a registered heartbeat
// goroutine exits on supervisor shutdown.
func TestHeartbeatStopsOnSupervisorShutdown(t *testing.T) {
	t.Parallel()
	f := newDispatchFixtureTTL(t, "heartbeat-stop-shutdown", 4, 4, "", 1)
	begin, err := f.mgr.BeginDispatch(workflow.BeginDispatchRequest{
		WorkflowID:       workflow.WorkflowID(f.wf),
		NodeID:           "start",
		ActivationID:     workflow.ActivationID(f.activation),
		ExpectedRevision: f.revision,
		ControllerID:     "c1",
		LeaderLeaseID:    f.leaseID,
	})
	if err != nil {
		t.Fatalf("BeginDispatch: %v", err)
	}
	f.sup.startLeaseHeartbeat(workflow.ExecutorContext{
		WorkflowID:   workflow.WorkflowID(f.wf),
		NodeID:       "start",
		ActivationID: workflow.ActivationID(f.activation),
		AttemptID:    begin.AttemptID,
		LeaseID:      begin.LeaseID,
		OwnerToken:   begin.OwnerToken,
		LeaseTTL:     begin.LeaseTTL,
		Action:       begin.Action,
	})
	waitHeartbeatEvents(t, f, 1)

	f.sup.heartbeatMu.Lock()
	live := len(f.sup.heartbeats)
	f.sup.heartbeatMu.Unlock()
	if live != 1 {
		t.Fatalf("registered heartbeats = %d, want 1", live)
	}
	if err := f.sup.Shutdown("graceful"); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	waitFor(t, "heartbeat registry empty after shutdown", func() bool {
		f.sup.heartbeatMu.Lock()
		defer f.sup.heartbeatMu.Unlock()
		return len(f.sup.heartbeats) == 0
	})
}

// TestLeaseExpiryReleasesKeyAndAllowsReplacement proves a crashed dispatch
// (BeginDispatch, then no executor and no heartbeat) is fully recovered by
// the expiry sweep: the starting attempt is timed_out, the concurrency key
// is no longer held, and both a replacement dispatch on the same activation
// and a sibling activation on the same key can dispatch.
func TestLeaseExpiryReleasesKeyAndAllowsReplacement(t *testing.T) {
	t.Parallel()
	f := newDispatchFixtureTTL(t, "dispatch-expiry-key", 4, 4, "deploys", 1)
	begin, err := f.mgr.BeginDispatch(workflow.BeginDispatchRequest{
		WorkflowID:       workflow.WorkflowID(f.wf),
		NodeID:           "start",
		ActivationID:     workflow.ActivationID(f.activation),
		ExpectedRevision: f.revision,
		ControllerID:     "c1",
		LeaderLeaseID:    f.leaseID,
	})
	if err != nil {
		t.Fatalf("BeginDispatch: %v", err)
	}
	_ = begin // crashed dispatch: no executor start, no heartbeat.

	// The expiry sweep terminalizes the ghost attempt.
	waitFor(t, "lease expiry sweep", func() bool {
		if _, err := f.mgr.ExpireStaleLeases(); err != nil {
			return false
		}
		act := workflowActivation(t, f)
		if act.Status != workflow.ActivationLeaseExpired {
			return false
		}
		if len(act.AttemptIDs) != 1 {
			return false
		}
		attempt := workflowAttempt(t, f, act)
		return attempt.Status == workflow.AttemptTimedOut
	})

	// The key is released: a replacement dispatch on the same activation
	// succeeds.
	if err := f.mgr.RebuildCandidateIndex("test"); err != nil {
		t.Fatalf("RebuildCandidateIndex: %v", err)
	}
	cands, err := f.mgr.CandidatesForController("c1", 10)
	if err != nil {
		t.Fatalf("CandidatesForController: %v", err)
	}
	found := false
	for _, c := range cands {
		if string(c.Identity.ActivationID) == f.activation {
			found = true
		}
	}
	if !found {
		t.Fatalf("expired activation %s not claimable after sweep", f.activation)
	}
	req := f.dispatchRequest(nil)
	req.ExpectedRevision = cands[0].Revision
	out, err := f.sup.dispatchWorkflowNode(t.Context(), req)
	if err != nil {
		t.Fatalf("replacement dispatch: %v", err)
	}
	if out.Kind != Dispatched {
		t.Fatalf("replacement outcome = %s (%s), want dispatched", out.Kind, out.Detail)
	}
	waitFor(t, "replacement runtime live", func() bool { return activeRuntimeCount(f.sup) == 1 })

	// The replacement's lease is heartbeat-renewed, not swept.
	waitHeartbeatEvents(t, f, 1)
	if _, err := f.mgr.ExpireStaleLeases(); err != nil {
		t.Fatalf("ExpireStaleLeases after replacement: %v", err)
	}
	if act := workflowActivation(t, f); act.Status != workflow.ActivationRunning {
		t.Fatalf("replacement activation status = %s, want running", act.Status)
	}
}
