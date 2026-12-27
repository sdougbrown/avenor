package stable

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/runtime"
)

// TestParkedChildSecondTurnNoticeOmitsTheFirstResult drives two real turns on
// one runtime: the first reports output, the second reports none. The second
// notice must not repeat the first turn's text, which the runtime keeps for the
// result method.
func TestParkedChildSecondTurnNoticeOmitsTheFirstResult(t *testing.T) {
	provider := &stableScriptedProvider{
		attempt: -1,
		scripts: []stableScriptedAttempt{
			{sessionID: "ses_first", events: []stableScriptedEvent{{event: events.Event{
				Event: "session.end", SessionID: "ses_first",
				Fields: map[string]any{"stop_reason": "end_turn", "final_output": "first turn result"},
			}}}},
			{sessionID: "ses_second", events: []stableScriptedEvent{{event: events.Event{
				Event: "session.end", SessionID: "ses_second",
				Fields: map[string]any{"stop_reason": "end_turn"},
			}}}},
		},
	}
	sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "stale-output"), MaxRuntimes: 1})
	t.Cleanup(func() { _ = sup.Shutdown("kill") })
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		return provider, nil
	}
	parentToken := registerPeerOnBroker(t, sup.brokerURL(), "agy-stale-parent", "agy-stale")

	raw, err := json.Marshal(map[string]any{
		"dir":           t.TempDir(),
		"label":         "worker-stale",
		"prompt":        "first",
		"parent_run_id": "agy-stale-parent",
		"parent_peer":   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	resAny, err := sup.SpawnMCP(raw)
	if err != nil {
		t.Fatalf("SpawnMCP: %v", err)
	}
	res := resAny.(SpawnResult)

	first := pollPeerMessages(t, sup.brokerURL(), "agy-stale-parent", parentToken, 1, itestWaitCap)
	if len(first) != 1 {
		t.Fatalf("got %d first-turn pushes, want 1: %v", len(first), first)
	}
	if want := `[avenor lifecycle: done] run "worker-stale" (rt_1) (stop_reason=end_turn)` + "\nOutput: first turn result"; first[0] != want {
		t.Fatalf("first notice:\n got: %q\nwant: %q", first[0], want)
	}

	sup.controlMu.Lock()
	child := sup.runtimes[res.RuntimeID]
	sup.controlMu.Unlock()
	waitForStableChild(t, child, func(active, completed bool, phase, _ string) bool {
		return !active && !completed && phase == "done"
	})
	if err := sup.RuntimePrompt(res.RuntimeID, "second", ""); err != nil {
		t.Fatalf("RuntimePrompt: %v", err)
	}

	second := pollPeerMessages(t, sup.brokerURL(), "agy-stale-parent", parentToken, 1, itestWaitCap)
	if len(second) != 1 {
		t.Fatalf("got %d second-turn pushes, want 1: %v", len(second), second)
	}
	if strings.Contains(second[0], "first turn result") {
		t.Errorf("second notice repeated the first turn's result: %q", second[0])
	}
	if strings.Contains(second[0], "Output") {
		t.Errorf("second notice rendered an output block for a turn that reported none: %q", second[0])
	}
	if want := `[avenor lifecycle: done] run "worker-stale" (rt_1) (stop_reason=end_turn)` + "\n" + `Call result with run_id "rt_1" for the full output.`; second[0] != want {
		t.Errorf("second notice:\n got: %q\nwant: %q", second[0], want)
	}
	// The result method still returns what the runtime holds.
	waitFor(t, "the first turn's result stays available to result", func() bool {
		child.mu.Lock()
		defer child.mu.Unlock()
		return child.fullFinalOutput == "first turn result"
	})
}
