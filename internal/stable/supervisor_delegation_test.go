package stable

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

// TestSpawnDelegationRequiresMessagingAndSocket pins the two spawn-time
// preconditions: a delegating child needs the inbox its tools report against,
// and a poo delegating child needs the supervisor socket those tools address.
func TestSpawnDelegationRequiresMessagingAndSocket(t *testing.T) {
	t.Parallel()
	off := false
	t.Run("messaging off", func(t *testing.T) {
		t.Parallel()
		sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "delegation-off"), MaxRuntimes: 1})
		_, err := sup.spawn(SpawnParams{
			Prompt: "work", Dir: t.TempDir(), Backend: "poo",
			Messaging: &off, Delegation: boolPtr(true),
		})
		if err == nil || !strings.Contains(err.Error(), "delegation requires messaging") {
			t.Fatalf("error = %v, want the messaging precondition", err)
		}
	})
	t.Run("no control socket", func(t *testing.T) {
		t.Parallel()
		sup := newTestSupervisor(t, Config{MaxRuntimes: 1})
		_, err := sup.spawn(SpawnParams{
			Prompt: "work", Dir: t.TempDir(), Backend: "poo",
			Delegation: boolPtr(true),
		})
		if err == nil || !strings.Contains(err.Error(), "supervisor control socket") {
			t.Fatalf("error = %v, want the control-socket precondition", err)
		}
	})
}

// TestSpawnDelegationReachesProvider pins the launch: an accepted delegation
// spawn hands the backend the flag and the supervisor socket, and keeps
// messaging on so the spawned tools have an inbox to answer.
func TestSpawnDelegationReachesProvider(t *testing.T) {
	t.Parallel()
	socket := newStableSocketPath(t, "delegation-launch")
	policy, err := LoadMCPLaunchWrapperPolicy(writePolicyFile(t, hostAbsJSON(`{
		"allowed_argv":[["/usr/bin/nice"]],
		"launch_wrappers":[{"id":"review-ro","description":"Review read-only","argv":["/bin/wrap","--ro"]}]
	}`)))
	if err != nil {
		t.Fatal(err)
	}
	sup := newTestSupervisor(t, Config{ControlSocket: socket, MaxRuntimes: 1, MCPLaunchWrapperPolicy: policy})
	observed := make(chan runtime.StartOptions, 1)
	sup.newProviderFunc = func(opts runtime.StartOptions, _ string) (runtime.Provider, error) {
		observed <- opts
		return &plainResumeProvider{}, nil
	}
	if _, err := sup.spawn(SpawnParams{
		Prompt: "work", Dir: t.TempDir(), Backend: "poo", Delegation: boolPtr(true),
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case opts := <-observed:
		if !opts.Delegation || opts.ControlSocket != socket || !opts.MessagingOn {
			t.Fatalf("launch options = delegation %v socket %q messaging %v, want delegation on the supervisor socket with messaging",
				opts.Delegation, opts.ControlSocket, opts.MessagingOn)
		}
		want := []runtime.Placement{{ID: "review-ro", Description: "Review read-only"}}
		if !slices.Equal(opts.Placements, want) || len(opts.LaunchWrapper) != 0 {
			t.Fatalf("launch got placements %v and argv %q, want placements %v and direct launch", opts.Placements, opts.LaunchWrapper, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("provider not constructed")
	}
}

// promptStage2Provider records every prompt a started child is told, which is
// how a nested test reads the parent note. Its session ids are unique per start,
// so a parent and its nested child share one supervisor.
type promptStage2Provider struct {
	*stage2Provider
	mu       sync.Mutex
	prompts  []string
	promptCh chan string
}

func (p *promptStage2Provider) Prompt(ctx context.Context, sessionID, prompt string) error {
	p.mu.Lock()
	p.prompts = append(p.prompts, prompt)
	p.mu.Unlock()
	p.promptCh <- prompt
	return p.stage2Provider.Prompt(ctx, sessionID, prompt)
}

func (p *promptStage2Provider) launches() ([]runtime.StartOptions, []string) {
	p.mu.Lock()
	prompts := append([]string(nil), p.prompts...)
	p.mu.Unlock()
	p.stage2Provider.mu.Lock()
	starts := append([]runtime.StartOptions(nil), p.stage2Provider.starts...)
	p.stage2Provider.mu.Unlock()
	return starts, prompts
}

// nestedSupervisor is a supervisor whose provider starts a distinct session per
// child, so a parent and its nested child can both run.
type nestedSupervisor struct {
	// dir is every spawn's working directory. It is empty because a spawn walks
	// the whole tree to snapshot its files.
	dir      string
	sup      *Supervisor
	provider *promptStage2Provider
	mu       sync.Mutex
	created  int
}

func newNestedSupervisor(t *testing.T) *nestedSupervisor {
	t.Helper()
	return nestedSupervisorWithConfig(t, Config{})
}

func nestedSupervisorWithConfig(t *testing.T, cfg Config) *nestedSupervisor {
	t.Helper()
	cfg.ControlSocket, cfg.MaxRuntimes = newStableSocketPath(t, "nested-delegation"), 2
	sup := newTestSupervisor(t, cfg)
	n := &nestedSupervisor{dir: t.TempDir(), sup: sup, provider: &promptStage2Provider{
		stage2Provider: newStage2Provider(),
		promptCh:       make(chan string, 4),
	}}
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		n.mu.Lock()
		n.created++
		n.mu.Unlock()
		return n.provider, nil
	}
	t.Cleanup(func() { _ = sup.Shutdown("kill") })
	return n
}

func (n *nestedSupervisor) children() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.created
}

// spawnMCP drives the gated spawn verb with the parent run the MCP surface
// declares, or no parent for a top-level child.
func (n *nestedSupervisor) spawnMCP(parentRunID, backend string) (SpawnResult, error) {
	raw, err := json.Marshal(SpawnParams{Prompt: "work", Dir: n.dir, Backend: backend, ParentRunID: parentRunID})
	if err != nil {
		return SpawnResult{}, err
	}
	out, err := n.sup.SpawnMCP(raw)
	if err != nil {
		return SpawnResult{}, err
	}
	return out.(SpawnResult), nil
}

// TestRequireBoundParentAcceptsALiveChildRuntime pins nested delegation's parent
// form: a child runtime this supervisor registered is as valid a parent as a
// conversation binding, and its broker record is live, so a nested child's
// messages route to it.
func TestRequireBoundParentAcceptsALiveChildRuntime(t *testing.T) {
	t.Parallel()
	n := newNestedSupervisor(t)
	parent, err := n.spawnMCP("", "")
	if err != nil {
		t.Fatalf("spawn parent runtime: %v", err)
	}
	if err := n.sup.requireBoundParent(parent.RuntimeID); err != nil {
		t.Fatalf("requireBoundParent(%s) = %v, want the live child runtime accepted", parent.RuntimeID, err)
	}
	if _, ok := n.sup.broker.OwnedReachableToken(parent.RuntimeID); !ok {
		t.Fatalf("parent runtime %s has no live broker record", parent.RuntimeID)
	}
}

// TestRequireBoundParentRefusesARetiredChildRuntime pins the liveness check: a
// registered runtime whose broker record is gone cannot receive a nested child's
// messages, so the spawn is refused instead of adopting a dead route.
func TestRequireBoundParentRefusesARetiredChildRuntime(t *testing.T) {
	t.Parallel()
	n := newNestedSupervisor(t)
	parent, err := n.spawnMCP("", "")
	if err != nil {
		t.Fatalf("spawn parent runtime: %v", err)
	}
	token, ok := n.sup.broker.OwnedReachableToken(parent.RuntimeID)
	if !ok {
		t.Fatalf("parent runtime %s has no live broker record", parent.RuntimeID)
	}
	n.sup.broker.DeleteRunIfToken(parent.RuntimeID, token)
	err = n.sup.requireBoundParent(parent.RuntimeID)
	if err == nil || !strings.Contains(err.Error(), "expired or retired") {
		t.Fatalf("requireBoundParent = %v, want the retired-record refusal", err)
	}
}

// TestRunChildDoesNotReRegisterASpawnedChild pins that the direct-run goroutine
// does not mint a broker run the spawn path already registered: spawn records
// the run before it returns, so a caller can retire that record between the two,
// and a second EnsureRun would bring back a run with no consumer behind it.
func TestRunChildDoesNotReRegisterASpawnedChild(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{attempt: 0}
	sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "child-reregister"), MaxRuntimes: 1})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	child := &childRuntime{
		id:          "rt_spawned",
		provider:    provider,
		session:     runtime.Session{SessionID: "ses_spawned"},
		eventWriter: stableTestSink{},
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		cancelFn:    cancel,
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	// What spawn leaves behind: a registered run and its token on the child.
	token := sup.ensureChildBrokerRun(child)
	if token == "" {
		t.Fatal("spawn-time registration minted no token")
	}
	if !sup.broker.DeleteRunIfToken(child.id, token) {
		t.Fatal("the registered run could not be retired")
	}

	go sup.runChild(ctx, child, "work", 0, 0)
	// runDone closes after the run goroutine's teardown, so the registration the
	// goroutine makes (or skips) has already happened by the time it fires.
	select {
	case <-child.runDone:
	case <-time.After(10 * time.Second):
		t.Fatal("the child's run goroutine did not finish")
	}
	if rec := sup.broker.GetRun(child.id); rec != nil {
		t.Fatalf("runChild re-registered the retired run %s", child.id)
	}
}

func TestFailedChildPeerStatus(t *testing.T) {
	for _, replacement := range []bool{false, true} {
		name, wantPeerStatus := "original", "ended"
		if replacement {
			name, wantPeerStatus = "replacement", "running"
		}
		t.Run(name, func(t *testing.T) {
			sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "failed-peer"), MaxRuntimes: 1})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			child := &childRuntime{
				id: "rt_failed", label: "failed", provider: scriptedStage5Provider("ses_failed", runtime.QuotaExhaustedStopReason),
				eventWriter: stableTestSink{}, done: make(chan struct{}), promptCh: make(chan struct{}, 1), cancelFn: cancel,
			}
			registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
			token := sup.ensureChildBrokerRun(child)
			if token == "" {
				t.Fatal("no broker token")
			}
			if replacement {
				if !sup.broker.DeleteRunIfToken(child.id, token) {
					t.Fatal("could not remove original record")
				}
				if _, _, err := sup.broker.EnsureRun(child.id, child.label); err != nil {
					t.Fatal(err)
				}
				sup.broker.UpdateSessionInfo(child.id, &broker.SessionInfo{Status: "running"})
			}
			go sup.runChild(ctx, child, "work", 0, 0)
			waitStage5Done(t, child)
			if peer := readSessionBlurb(t, sup, child.id); peer.Status != wantPeerStatus {
				t.Errorf("peer status = %q, want %q", peer.Status, wantPeerStatus)
			}
			status, err := sup.RuntimeStatus(child.id)
			if err != nil {
				t.Fatal(err)
			}
			fields := status.(map[string]any)
			if fields["status"] != "ended" || fields["exit_code"] != 6 || fields["stop_reason"] != runtime.QuotaExhaustedStopReason {
				t.Errorf("terminal runtime status = %#v", fields)
			}
			if !replacement {
				if _, _, err := sup.SessionLast(child.id); err != nil {
					t.Errorf("ended child no longer known to last lookup: %v", err)
				}
			}
		})
	}
}

// TestRequireBoundParentRefusesAnUnknownRuntime pins the closed default: an id
// that is neither a binding nor a runtime this supervisor runs names no inbox,
// so it is refused rather than adopted.
// TestRequireBoundParentRefusesAnUnknownRuntime pins the closed default: an id
// that is neither a binding nor a runtime this supervisor runs names no inbox,
// so it is refused rather than adopted.
func TestRequireBoundParentRefusesAnUnknownRuntime(t *testing.T) {
	t.Parallel()
	n := newNestedSupervisor(t)
	err := n.sup.requireBoundParent("rt_missing")
	if err == nil || !strings.Contains(err.Error(), "not a live conversation binding or child runtime") {
		t.Fatalf("requireBoundParent = %v, want the unknown-parent refusal", err)
	}
}

// TestSpawnMCPNestedDelegationTracksParent pins the nested spawn: a child names
// its own runtime as parent_run_id, the supervisor accepts that live runtime,
// records the runtime-tree edge, and tells the grandchild to report to the child
// run rather than to the supervisor's own conversation.
func TestSpawnMCPNestedDelegationTracksParent(t *testing.T) {
	t.Parallel()
	n := newNestedSupervisor(t)
	wrapper := []string{platformAbs("/bin/wrap"), "--ro"}
	parent, err := n.sup.spawn(SpawnParams{
		Prompt: "work", Dir: t.TempDir(), Backend: "poo",
		Messaging: new(true), Delegation: new(true), LaunchWrapper: wrapper,
	})
	if err != nil {
		t.Fatalf("spawn parent runtime: %v", err)
	}
	awaitNthPrompt(t, n.provider, 1)
	child, err := n.spawnMCP(parent.RuntimeID, "poo")
	if err != nil {
		t.Fatalf("spawn nested child with parent %s: %v", parent.RuntimeID, err)
	}
	if n.children() != 2 {
		t.Fatalf("runtimes started = %d, want the parent and its nested child", n.children())
	}

	n.sup.controlMu.Lock()
	parentRuntime := n.sup.runtimes[parent.RuntimeID]
	childRuntime := n.sup.runtimes[child.RuntimeID]
	n.sup.controlMu.Unlock()
	if parentRuntime == nil || childRuntime == nil {
		t.Fatalf("runtime tree = parent %v child %v, want both registered", parentRuntime != nil, childRuntime != nil)
	}
	parentRuntime.mu.Lock()
	children := append([]string(nil), parentRuntime.children...)
	parentRuntime.mu.Unlock()
	if len(children) != 1 || children[0] != child.RuntimeID {
		t.Fatalf("parent children = %v, want the nested child %s", children, child.RuntimeID)
	}
	childRuntime.mu.Lock()
	parentID := childRuntime.parentID
	childRuntime.mu.Unlock()
	if parentID != parent.RuntimeID {
		t.Fatalf("nested child parent_id = %q, want %q", parentID, parent.RuntimeID)
	}

	note := awaitNthPrompt(t, n.provider, 1)
	if !strings.Contains(note, `"`+parent.RuntimeID+`"`) {
		t.Fatalf("grandchild note = %q, want it to name the child run %q", note, parent.RuntimeID)
	}

	starts, _ := n.provider.launches()
	if len(starts) != 2 {
		t.Fatalf("provider starts = %d, want 2", len(starts))
	}
	if !starts[0].Delegation || !slices.Equal(starts[0].LaunchWrapper, wrapper) {
		t.Fatalf("parent launch = delegation %t, wrapper %v; want a wrapped, delegating parent", starts[0].Delegation, starts[0].LaunchWrapper)
	}
	if starts[1].Delegation || len(starts[1].LaunchWrapper) != 0 || starts[1].Dir != n.dir {
		t.Fatalf("child launch = delegation %t, wrapper %v, dir %q; want a direct leaf in %s", starts[1].Delegation, starts[1].LaunchWrapper, starts[1].Dir, n.dir)
	}
}

// awaitNthPrompt waits for the provider to receive n prompts, which are delivered
// after the spawn call returns, and returns the last one. The provider signals
// each prompt on a channel, so the wait is the event itself.
func awaitNthPrompt(t *testing.T, provider *promptStage2Provider, n int) string {
	t.Helper()
	last := ""
	for i := 0; i < n; i++ {
		select {
		case last = <-provider.promptCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("the child never received prompt %d", i+1)
		}
	}
	return last
}
