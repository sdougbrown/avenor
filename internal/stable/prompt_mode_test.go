package stable

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/runtime"
)

type steerRecordingProvider struct {
	stableFakeProvider
	steered []string
}

func (p *steerRecordingProvider) Steer(_ context.Context, sessionID, prompt string) error {
	p.steered = append(p.steered, sessionID+":"+prompt)
	return nil
}

func TestRuntimePromptSteerDeliversToActiveTurn(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-steer-active.sock",
		MaxRuntimes:   1,
	})
	provider := &steerRecordingProvider{}
	child := &childRuntime{
		id:               "rt_steer",
		done:             make(chan struct{}),
		promptCh:         make(chan struct{}, 1),
		provider:         provider,
		effectiveBackend: "pi",
		session:          runtime.Session{SessionID: "ses_steer"},
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execRunning, attempts: 1, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)
	child.writeMu.Lock()
	lifecycle := newPermissionProviderLifecycle(child, provider, "ses_steer")
	child.mu.Lock()
	child.providerLifecycle = lifecycle
	child.mu.Unlock()
	child.writeMu.Unlock()

	if err := sup.RuntimePromptWithMode(child.id, "turn left", control.PromptOptions{Mode: control.PromptModeSteer}); err != nil {
		t.Fatalf("RuntimePromptWithMode: %v", err)
	}
	if len(provider.steered) != 1 || provider.steered[0] != "ses_steer:turn left" {
		t.Fatalf("steered = %v, want ses_steer:turn left", provider.steered)
	}
	child.mu.Lock()
	queued := len(child.promptQueue)
	child.mu.Unlock()
	if queued != 0 {
		t.Fatalf("steer queued %d follow-up prompts, want none", queued)
	}
}

func TestRuntimePromptSteerOnIdleQueuesNextTurn(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-steer-idle.sock",
		MaxRuntimes:   1,
	})
	child := &childRuntime{
		id:       "rt_idle",
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execIdle, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	if err := sup.RuntimePromptWithMode(child.id, "next step", control.PromptOptions{Mode: control.PromptModeSteer}); err != nil {
		t.Fatalf("RuntimePromptWithMode: %v", err)
	}
	if queued := sup.DequeuePromptForTest(child); queued != "next step" {
		t.Fatalf("queued prompt = %q, want next step", queued)
	}
}

func TestRuntimePromptSteerUnsupportedLeavesQueueUntouched(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-steer-unsupported.sock",
		MaxRuntimes:   1,
	})
	provider := &stableFakeProvider{}
	child := &childRuntime{
		id:               "rt_plain",
		done:             make(chan struct{}),
		promptCh:         make(chan struct{}, 1),
		provider:         provider,
		effectiveBackend: "claude",
		session:          runtime.Session{SessionID: "ses_plain"},
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execRunning, attempts: 1, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	err := sup.RuntimePromptWithMode(child.id, "turn left", control.PromptOptions{Mode: control.PromptModeSteer})
	if err == nil || !strings.Contains(err.Error(), "not support steering") {
		t.Fatalf("steer unsupported error = %v", err)
	}
	child.mu.Lock()
	queued := len(child.promptQueue)
	child.mu.Unlock()
	if queued != 0 {
		t.Fatalf("unsupported steer queued %d prompts, want none", queued)
	}
}

func TestRuntimePromptChildScopesToSpawnedChildren(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-prompt-child.sock",
		MaxRuntimes:   2,
	})
	child := &childRuntime{
		id:          "rt_child",
		parentID:    "rt_parent",
		parentRunID: "rt_parent",
		answerToken: "prompt_tok",
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execIdle, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	if err := sup.RuntimePromptChild("prompt_tok", child.id, "carry on", control.PromptOptions{}); err != nil {
		t.Fatalf("RuntimePromptChild: %v", err)
	}
	if queued := sup.DequeuePromptForTest(child); queued != "carry on" {
		t.Fatalf("queued prompt = %q, want carry on", queued)
	}
	for _, presented := range []string{"rt_parent", "rt_sibling", ""} {
		if err := sup.RuntimePromptChild(presented, child.id, "hijack", control.PromptOptions{}); err == nil || !strings.Contains(err.Error(), "did not spawn") {
			t.Fatalf("prompt with %q error = %v, want refused", presented, err)
		}
	}
}

type gatedSteerProvider struct {
	stableFakeProvider
	entered chan string
	release chan struct{}
	calls   atomic.Int32
}

func (p *gatedSteerProvider) Steer(_ context.Context, _, prompt string) error {
	p.calls.Add(1)
	p.entered <- prompt
	<-p.release
	return nil
}

func TestRuntimePromptDuplicateRequestIDDeliveredOnceConcurrently(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-prompt-race.sock",
		MaxRuntimes:   1,
	})
	provider := &gatedSteerProvider{
		entered: make(chan string, 2),
		release: make(chan struct{}),
	}
	child := &childRuntime{
		id:               "rt_race",
		done:             make(chan struct{}),
		promptCh:         make(chan struct{}, 1),
		provider:         provider,
		effectiveBackend: "pi",
		session:          runtime.Session{SessionID: "ses_race"},
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execRunning, attempts: 1, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)
	child.writeMu.Lock()
	lifecycle := newPermissionProviderLifecycle(child, provider, "ses_race")
	child.mu.Lock()
	child.providerLifecycle = lifecycle
	child.mu.Unlock()
	child.writeMu.Unlock()

	firstDone := make(chan error, 1)
	go func() {
		firstDone <- sup.RuntimePromptWithMode(child.id, "first", control.PromptOptions{
			Mode:      control.PromptModeSteer,
			RequestID: "cq_race",
		})
	}()
	if got := <-provider.entered; got != "first" {
		t.Fatalf("first steer = %q, want first", got)
	}

	secondDone := make(chan error, 1)
	go func() {
		secondDone <- sup.RuntimePromptWithMode(child.id, "duplicate", control.PromptOptions{
			Mode:      control.PromptModeSteer,
			RequestID: "cq_race",
		})
	}()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("duplicate RuntimePromptWithMode: %v", err)
		}
	case got := <-provider.entered:
		close(provider.release)
		t.Fatalf("duplicate prompt reached steer provider while first was in flight: %q", got)
	}
	close(provider.release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first RuntimePromptWithMode: %v", err)
	}
	if calls := provider.calls.Load(); calls != 1 {
		t.Fatalf("steer provider calls = %d, want 1", calls)
	}
}

func TestRuntimePromptRequestIDUnmarkedAfterFailure(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-prompt-retry.sock",
		MaxRuntimes:   1,
	})
	child := &childRuntime{
		id:       "rt_retry",
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execIdle, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	if err := sup.RuntimePromptWithMode(child.id, "bad", control.PromptOptions{
		Mode:      "bogus",
		RequestID: "cq_retry",
	}); err == nil {
		t.Fatal("invalid mode succeeded, want error")
	}
	if err := sup.RuntimePromptWithMode(child.id, "carry on", control.PromptOptions{
		RequestID: "cq_retry",
	}); err != nil {
		t.Fatalf("retry RuntimePromptWithMode: %v", err)
	}
	if queued := sup.DequeuePromptForTest(child); queued != "carry on" {
		t.Fatalf("queued prompt = %q, want carry on", queued)
	}
}

// DequeuePromptForTest drains one queued prompt through the childRuntime queue
// helpers without starting a turn.
func (s *Supervisor) DequeuePromptForTest(child *childRuntime) string {
	child.mu.Lock()
	defer child.mu.Unlock()
	if len(child.promptQueue) == 0 {
		return ""
	}
	prompt := child.promptQueue[0]
	child.promptQueue = child.promptQueue[1:]
	return prompt
}
