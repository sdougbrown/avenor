package stable

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/client"
	"github.com/sdougbrown/avenor/internal/cli"
	"github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/looprunner"
	"github.com/sdougbrown/avenor/internal/phaseconfig"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
	"github.com/sdougbrown/avenor/internal/teamrunner"
	"github.com/sdougbrown/avenor/internal/testproc"
	"github.com/sdougbrown/avenor/internal/token"
	"github.com/sdougbrown/avenor/internal/workflow"
)

func TestProviderMessagingRetryOutcome(t *testing.T) {
	sup := newTestSupervisor(t, Config{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := sup.control.SubscribeEvents(ctx)
	child := &childRuntime{id: "rt_retry", messagingOn: true}
	off := false
	child.session = runtime.Session{SessionID: "retry", MessagingOn: &off, MessagingWarning: "fallback"}
	sup.recordMessagingOutcome(child, child.session)
	if child.messagingOn || child.session.MessagingWarning != "" {
		t.Fatalf("retry outcome not consumed: %+v", child.session)
	}
	sup.recordMessagingOutcome(child, child.session)
	select {
	case ev := <-stream:
		if ev.Event != "avenor.error" || ev.Fields["source"] != "warning" || ev.Fields["message"] != "messaging unavailable: fallback" {
			t.Fatalf("warning event = %+v", ev)
		}
	default:
		t.Fatal("missing warning event")
	}
	select {
	case ev := <-stream:
		t.Fatalf("duplicate event = %+v", ev)
	default:
	}
}

func TestProviderMessagingOutcome(t *testing.T) {
	sup := newTestSupervisor(t, Config{})
	child := &childRuntime{messagingOn: true}
	provider := &permRecordingProvider{}
	sup.installChildProvider(child, provider, runtime.Session{})
	if !child.messagingOn {
		t.Fatal("provider without an outcome changed messaging")
	}
	off := false
	sup.installChildProvider(child, provider, runtime.Session{MessagingOn: &off})
	if child.messagingOn {
		t.Fatal("provider's off outcome was not recorded")
	}
}

func TestNewSupervisor(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:   "/tmp/test-stable.sock",
		MaxRuntimes:     4,
		ShutdownTimeout: 0,
	})
	if sup == nil {
		t.Fatal("NewSupervisor returned nil")
	}
	if sup.config.MaxRuntimes != 4 {
		t.Errorf("MaxRuntimes = %d, want 4", sup.config.MaxRuntimes)
	}
}

func TestStableHandlerNoRuntimes(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-stable-none.sock",
		MaxRuntimes:   4,
	})

	// List with no runtimes
	list := sup.List()
	runtimes, ok := list.([]map[string]any)
	if !ok {
		t.Fatalf("List() returned %T, want []map[string]any", list)
	}
	if len(runtimes) != 0 {
		t.Errorf("List() = %d runtimes, want 0", len(runtimes))
	}

	// Status for nonexistent runtime
	_, err := sup.RuntimeStatus("rt_nonexistent")
	if err == nil {
		t.Fatal("RuntimeStatus for nonexistent runtime should error")
	}

	// Cancel for nonexistent runtime
	err = sup.RuntimeCancel("rt_nonexistent")
	if err == nil {
		t.Fatal("RuntimeCancel for nonexistent runtime should error")
	}

	// Prompt for nonexistent runtime
	err = sup.RuntimePrompt("rt_nonexistent", "hello", "")
	if err == nil {
		t.Fatal("RuntimePrompt for nonexistent runtime should error")
	}

	// AnswerPermission for nonexistent runtime
	err = sup.RuntimeAnswerPermission("rt_nonexistent", "req_1", "allow", "")
	if err == nil {
		t.Fatal("RuntimeAnswerPermission for nonexistent runtime should error")
	}
}

func TestStableHandlerListIncludesStartedAt(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-stable-started-at.sock", MaxRuntimes: 4})
	statusChild := &childRuntime{id: "rt_1", startedAt: 123456789, done: make(chan struct{})}
	registerSyntheticChild(t, sup, statusChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, statusChild)

	list := sup.List()
	runtimes, ok := list.([]map[string]any)
	if !ok {
		t.Fatalf("List() returned %T, want []map[string]any", list)
	}
	if len(runtimes) != 1 {
		t.Fatalf("List() = %d runtimes, want 1", len(runtimes))
	}
	if got, ok := runtimes[0]["started_at"].(int64); !ok || got != 123456789 {
		t.Fatalf("started_at = %#v, want 123456789", runtimes[0]["started_at"])
	}

	status, err := sup.RuntimeStatus("rt_1")
	if err != nil {
		t.Fatalf("RuntimeStatus() error = %v", err)
	}
	statusMap, ok := status.(map[string]any)
	if !ok {
		t.Fatalf("RuntimeStatus() returned %T, want map[string]any", status)
	}
	if got, ok := statusMap["started_at"].(int64); !ok || got != 123456789 {
		t.Fatalf("RuntimeStatus started_at = %#v, want 123456789", statusMap["started_at"])
	}
}

func TestShutdownModeValidation(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-shutdown.sock",
		MaxRuntimes:   4,
	})

	if err := sup.Shutdown("graceful"); err != nil {
		t.Errorf("Shutdown graceful: %v", err)
	}
	if err := sup.Shutdown("kill"); err != nil {
		t.Errorf("Shutdown kill: %v", err)
	}
	if err := sup.Shutdown("invalid"); err == nil {
		t.Fatal("Shutdown with invalid mode should error")
	}
}

func TestManagedHTTPServerStartupFailure(t *testing.T) {
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-http-server-fail.sock",
		MaxRuntimes:   2,
	})

	withFakeExec(t, func(name string, arg ...string) *exec.Cmd { return exec.Command("false") })

	_, err := sup.getOrCreateHTTPServer("/tmp")
	if err == nil {
		t.Fatal("getOrCreateHTTPServer should fail when the subprocess command fails")
	}
	// The error should mention opencode serve (the wrapper) rather than
	// "server-url is required".
	if !strings.Contains(err.Error(), "opencode serve") {
		t.Fatalf("error = %q, expected opencode serve startup error", err.Error())
	}
	if strings.Contains(err.Error(), "server-url is required") {
		t.Fatalf("error = %q, expected opencode serve startup error", err.Error())
	}
	if _, ok := sup.httpServers["/tmp"]; ok {
		t.Fatal("server entry leaked into map after startup failure")
	}
}

func TestStartHTTPServerSetsCmdDir(t *testing.T) {
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-http-server-dir.sock",
		MaxRuntimes:   2,
	})

	var capturedCmd *exec.Cmd
	withFakeExec(t, func(name string, arg ...string) *exec.Cmd {
		cmd := exec.Command("false")
		capturedCmd = cmd
		return cmd
	})

	dir := t.TempDir()
	absDir, err := filepath.Abs(dir)
	if err != nil {
		t.Fatalf("filepath.Abs: %v", err)
	}

	_, startErr := sup.getOrCreateHTTPServer(dir)
	if startErr == nil {
		t.Fatal("expected startup error from fake exec, got nil")
	}

	if capturedCmd == nil {
		t.Fatal("httpExecCommand was not called")
	}
	if capturedCmd.Dir != absDir {
		t.Fatalf("cmd.Dir = %q, want %q", capturedCmd.Dir, absDir)
	}
}

func TestManagedHTTPServerCleanupOnMap(t *testing.T) {
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-http-server-cleanup.sock",
		MaxRuntimes:   2,
	})

	withFakeExec(t, func(name string, arg ...string) *exec.Cmd { return exec.Command("true") })

	// Insert a managed server with a real subprocess so
	// shutdownManagedHTTPServers can exercise termination + reap.
	cmd := exec.Command(workflowFixtureBinary(t), "--sleep")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start sleep fixture: %v", err)
	}
	pid := cmd.Process.Pid
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	sup.httpServers["/tmp"] = &managedHTTPServer{
		dir:     "/tmp",
		url:     "http://127.0.0.1:12345",
		cmd:     cmd,
		exited:  exited,
		healthy: true,
	}

	sup.shutdownManagedHTTPServers()

	if len(sup.httpServers) != 0 {
		t.Fatalf("httpServers = %d, want 0 after shutdown", len(sup.httpServers))
	}

	// shutdown() already consumed the exited channel, so cmd.Wait() has
	// completed and the process is fully reaped. Verify it's gone.
	if !testproc.Gone(pid) {
		t.Fatalf("process %d still running after shutdown", pid)
	}
}

func TestSpawnParamsValidation(t *testing.T) {
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-spawn-validate.sock",
		MaxRuntimes:   2,
	})

	// Replace the real exec command immediately to avoid starting real
	// opencode processes when the default backend is opencode-acp.
	withFakeExec(t, func(name string, arg ...string) *exec.Cmd { return exec.Command("false") })

	// Missing prompt, prompt_file, loop_file, and team_file
	_, err := sup.spawn(SpawnParams{Dir: "/tmp"})
	if err == nil {
		t.Fatal("spawn with no prompt should error")
	}

	// Missing dir with opencode-http backend — auto-start fails via fake exec.
	t.Setenv("AVENOR_OPENCODE_URL", "")
	_, err = sup.spawn(SpawnParams{Prompt: "hello", Backend: "opencode-http"})
	if err == nil {
		t.Fatal("spawn with backend opencode-http and no server_url should error when subprocess fails")
	}
	if strings.Contains(err.Error(), "server-url is required for backend opencode-http") {
		t.Errorf("error = %q, expected subprocess start error, not server-url required", err.Error())
	}

	// opencode-http without server_url now tries to auto-start a subprocess
	// via the fake execCommand("false") which always fails — assert the error
	// indicates subprocess startup failure rather than "server-url is required".
	_, err = sup.spawn(SpawnParams{
		Prompt:  "hello",
		Dir:     "/tmp",
		Backend: "opencode-http",
	})
	if err == nil {
		t.Fatal("spawn with backend opencode-http and no server_url should error when subprocess fails")
	}
	if strings.Contains(err.Error(), "server-url is required for backend opencode-http") {
		t.Errorf("error = %q, expected subprocess start error, not server-url required", err.Error())
	}

	_, err = sup.spawn(SpawnParams{Dir: "/tmp", LoopFile: "/tmp/loop.json", TeamFile: "/tmp/team.json"})
	if err == nil || !strings.Contains(err.Error(), "loop_file and team_file are mutually exclusive") {
		t.Fatalf("err = %v, want loop/team mutual exclusion", err)
	}
}

func TestSpawnLoopFileFailureCleansReservedRuntime(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-loop-spawn-cleanup.sock",
		MaxRuntimes:   1,
	})

	_, err := sup.spawn(SpawnParams{LoopFile: "/path/does/not/exist.json"})
	if err == nil {
		t.Fatal("spawn with missing loop file should error")
	}
	if got := activeRuntimeCount(sup); got != 0 {
		t.Fatalf("activeRuntimeCount() = %d, want 0", got)
	}
	if len(sup.runtimes) != 0 {
		t.Fatalf("runtimes = %d, want 0 after failed loop spawn", len(sup.runtimes))
	}
}

func TestSpawnTeamFileFailureCleansReservedRuntime(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-team-spawn-cleanup.sock",
		MaxRuntimes:   1,
	})

	_, err := sup.spawn(SpawnParams{TeamFile: "/path/does/not/exist.json"})
	if err == nil {
		t.Fatal("spawn with missing team file should error")
	}
	if got := activeRuntimeCount(sup); got != 0 {
		t.Fatalf("activeRuntimeCount() = %d, want 0", got)
	}
	if len(sup.runtimes) != 0 {
		t.Fatalf("runtimes = %d, want 0 after failed team spawn", len(sup.runtimes))
	}
}

// TestShutdownWaitsForFailedReservedRuntime covers a spawn that has reserved a
// child but fails before it can launch the child goroutine. Shutdown must be
// able to wait for that reservation to reach a terminal completion.
func TestShutdownWaitsForFailedReservedRuntime(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:   newStableSocketPath(t, "failed-reservation"),
		MaxRuntimes:     1,
		ShutdownTimeout: 0,
	})
	defer func() { _ = sup.broker.Stop() }()
	providerStarted := make(chan struct{})
	releaseProvider := make(chan struct{})
	dir := t.TempDir()
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		close(providerStarted)
		<-releaseProvider
		return nil, fmt.Errorf("intentional provider creation failure")
	}

	spawnDone := make(chan error, 1)
	go func() {
		_, err := sup.spawn(SpawnParams{Prompt: "fail after reserving", Dir: dir})
		spawnDone <- err
	}()
	select {
	case <-providerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("spawn did not reach provider creation")
	}

	sup.controlMu.Lock()
	var child *childRuntime
	for _, rt := range sup.runtimes {
		child = rt
		break
	}
	sup.controlMu.Unlock()
	if child == nil {
		t.Fatal("reserved runtime was not registered")
	}
	cancelled := make(chan struct{})
	go func() {
		<-child.lifecycleCtx.Done()
		close(cancelled)
	}()

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- sup.Shutdown("graceful") }()
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not cancel the reserved runtime")
	}
	select {
	case err := <-shutdownDone:
		t.Fatalf("Shutdown returned before reservation failure: %v", err)
	default:
	}

	close(releaseProvider)
	select {
	case err := <-spawnDone:
		if err == nil || !strings.Contains(err.Error(), "intentional provider creation failure") {
			t.Fatalf("spawn error = %v, want provider creation failure", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("spawn did not return after provider failure")
	}
	select {
	case <-child.done:
	case <-time.After(5 * time.Second):
		t.Fatal("failed reservation did not publish completion")
	}
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return after failed reservation completed")
	}

	sup.controlMu.Lock()
	_, stillRegistered := sup.runtimes[child.id]
	sup.controlMu.Unlock()
	if stillRegistered {
		t.Fatal("failed reservation remained registered")
	}
}

func TestActiveRuntimeCountIgnoresCompletedHistory(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-active-count.sock",
		MaxRuntimes:   1,
	})
	doneChild := &childRuntime{
		id:       "rt_done",
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	initializeCompletedTestChild(t, sup, doneChild)
	sup.runtimes["rt_done"] = doneChild

	if got := activeRuntimeCount(sup); got != 0 {
		t.Fatalf("activeRuntimeCount() = %d, want 0 for completed history", got)
	}
}

func TestRuntimePromptInterruptCancelsTurnNotRuntime(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-interrupt-turn.sock",
		MaxRuntimes:   1,
	})
	runtimeCancelled := false
	turnInterrupted := false
	interruptChild := &childRuntime{
		id:          "rt_1",
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		cancelFn:    func() { runtimeCancelled = true },
		interruptFn: func() { turnInterrupted = true },
	}
	registerSyntheticChild(t, sup, interruptChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, interruptChild)

	if err := sup.RuntimePromptWithMode("rt_1", "replacement", control.PromptOptions{Mode: control.PromptModeInterrupt}); err != nil {
		t.Fatalf("RuntimePromptWithMode: %v", err)
	}
	if runtimeCancelled {
		t.Fatal("interrupt prompt called runtime cancelFn; it should only cancel the active turn")
	}
	if !turnInterrupted {
		t.Fatal("interrupt prompt did not call interruptFn")
	}
	rt := sup.runtimes["rt_1"]
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if len(rt.promptQueue) != 1 || rt.promptQueue[0] != "replacement" {
		t.Fatalf("promptQueue = %#v, want replacement queued first", rt.promptQueue)
	}
}

func TestRunChildAttemptUsesInitialSpawnSession(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-initial-session.sock",
		MaxRuntimes:   1,
	})
	provider := &stableFakeProvider{
		events: make(chan events.Event, 1),
	}
	child := &childRuntime{
		id:          "rt_1",
		label:       "test",
		provider:    provider,
		session:     runtime.Session{SessionID: "ses_initial"},
		eventWriter: stableTestSink{},
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
	}

	if child.done == nil {
		child.done = make(chan struct{})
	}
	initializeTestLifecycle(t, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	trackTestChildCompletion(t, child)
	finishUnrunChildAtCleanup(t, sup, child)
	result := sup.runChildAttempt(context.Background(), child, "", "hello", 1)
	if result.exitCode != 0 {
		t.Fatalf("exitCode = %d, want 0", result.exitCode)
	}
	if result.sessionID != "ses_initial" {
		t.Fatalf("sessionID = %q, want initial session", result.sessionID)
	}
	if provider.startCalls != 0 {
		t.Fatalf("Start called %d times, want 0 for initial spawn session", provider.startCalls)
	}
}

func TestStableChildCancelsProviderOnNonCleanSessionWait(t *testing.T) {
	t.Parallel()
	baseProvider := &stableScriptedProvider{
		attempt: 0,
		scripts: []stableScriptedAttempt{{sessionID: "ses_stable_non_clean"}},
	}
	provider := &stableNonCleanCancelProvider{
		stableScriptedProvider: baseProvider,
		cancelled:              make(chan string, 2),
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-stable-non-clean-cancel.sock", MaxRuntimes: 1})
	defer func() { _ = sup.broker.Stop() }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	child := &childRuntime{
		id:           "rt_stable_non_clean",
		provider:     provider,
		session:      runtime.Session{SessionID: "ses_stable_non_clean"},
		eventWriter:  stableTestSink{},
		lifecycleCtx: ctx,
		cancelFn:     cancel,
		done:         make(chan struct{}),
		promptCh:     make(chan struct{}, 1),
	}

	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	go sup.runChild(ctx, child, "close without session.end", 0, 0)
	waitForStableDone(t, child)

	select {
	case sessionID := <-provider.cancelled:
		if sessionID != "ses_stable_non_clean" {
			t.Fatalf("Cancel session = %q, want ses_stable_non_clean", sessionID)
		}
	default:
		t.Fatal("stable child did not cancel its provider after a non-clean WaitForSession return")
	}
	provider.mu.Lock()
	cancelCalls := provider.cancelCalls
	provider.mu.Unlock()
	if cancelCalls != 1 {
		t.Fatalf("stable child Cancel calls = %d, want 1", cancelCalls)
	}
	child.mu.Lock()
	exitCode := child.exitCode
	child.mu.Unlock()
	if exitCode != 1 {
		t.Fatalf("stable child exit code = %d, want 1", exitCode)
	}
}

func TestRunChildAttemptClearsPhaseAfterSessionEnd(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: 0,
		scripts: []stableScriptedAttempt{{
			sessionID: "ses_0",
			events: []stableScriptedEvent{{event: events.Event{
				Event:     "session.end",
				SessionID: "ses_0",
				Fields:    map[string]any{"stop_reason": "end_turn"},
			}}},
		}},
	}
	child := &childRuntime{
		id:          "rt_attempt_phase",
		provider:    provider,
		session:     runtime.Session{SessionID: "ses_0"},
		eventWriter: stableTestSink{},
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		phase:       "done",
		phaseLabel:  "finished",
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-attempt-phase.sock", MaxRuntimes: 1})

	if child.done == nil {
		child.done = make(chan struct{})
	}
	initializeTestLifecycle(t, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass, phase: "done", phaseLabel: "finished"})
	trackTestChildCompletion(t, child)
	finishUnrunChildAtCleanup(t, sup, child)
	result := sup.runChildAttempt(context.Background(), child, "", "hello", 1)
	if result.exitCode != 0 {
		t.Fatalf("exitCode = %d, want 0", result.exitCode)
	}
	child.mu.Lock()
	active, phase, phaseLabel := child.lc.isActive(), child.phase, child.phaseLabel
	child.mu.Unlock()
	if active {
		t.Fatal("active = true after attempt cleanup")
	}
	if phase != "" || phaseLabel != "" {
		t.Fatalf("phase state = %q/%q, want empty after attempt cleanup", phase, phaseLabel)
	}
}

func TestRunChildAllowsNewPhaseAfterSameRuntimeFollowUp(t *testing.T) {
	t.Parallel()
	releaseSecondEnd := make(chan struct{})
	provider := &stableScriptedProvider{
		attempt: 0,
		scripts: []stableScriptedAttempt{
			{
				sessionID: "ses_0",
				events: []stableScriptedEvent{
					{event: events.Event{Event: "agent.status", SessionID: "ses_0", Fields: map[string]any{"phase": "working"}}},
					{event: events.Event{Event: "session.end", SessionID: "ses_0", Fields: map[string]any{"stop_reason": "end_turn"}}},
				},
			},
			{
				sessionID: "ses_1",
				events: []stableScriptedEvent{
					{event: events.Event{Event: "agent.status", SessionID: "ses_1", Fields: map[string]any{"phase": "working"}}},
					{event: events.Event{Event: "session.end", SessionID: "ses_1", Fields: map[string]any{"stop_reason": "end_turn"}}, release: releaseSecondEnd},
				},
			},
		},
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-follow-up-phase.sock", MaxRuntimes: 1})
	ctx, cancel := context.WithCancel(context.Background())
	child := &childRuntime{
		id:          "rt_follow_up_phase",
		provider:    provider,
		session:     runtime.Session{SessionID: "ses_0"},
		eventWriter: stableTestSink{},
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		cancelFn:    cancel,
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	go sup.runChild(ctx, child, "first", 0, 0)

	waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
		return !active && !completed && phase == "done"
	})
	if err := sup.RuntimePrompt(child.id, "follow up", ""); err != nil {
		t.Fatalf("RuntimePrompt: %v", err)
	}
	waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
		return active && !completed && phase == "working"
	})
	close(releaseSecondEnd)
	waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
		return !active && !completed && phase == "done"
	})
	cancel()
	waitForStableDone(t, child)
}

func TestRunChildParksSuccessfulTurnWithDonePhase(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: 0,
		scripts: []stableScriptedAttempt{{
			sessionID: "ses_parked",
			events: []stableScriptedEvent{{event: events.Event{
				Event:     "session.end",
				SessionID: "ses_parked",
				Fields:    map[string]any{"stop_reason": "end_turn"},
			}}},
		}},
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-parked-phase.sock", MaxRuntimes: 1})
	ctx, cancel := context.WithCancel(context.Background())
	child := &childRuntime{
		id:          "rt_parked_phase",
		provider:    provider,
		session:     runtime.Session{SessionID: "ses_parked"},
		eventWriter: stableTestSink{},
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		cancelFn:    cancel,
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	go sup.runChild(ctx, child, "park", 0, 0)

	waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
		return !active && !completed && phase == "done"
	})
	statusAny, err := sup.RuntimeStatus(child.id)
	if err != nil {
		t.Fatalf("RuntimeStatus: %v", err)
	}
	status := statusAny.(map[string]any)
	if status["status"] != "idle" || status["phase"] != "done" {
		t.Fatalf("parked status = %#v, want idle/done", status)
	}
	cancel()
	waitForStableDone(t, child)
}

// TestRunChildTransitionFailureRunsFailSafe injects illegal transitions into
// runChild's owned paths and the idle-context end, and pins the fault
// fail-safe: the adapter must apply signalFault, record the terminal exit
// code, recover the dropped external effects (tree-token release, terminal
// sentinel, session.end, capacity signal) and end the run through a teardown
// that validates cleanly. Injections run through the supervisor's test hook;
// the first case also covers the fixture-class injection where the machine
// itself rejects the signal. The runs' diagnostics go to captured stderr
// writers and the supervisors are built directly (not through the suite-wide
// zero-error owner), with the expected counter values asserted here.
func TestIdleEndFaultMapsContextEnds(t *testing.T) {
	t.Parallel()
	child := &childRuntime{}
	cases := []struct {
		name   string
		ctxErr error
		reason string
		exit   int
	}{
		{"cancel", context.Canceled, "cancelled", 130},
		{"deadline", context.DeadlineExceeded, "timeout", 124},
		{"wrapped deadline", fmt.Errorf("run: %w", context.DeadlineExceeded), "timeout", 124},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := idleEndFault(child, tc.ctxErr)
			if f.reason != tc.reason || f.exitCode != tc.exit || !f.idleEnd || !f.recordExit || f.sentinelWritten {
				t.Fatalf("idleEndFault(%v) = %+v, want reason %q exit %d with idle end", tc.ctxErr, f, tc.reason, tc.exit)
			}
		})
	}
	if f := idleEndFault(child, nil); f.idleEnd || !f.sentinelWritten {
		t.Fatalf("idleEndFault(nil) = %+v, want a sentinel-written fault without an idle end", f)
	}
}

func TestRunChildTransitionFailureRunsFailSafe(t *testing.T) {
	t.Parallel()
	newFaultSupervisor := func(t *testing.T, name string, buf *bytes.Buffer) *Supervisor {
		sup := NewSupervisor(Config{ControlSocket: "/tmp/test-fault-" + name + ".sock", MaxRuntimes: 1, Stderr: buf})
		t.Cleanup(func() { _ = sup.broker.Stop() })
		return sup
	}
	faultEndScript := func(sessionID, stopReason string) *stableScriptedProvider {
		return &stableScriptedProvider{
			attempt: 0,
			scripts: []stableScriptedAttempt{{
				sessionID: sessionID,
				events: []stableScriptedEvent{{event: events.Event{
					Event:     "session.end",
					SessionID: sessionID,
					Fields:    map[string]any{"stop_reason": stopReason},
				}}},
			}},
		}
	}
	startFaultChild := func(t *testing.T, sup *Supervisor, id, sessionID string, provider *stableScriptedProvider, class attemptClass) (*childRuntime, context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(context.Background())
		child := &childRuntime{
			id:           id,
			provider:     provider,
			session:      runtime.Session{SessionID: sessionID},
			eventWriter:  stableTestSink{},
			sentinelFile: filepath.Join(t.TempDir(), "run.done"),
			lifecycleCtx: ctx,
			cancelFn:     cancel,
			done:         make(chan struct{}),
			promptCh:     make(chan struct{}, 1),
		}
		registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: class})
		return child, ctx, cancel
	}
	assertFaultTeardown := func(t *testing.T, sup *Supervisor, buf *bytes.Buffer, id string, wantErrors int64) {
		t.Helper()
		if got := sup.lifecycleErrors.Load(); got != wantErrors {
			t.Fatalf("lifecycleErrors = %d, want %d", got, wantErrors)
		}
		if out := buf.String(); strings.Count(out, "lifecycle error (runtime "+id+")") != int(wantErrors) {
			t.Fatalf("captured stderr = %q, want exactly %d lifecycle error report(s)", out, wantErrors)
		}
	}
	readSentinel := func(t *testing.T, path string, wants ...string) string {
		t.Helper()
		sentinel, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("fail-safe sentinel not written: %v", err)
		}
		content := string(sentinel)
		for _, want := range wants {
			if !strings.Contains(content, want) {
				t.Fatalf("fail-safe sentinel = %q, want it to contain %q", content, want)
			}
		}
		return content
	}

	t.Run("failed attempt return ends the run", func(t *testing.T) {
		// The injection is a fixture child declaring the workflow attempt
		// class on the direct run loop: every attempt signal still validates,
		// but attemptReturned requires the direct class, so the first
		// returned attempt fails.
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "returned", &buf)
		provider := faultEndScript("ses_failsafe", "end_turn")
		child, ctx, cancel := startFaultChild(t, sup, "rt_failsafe_transition", "ses_failsafe", provider, workflowAttemptClass)
		defer cancel()
		go sup.runChild(ctx, child, "hello", 0, 0)

		// The failed transition must end the run, not strand it.
		waitForStableDone(t, child)
		joinTestChildCompletion(t, child)

		// The fail-safe recorded the outcome exit and wrote the terminal
		// sentinel for the outcome whose predicted effects were dropped.
		child.mu.Lock()
		exit := child.exitCode
		child.mu.Unlock()
		if exit != 0 {
			t.Fatalf("child.exitCode = %d, want the recorded outcome exit 0", exit)
		}
		readSentinel(t, child.sentinelFile, "DONE\n", "SESSION=ses_failsafe\n", "STOP_REASON=end_turn\n")
		assertFaultTeardown(t, sup, &buf, "rt_failsafe_transition", 1)
		if out := buf.String(); !strings.Contains(out, "attempt returned with class") {
			t.Fatalf("captured stderr = %q, want the injected transition failure report", out)
		}
	})

	t.Run("failed outcome records the exit and writes the sentinel", func(t *testing.T) {
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "outcome", &buf)
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool { return site == signalAttemptOutcome }
		provider := faultEndScript("ses_outcome_fault", "error")
		child, ctx, cancel := startFaultChild(t, sup, "rt_outcome_fault", "ses_outcome_fault", provider, directAttemptClass)
		defer cancel()
		go sup.runChild(ctx, child, "hello", 0, 0)

		waitForStableDone(t, child)
		joinTestChildCompletion(t, child)

		// The fail-safe recorded the result exit code the dropped prediction
		// would have written.
		child.mu.Lock()
		exit := child.exitCode
		child.mu.Unlock()
		if exit != 1 {
			t.Fatalf("child.exitCode = %d, want the failed outcome's 1", exit)
		}
		readSentinel(t, child.sentinelFile, "FAILED\n", "SESSION=ses_outcome_fault\n", "STOP_REASON=error\n", "EXIT_CODE=1\n")
		assertFaultTeardown(t, sup, &buf, "rt_outcome_fault", 1)
	})

	t.Run("failed park signals capacity without a duplicate sentinel", func(t *testing.T) {
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "park", &buf)
		provider := faultEndScript("ses_park_fault", "end_turn")
		child, ctx, cancel := startFaultChild(t, sup, "rt_park_fault", "ses_park_fault", provider, directAttemptClass)
		defer cancel()
		sentinelDir := filepath.Dir(child.sentinelFile)
		var capAtFault, capAtShutdown chan struct{}
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool {
			switch site {
			case signalParkRequested:
				// The outcome sentinel is already on disk; any duplicate
				// fail-safe write would fail loudly in the captured stderr.
				_ = os.Chmod(sentinelDir, 0o500)
				return true
			case signalFault:
				sup.capacityMu.Lock()
				capAtFault = sup.capacityCh
				sup.capacityMu.Unlock()
			case signalShutdownRequested:
				sup.capacityMu.Lock()
				capAtShutdown = sup.capacityCh
				sup.capacityMu.Unlock()
			}
			return false
		}
		t.Cleanup(func() { _ = os.Chmod(sentinelDir, 0o700) })
		go sup.runChild(ctx, child, "hello", 0, 0)

		waitForStableDone(t, child)
		joinTestChildCompletion(t, child)

		// At least one capacity signal ran between the fault and the
		// teardown's first signal: the channel-identity check proves the
		// fail-safe's park-path signal fired.
		if capAtFault == nil || capAtShutdown == nil {
			t.Fatal("injection did not observe the fault and the teardown")
		}
		if capAtFault == capAtShutdown {
			t.Fatal("no capacity signal ran between the fault and teardown: the fail-safe capacity signal is missing")
		}
		// The outcome sentinel is intact: the fail-safe skipped the write.
		readSentinel(t, child.sentinelFile, "DONE\n", "SESSION=ses_park_fault\n", "STOP_REASON=end_turn\n")
		if out := buf.String(); strings.Contains(out, "sentinel: create tmp") {
			t.Fatalf("a duplicate sentinel write was attempted: %q", out)
		}
		assertFaultTeardown(t, sup, &buf, "rt_park_fault", 1)
	})

	t.Run("failed park wait end signals capacity and records the idle end", func(t *testing.T) {
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "parkwait", &buf)
		provider := faultEndScript("ses_parkwait_fault", "end_turn")
		child, ctx, cancel := startFaultChild(t, sup, "rt_parkwait_fault", "ses_parkwait_fault", provider, directAttemptClass)
		defer cancel()
		var capAtFault, capAtShutdown chan struct{}
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool {
			switch site {
			case signalParkWaitEnded:
				return true
			case signalFault:
				sup.capacityMu.Lock()
				capAtFault = sup.capacityCh
				sup.capacityMu.Unlock()
			case signalShutdownRequested:
				sup.capacityMu.Lock()
				capAtShutdown = sup.capacityCh
				sup.capacityMu.Unlock()
			}
			return false
		}
		go sup.runChild(ctx, child, "hello", 0, 0)

		// Wait for the attempt to settle into the park; the context dies
		// while parked, so the park wait ends and the parkWaitEnded
		// transition runs.
		waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
			return !active && !completed && phase == "done"
		})
		cancel()
		waitForStableDone(t, child)
		joinTestChildCompletion(t, child)

		// At least one capacity signal ran between the fault and the
		// teardown's first signal: the channel-identity check proves the
		// fail-safe's park-path signal fired.
		if capAtFault == nil || capAtShutdown == nil {
			t.Fatal("injection did not observe the fault and the teardown")
		}
		if capAtFault == capAtShutdown {
			t.Fatal("no capacity signal ran between the fault and teardown: the fail-safe capacity signal is missing")
		}
		// The cancel ended the park wait, so the fail-safe recorded the idle
		// terminal end the not-ok wait writes.
		readSentinel(t, child.sentinelFile, "KILLED\n", "SESSION=ses_parkwait_fault\n", "STOP_REASON=cancelled\n", "EXIT_CODE=130\n")
		child.mu.Lock()
		exit, reason := child.exitCode, child.lastStopReason
		child.mu.Unlock()
		if exit != 130 || reason != "cancelled" {
			t.Fatalf("park-wait fault data: exit=%d reason=%q", exit, reason)
		}
		assertFaultTeardown(t, sup, &buf, "rt_parkwait_fault", 1)
	})

	t.Run("failed slot acquisition ends the run without resuming", func(t *testing.T) {
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "slot", &buf)
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool { return site == signalLocalSlotAcquired }
		provider := faultEndScript("ses_slot_fault", "end_turn")
		child, ctx, cancel := startFaultChild(t, sup, "rt_slot_fault", "ses_slot_fault", provider, directAttemptClass)
		defer cancel()
		go sup.runChild(ctx, child, "first", 0, 0)

		// Wait for the park, queue the follow-up, and let the run reach the
		// slot acquisition the injection fails.
		waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
			return !active && !completed && phase == "done"
		})
		if err := sup.RuntimePrompt(child.id, "follow up", ""); err != nil {
			t.Fatalf("RuntimePrompt: %v", err)
		}
		waitForStableDone(t, child)
		joinTestChildCompletion(t, child)

		// The run never resumed: the failed acquisition consumed the follow-up
		// prompt without a second attempt, so the provider never opened a
		// resumed session.
		provider.mu.Lock()
		attempts := provider.attempt
		provider.mu.Unlock()
		if attempts != 0 {
			t.Fatalf("provider opened %d resumed sessions, want none after the failed acquisition", attempts)
		}
		child.mu.Lock()
		state := child.lc
		child.mu.Unlock()
		if state.exec != execEnded || state.attempts != 0 {
			t.Fatalf("child after the failed acquisition: exec=%d attempts=%d", state.exec, state.attempts)
		}
		assertFaultTeardown(t, sup, &buf, "rt_slot_fault", 1)
	})

	t.Run("failed slot acquisition with a dead context records the idle end", func(t *testing.T) {
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "slotctx", &buf)
		provider := faultEndScript("ses_slot_ctx", "end_turn")
		child, ctx, cancel := startFaultChild(t, sup, "rt_slot_ctx", "ses_slot_ctx", provider, directAttemptClass)
		defer cancel()
		evtCtx, evtCancel := context.WithCancel(context.Background())
		defer evtCancel()
		liveCh := sup.control.SubscribeEvents(evtCtx)
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool {
			if site == signalLocalSlotAcquired {
				// The context dies as the slot acquisition commits, so the
				// fail-safe records the idle terminal end.
				cancel()
				return true
			}
			return false
		}
		go sup.runChild(ctx, child, "first", 0, 0)

		// Wait for the park, queue the follow-up, and let the run reach the
		// slot acquisition the injection fails.
		waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
			return !active && !completed && phase == "done"
		})
		if err := sup.RuntimePrompt(child.id, "follow up", ""); err != nil {
			t.Fatalf("RuntimePrompt: %v", err)
		}
		waitForStableDone(t, child)
		joinTestChildCompletion(t, child)

		// The run never resumed: the failed acquisition consumed the follow-up
		// prompt without a second attempt, so the provider never opened a
		// resumed session.
		provider.mu.Lock()
		attempts := provider.attempt
		provider.mu.Unlock()
		if attempts != 0 {
			t.Fatalf("provider opened %d resumed sessions, want none after the failed acquisition", attempts)
		}
		// The fail-safe recorded the idle terminal end (sentinel and
		// session.end) the idle end performs on a slot failure plus a
		// cancel.
		child.mu.Lock()
		exit, phase, reason := child.exitCode, child.phase, child.lastStopReason
		child.mu.Unlock()
		if exit != 130 || phase != "done" || reason != "cancelled" {
			t.Fatalf("slot-ctx idle-end fault data: exit=%d phase=%q reason=%q", exit, phase, reason)
		}
		readSentinel(t, child.sentinelFile, "KILLED\n", "SESSION=ses_slot_ctx\n", "STOP_REASON=cancelled\n", "EXIT_CODE=130\n")
		// The fail-safe published the session.end the dropped prediction
		// would have emitted.
		sawSessionEnd := false
		deadline := time.After(5 * time.Second)
		for !sawSessionEnd {
			select {
			case ev := <-liveCh:
				if ev.Event != "session.end" || ev.Fields["runtime_id"] != "rt_slot_ctx" {
					continue
				}
				stop, _ := ev.Fields["stop_reason"].(string)
				code, _ := ev.Fields["exit_code"].(int)
				if stop == "cancelled" && code == 130 {
					sawSessionEnd = true
				}
			case <-deadline:
				t.Fatal("fail-safe session.end was not published")
			}
		}
		assertFaultTeardown(t, sup, &buf, "rt_slot_ctx", 1)
	})

	t.Run("failed idle end writes the sentinel and session.end", func(t *testing.T) {
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "idle", &buf)
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool { return site == signalIdleContextEnded }
		provider := &stableScriptedProvider{
			attempt: 0,
			emitted: make(chan int, 4),
			scripts: []stableScriptedAttempt{{
				sessionID: "ses_idle_fault",
				events: []stableScriptedEvent{{event: events.Event{
					Event:     "session.end",
					SessionID: "ses_idle_fault",
					Fields:    map[string]any{"stop_reason": "end_turn"},
				}}},
			}},
		}
		evtCtx, evtCancel := context.WithCancel(context.Background())
		defer evtCancel()
		liveCh := sup.control.SubscribeEvents(evtCtx)
		child, ctx, cancel := startFaultChild(t, sup, "rt_idle_fault", "ses_idle_fault", provider, directAttemptClass)
		defer cancel()
		go sup.runChild(ctx, child, "hello", 0, 0)

		select {
		case <-provider.emitted:
		case <-time.After(2 * time.Second):
			t.Fatal("first scripted event was not emitted")
		}
		// Wait for the attempt to settle into the park; the context dies
		// while parked, so the idle-context end runs while the run waits for
		// a follow-up prompt.
		waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
			return !active && !completed && phase == "done"
		})
		cancel()
		waitForStableDone(t, child)
		joinTestChildCompletion(t, child)

		// The fail-safe restored the terminal data the dropped prediction
		// would have written.
		child.mu.Lock()
		exit, phase, reason := child.exitCode, child.phase, child.lastStopReason
		child.mu.Unlock()
		if exit != 130 || phase != "done" || reason != "cancelled" {
			t.Fatalf("idle-end fault data: exit=%d phase=%q reason=%q", exit, phase, reason)
		}
		readSentinel(t, child.sentinelFile, "KILLED\n", "SESSION=ses_idle_fault\n", "STOP_REASON=cancelled\n", "EXIT_CODE=130\n")
		// The fail-safe published the session.end the dropped prediction
		// would have emitted.
		sawSessionEnd := false
		deadline := time.After(5 * time.Second)
		for !sawSessionEnd {
			select {
			case ev := <-liveCh:
				if ev.Event != "session.end" || ev.Fields["runtime_id"] != "rt_idle_fault" {
					continue
				}
				stop, _ := ev.Fields["stop_reason"].(string)
				code, _ := ev.Fields["exit_code"].(int)
				if stop == "cancelled" && code == 130 {
					sawSessionEnd = true
				}
			case <-deadline:
				t.Fatal("fail-safe session.end was not published")
			}
		}
		assertFaultTeardown(t, sup, &buf, "rt_idle_fault", 1)
	})

	t.Run("failed terminal probe writes the sentinel and ends the run", func(t *testing.T) {
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "terminalprobe", &buf)
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool { return site == signalPromptContinuation }
		// Non-retryable failure (exit code 2) with MaxRetries 0: the machine
		// selects the terminal probe, the one prompt continuation this run
		// ever sends.
		provider := &stableScriptedProvider{
			attempt: 0,
			scripts: []stableScriptedAttempt{{
				sessionID: "ses_terminal_probe",
				events: []stableScriptedEvent{{event: events.Event{
					Event:     "session.end",
					SessionID: "ses_terminal_probe",
					Fields:    map[string]any{"stop_reason": "refusal"},
				}}},
			}},
		}
		child, ctx, cancel := startFaultChild(t, sup, "rt_terminal_probe", "ses_terminal_probe", provider, directAttemptClass)
		defer cancel()
		go sup.runChild(ctx, child, "hello", 0, 0)

		waitForStableDone(t, child)
		joinTestChildCompletion(t, child)

		// The fail-safe recorded the result exit and wrote the result's
		// sentinel (nonzero exit, reason, session id).
		child.mu.Lock()
		exit := child.exitCode
		child.mu.Unlock()
		if exit != 2 {
			t.Fatalf("child.exitCode = %d, want the non-retryable result exit 2", exit)
		}
		readSentinel(t, child.sentinelFile, "FAILED\n", "SESSION=ses_terminal_probe\n", "STOP_REASON=refusal\n", "EXIT_CODE=2\n")
		// The run never resumed: the failed probe consumed the result without
		// a second attempt, so the provider never opened a resumed session.
		provider.mu.Lock()
		attempts := provider.attempt
		provider.mu.Unlock()
		if attempts != 0 {
			t.Fatalf("provider opened %d resumed sessions, want none after the failed probe", attempts)
		}
		assertFaultTeardown(t, sup, &buf, "rt_terminal_probe", 1)
	})

	t.Run("failed retry probe ends the run without a backoff retry", func(t *testing.T) {
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "retryprobe", &buf)
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool { return site == signalPromptContinuation }
		// Retryable failure (exit code 1) with a retry remaining: the machine
		// selects the retry probe, the one prompt continuation this run ever
		// sends.
		provider := &stableScriptedProvider{
			attempt: 0,
			scripts: []stableScriptedAttempt{{
				sessionID: "ses_retry_probe",
				events: []stableScriptedEvent{{event: events.Event{
					Event:     "session.end",
					SessionID: "ses_retry_probe",
					Fields:    map[string]any{"stop_reason": "error"},
				}}},
			}},
		}
		child, ctx, cancel := startFaultChild(t, sup, "rt_retry_probe", "ses_retry_probe", provider, directAttemptClass)
		defer cancel()
		go sup.runChild(ctx, child, "hello", 0, 1)

		waitForStableDone(t, child)
		joinTestChildCompletion(t, child)

		// The fail-safe recorded the result exit and wrote the result's
		// sentinel.
		child.mu.Lock()
		exit := child.exitCode
		child.mu.Unlock()
		if exit != 1 {
			t.Fatalf("child.exitCode = %d, want the retryable result exit 1", exit)
		}
		readSentinel(t, child.sentinelFile, "FAILED\n", "SESSION=ses_retry_probe\n", "STOP_REASON=error\n", "EXIT_CODE=1\n")
		// The run never retried: the failed probe ended the run before the
		// backoff, so the provider never opened a resumed session.
		provider.mu.Lock()
		attempts := provider.attempt
		provider.mu.Unlock()
		if attempts != 0 {
			t.Fatalf("provider opened %d resumed sessions, want none after the failed probe", attempts)
		}
		assertFaultTeardown(t, sup, &buf, "rt_retry_probe", 1)
	})

	t.Run("failed publication still closes done and settles waiters", func(t *testing.T) {
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "publish", &buf)
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool { return site == signalCompletionPublished }
		provider := faultEndScript("ses_publish_fault", "end_turn")
		child, ctx, cancel := startFaultChild(t, sup, "rt_publish_fault", "ses_publish_fault", provider, directAttemptClass)
		defer cancel()
		// A waiter registered before the run starts must be released by the
		// failed publication's fail-safe settle.
		wait := make(chan struct{})
		child.mu.Lock()
		child.turnWaiters = append(child.turnWaiters, wait)
		child.mu.Unlock()
		go sup.runChild(ctx, child, "hello", 0, 0)

		// The injection only fires at the completion boundary, so end the
		// parked wait explicitly instead of waiting out the park timeout.
		waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
			return !active && !completed && phase == "done"
		})
		cancel()
		waitForStableDone(t, child)
		joinTestChildCompletion(t, child)

		// The failed publication left the runtime ended for the capacity and
		// status readers and released the registered waiter.
		child.mu.Lock()
		isCompleted := child.lc.isCompleted()
		child.mu.Unlock()
		if !isCompleted {
			t.Fatal("failed publication did not commit the published completion")
		}
		// A late prompt is rejected exactly as a normally completed runtime
		// rejects it.
		if err := sup.RuntimePrompt("rt_publish_fault", "late prompt", ""); err == nil {
			t.Fatal("RuntimePrompt accepted a prompt after the failed publication")
		} else if want := `runtime "rt_publish_fault" has ended`; err.Error() != want {
			t.Fatalf("RuntimePrompt error = %q, want %q", err.Error(), want)
		}
		select {
		case <-wait:
		default:
			t.Fatal("registered turn waiter was not released by the failed publication")
		}
		// The injected publication failure is the only transition error.
		assertFaultTeardown(t, sup, &buf, "rt_publish_fault", 1)
	})

	t.Run("failed park timeout closes admission and still completes", func(t *testing.T) {
		var buf bytes.Buffer
		sup := NewSupervisor(Config{
			ControlSocket:        "/tmp/test-fault-parktimeout.sock",
			MaxRuntimes:          1,
			ParkedRuntimeTimeout: 300 * time.Millisecond,
			Stderr:               &buf,
		})
		t.Cleanup(func() { _ = sup.broker.Stop() })
		parkTimeoutFired := make(chan struct{})
		var parkTimeoutFiredOnce sync.Once
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool {
			if site == signalParkTimedOut {
				parkTimeoutFiredOnce.Do(func() { close(parkTimeoutFired) })
				return true
			}
			return false
		}
		provider := faultEndScript("ses_park_timeout_fault", "end_turn")
		child, ctx, cancel := startFaultChild(t, sup, "rt_park_timeout_fault", "ses_park_timeout_fault", provider, directAttemptClass)
		defer cancel()
		go sup.runChild(ctx, child, "hello", 0, 0)

		// Wait for the park, then for the park timeout to fire. The hook
		// runs under child.mu in the same critical section as the fail-safe,
		// so by the time the channel is observed the fail-safe has run.
		waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
			return !active && !completed && phase == "done"
		})
		select {
		case <-parkTimeoutFired:
		case <-time.After(5 * time.Second):
			t.Fatal("park timeout did not fire")
		}
		// The fail-safe closed admission in that critical section; the
		// teardown may already have published.
		child.mu.Lock()
		closed := child.lc.isCompleted()
		child.mu.Unlock()
		if !closed {
			t.Fatal("park timeout fail-safe left admission open")
		}
		// A prompt sent before the teardown publication is rejected.
		if err := sup.RuntimePrompt("rt_park_timeout_fault", "late prompt", ""); err == nil {
			t.Fatal("RuntimePrompt accepted a prompt after the failed park timeout")
		} else if want := `runtime "rt_park_timeout_fault" has ended`; err.Error() != want {
			t.Fatalf("RuntimePrompt error = %q, want %q", err.Error(), want)
		}
		// The run still completes.
		waitForStableDone(t, child)
		joinTestChildCompletion(t, child)
		assertFaultTeardown(t, sup, &buf, "rt_park_timeout_fault", 1)
	})

	t.Run("failed publication still closes done and rejects prompts", func(t *testing.T) {
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "publication", &buf)
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool { return site == signalCompletionPublished }
		provider := faultEndScript("ses_publication_fault", "end_turn")
		child, ctx, cancel := startFaultChild(t, sup, "rt_publication_fault", "ses_publication_fault", provider, directAttemptClass)
		defer cancel()
		go sup.runChild(ctx, child, "hello", 0, 0)

		// Park after the turn, then end the run so the teardown publishes.
		waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
			return !active && !completed && phase == "done"
		})
		cancel()
		waitForStableDone(t, child)
		joinTestChildCompletion(t, child)

		// The fail-safe committed the published completion, so every
		// completion reader agrees with the closed done channel.
		child.mu.Lock()
		completion := child.lc.completion
		child.mu.Unlock()
		if completion != completionPublished {
			t.Fatalf("publication fail-safe left completion=%v, want published", completion)
		}
		if err := sup.RuntimePrompt("rt_publication_fault", "late prompt", ""); err == nil {
			t.Fatal("RuntimePrompt accepted a prompt after the failed publication")
		} else if want := `runtime "rt_publication_fault" has ended`; err.Error() != want {
			t.Fatalf("RuntimePrompt error = %q, want %q", err.Error(), want)
		}
		assertFaultTeardown(t, sup, &buf, "rt_publication_fault", 1)
	})

	t.Run("failed shutdown still cancels provider and parent", func(t *testing.T) {
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "shutdown", &buf)
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool { return site == signalShutdownRequested }
		provider := &cancelUnblocksPermissionProvider{cancelCalled: make(chan struct{})}
		cancelled := make(chan struct{})
		var cancels atomic.Int32
		child := &childRuntime{
			id:           "rt_shutdown_fault",
			provider:     provider,
			session:      runtime.Session{SessionID: "ses_shutdown_fault"},
			eventWriter:  stableTestSink{},
			lifecycleCtx: context.Background(),
			cancelFn: func() {
				cancels.Add(1)
				select {
				case <-cancelled:
				default:
					close(cancelled)
				}
			},
			done:     make(chan struct{}),
			promptCh: make(chan struct{}, 1),
		}
		initializeTestLifecycle(t, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
		trackTestChildCompletion(t, child)
		lifecycle := sup.installChildProvider(child, provider, child.session)
		// An admitted direct answer makes the provider-cancel consideration
		// eligible, so the failed transition must still reach RequestCancel.
		child.writeMu.Lock()
		lifecycle.directAnswers = 1
		child.writeMu.Unlock()

		sup.beginChildShutdown(child)

		// The fail-safe committed the requested stage.
		child.mu.Lock()
		requested := child.lc.isShuttingDown()
		child.mu.Unlock()
		if !requested {
			t.Fatal("shutdown fail-safe left the requested stage uncommitted")
		}
		select {
		case <-provider.cancelCalled:
		case <-time.After(time.Second):
			t.Fatal("provider RequestCancel did not run after the failed shutdown")
		}
		select {
		case <-cancelled:
		case <-time.After(time.Second):
			t.Fatal("parent cancel did not run after the failed shutdown")
		}
		// A turn gate against a fresh non-closing lifecycle rejects only through
		// the committed shutdown stage.
		if turn, ok := sup.beginChildProviderTurn(child, newPermissionProviderLifecycle(child, provider, child.session.SessionID)); ok || turn != nil {
			t.Fatal("beginChildProviderTurn admitted a turn after the failed shutdown")
		}
		sup.testHooks.lifecycleTransitionFailure = nil
		finishSyntheticChildLifecycle(sup, child)
		joinTestChildCompletion(t, child)
		// The repeat shutdown considered provider cancel again but never
		// re-fired the first-only parent cancel.
		if got := cancels.Load(); got != 1 {
			t.Fatalf("parent cancel ran %d times, want exactly once", got)
		}
		assertFaultTeardown(t, sup, &buf, "rt_shutdown_fault", 1)
	})

	t.Run("failed writer close begun still marks closing and closes the sink", func(t *testing.T) {
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "writerbegun", &buf)
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool { return site == signalWriterCloseBegun }
		sink := &orderedCloseSink{}
		child := &childRuntime{
			id:          "rt_writer_begun_fault",
			eventWriter: sink,
			done:        make(chan struct{}),
			promptCh:    make(chan struct{}, 1),
		}
		initializeTestLifecycle(t, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
		trackTestChildCompletion(t, child)

		sup.closeChildEventWriter(child)

		// The fail-safe committed the closing stage, so admission gates and
		// the completion precondition observe the drain boundary, and the
		// imperative sink Close still ran.
		child.mu.Lock()
		closing := child.lc.isWriterClosing()
		closed := child.lc.isWriterClosed()
		child.mu.Unlock()
		if !closing {
			t.Fatal("writer begun fail-safe left the closing stage uncommitted")
		}
		if !closed {
			t.Fatal("writer close finished did not commit after the failed begun")
		}
		if got := sink.recordedOrder(); len(got) != 1 || got[0] != "close" {
			t.Fatalf("sink order = %v, want exactly one close", got)
		}
		sup.testHooks.lifecycleTransitionFailure = nil
		// A repeat close must not close the sink again; the finish helper then
		// completes the child through the normal teardown boundary.
		sup.closeChildEventWriter(child)
		finishSyntheticChildLifecycle(sup, child)
		joinTestChildCompletion(t, child)
		if got := sink.recordedOrder(); len(got) != 1 {
			t.Fatalf("repeat close order = %v, want a single close", got)
		}
		assertFaultTeardown(t, sup, &buf, "rt_writer_begun_fault", 1)
	})

	t.Run("failed writer close finished still marks closed", func(t *testing.T) {
		var buf bytes.Buffer
		sup := newFaultSupervisor(t, "writerfinished", &buf)
		sup.testHooks.lifecycleTransitionFailure = func(site signalKind) bool { return site == signalWriterCloseFinished }
		sink := &orderedCloseSink{}
		child := &childRuntime{
			id:          "rt_writer_finished_fault",
			eventWriter: sink,
			done:        make(chan struct{}),
			promptCh:    make(chan struct{}, 1),
		}
		initializeTestLifecycle(t, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
		trackTestChildCompletion(t, child)

		sup.closeChildEventWriter(child)

		// Close already ran, so the fail-safe commits the closed stage and a
		// repeat close never closes the sink again.
		child.mu.Lock()
		closed := child.lc.isWriterClosed()
		child.mu.Unlock()
		if !closed {
			t.Fatal("writer finished fail-safe left the closed stage uncommitted")
		}
		if got := sink.recordedOrder(); len(got) != 1 || got[0] != "close" {
			t.Fatalf("sink order = %v, want exactly one close", got)
		}
		sup.testHooks.lifecycleTransitionFailure = nil
		sup.closeChildEventWriter(child)
		finishSyntheticChildLifecycle(sup, child)
		joinTestChildCompletion(t, child)
		if got := sink.recordedOrder(); len(got) != 1 {
			t.Fatalf("repeat close order = %v, want a single close", got)
		}
		assertFaultTeardown(t, sup, &buf, "rt_writer_finished_fault", 1)
	})
}

func TestRunChildClearsPhaseDuringRetryBackoff(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: 0,
		emitted: make(chan int, 4),
		scripts: []stableScriptedAttempt{
			{sessionID: "ses_retry", events: []stableScriptedEvent{{event: events.Event{Event: "session.end", SessionID: "ses_retry", Fields: map[string]any{"stop_reason": "error"}}}}},
			{sessionID: "ses_success", events: []stableScriptedEvent{{event: events.Event{Event: "session.end", SessionID: "ses_success", Fields: map[string]any{"stop_reason": "end_turn"}}}}},
		},
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-child-retry-phase.sock", MaxRuntimes: 1})
	ctx, cancel := context.WithCancel(context.Background())
	child := &childRuntime{
		id:          "rt_child_retry_phase",
		provider:    provider,
		session:     runtime.Session{SessionID: "ses_retry"},
		eventWriter: stableTestSink{},
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		phase:       "done",
		cancelFn:    cancel,
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass, phase: "done"})
	go sup.runChild(ctx, child, "retry", 0, 1)
	select {
	case <-provider.emitted:
	case <-time.After(2 * time.Second):
		t.Fatal("first retry event was not emitted")
	}
	waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
		return !active && !completed && phase == ""
	})
	waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
		return !active && !completed && phase == "done"
	})
	cancel()
	waitForStableDone(t, child)
}

func TestRunLoopChildClearsPhaseDuringRetryBackoff(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: -1,
		emitted: make(chan int, 4),
		scripts: []stableScriptedAttempt{
			{sessionID: "ses_loop_retry", events: []stableScriptedEvent{{event: events.Event{Event: "session.end", SessionID: "ses_loop_retry", Fields: map[string]any{"stop_reason": "error"}}}}},
			{sessionID: "ses_loop_success", events: []stableScriptedEvent{{event: events.Event{Event: "session.end", SessionID: "ses_loop_success", Fields: map[string]any{"stop_reason": "end_turn"}}}}},
		},
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-loop-retry-phase.sock", MaxRuntimes: 1})
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) { return provider, nil }
	child := &childRuntime{id: "rt_loop_retry_phase", done: make(chan struct{}), promptCh: make(chan struct{}, 1), eventWriter: stableTestSink{}, phase: "done", cancelFn: func() {}}
	cfg := &looprunner.LoopConfig{MaxIterations: 1, Pre: []phaseconfig.Phase{{Name: "work", Prompt: "work"}}}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass, phase: "done"})
	go sup.runLoopChild(context.Background(), child, cfg, 0, 1, "", "", "", "", "", "")
	select {
	case <-provider.emitted:
	case <-time.After(2 * time.Second):
		t.Fatal("first loop retry event was not emitted")
	}
	// openSession emits the first signal before the first attempt starts.
	// Wait for Prompt's signal to ensure session.end ran; otherwise the
	// assertion can observe the empty pre-attempt setup state.
	select {
	case <-provider.emitted:
	case <-time.After(2 * time.Second):
		t.Fatal("first loop retry prompt event was not emitted")
	}
	waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
		return !active && phase == ""
	})
	waitForStableDone(t, child)
	child.mu.Lock()
	phase := child.phase
	child.mu.Unlock()
	if phase != "" {
		t.Fatalf("loop phase after completion = %q, want empty", phase)
	}
}

func TestRunTeamChildClearsPhaseDuringRetryBackoff(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: -1,
		emitted: make(chan int, 4),
		scripts: []stableScriptedAttempt{
			{sessionID: "ses_team_retry", events: []stableScriptedEvent{{event: events.Event{Event: "session.end", SessionID: "ses_team_retry", Fields: map[string]any{"stop_reason": "error"}}}}},
			{sessionID: "ses_team_success", events: []stableScriptedEvent{{event: events.Event{Event: "session.end", SessionID: "ses_team_success", Fields: map[string]any{"stop_reason": "end_turn"}}}}},
		},
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-team-retry-phase.sock", MaxRuntimes: 1})
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) { return provider, nil }
	child := &childRuntime{id: "rt_team_retry_phase", done: make(chan struct{}), promptCh: make(chan struct{}, 1), eventWriter: stableTestSink{}, phase: "done", cancelFn: func() {}}
	cfg := &teamrunner.TeamConfig{Team: []phaseconfig.Phase{{Name: "work", Prompt: "work"}}}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass, phase: "done"})
	go sup.runTeamChild(context.Background(), child, cfg, 0, 1, "", "", "", "", "", "unknown-backend")
	select {
	case <-provider.emitted:
	case <-time.After(2 * time.Second):
		t.Fatal("first team retry event was not emitted")
	}
	// openSession emits the first signal before the first attempt starts.
	// Wait for Prompt's signal to ensure session.end ran; otherwise the
	// assertion can observe the empty pre-attempt setup state.
	select {
	case <-provider.emitted:
	case <-time.After(2 * time.Second):
		t.Fatal("first team retry prompt event was not emitted")
	}
	waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
		return !active && phase == ""
	})
	waitForStableDone(t, child)
	child.mu.Lock()
	phase := child.phase
	child.mu.Unlock()
	if phase != "" {
		t.Fatalf("team phase after completion = %q, want empty", phase)
	}
}

// The stable supervisor's retry backoff must honor the provider's hint, like
// the direct run path and the phase loops.
func TestRunChildRetryWaitHonorsProviderHint(t *testing.T) {
	provider := &stableScriptedProvider{
		attempt: 0,
		scripts: []stableScriptedAttempt{
			{sessionID: "ses_hint_1", events: []stableScriptedEvent{{event: events.Event{Event: "session.end", SessionID: "ses_hint_1", Fields: map[string]any{"stop_reason": "error", "error_message": "429: rate limit reached; try again in 20s"}}}}},
			{sessionID: "ses_hint_2", events: []stableScriptedEvent{{event: events.Event{Event: "session.end", SessionID: "ses_hint_2", Fields: map[string]any{"stop_reason": "end_turn"}}}}},
		},
	}
	oldRetryWaitTimer := retryWaitTimer
	waited := make(chan time.Duration, 2)
	retryWaitTimer = func(delay time.Duration) <-chan time.Time {
		waited <- delay
		ch := make(chan time.Time, 1)
		ch <- time.Now()
		return ch
	}
	t.Cleanup(func() { retryWaitTimer = oldRetryWaitTimer })

	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-retry-hint.sock", MaxRuntimes: 1})
	ctx, cancel := context.WithCancel(context.Background())
	child := &childRuntime{id: "rt_retry_hint", provider: provider, session: runtime.Session{SessionID: "ses_hint_1"},
		done: make(chan struct{}), promptCh: make(chan struct{}, 1), eventWriter: stableTestSink{}, cancelFn: cancel}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	go sup.runChild(ctx, child, "first", 0, 1)

	select {
	case delay := <-waited:
		if delay != 20*time.Second {
			t.Fatalf("retry wait = %v, want the provider's 20s hint", delay)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("retry backoff never reached the wait")
	}
	waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
		return !active && !completed && phase == "done"
	})
	cancel()
	waitForStableDone(t, child)
}

// The fail-safe writes the sentinel it owns with the provider's hint: it is the
// last thing an illegal transition leaves a sentinel consumer.
func TestFailSafeSentinelCarriesRetryAfter(t *testing.T) {
	t.Parallel()
	sup := newLifecycleTestOwner()
	sup.errWriter = io.Discard
	child := &childRuntime{id: "rt_failsafe_hint", done: make(chan struct{}), eventWriter: stableTestSink{},
		sentinelFile: filepath.Join(t.TempDir(), "run.done")}
	child.lc = lifecycleState{exec: execStarting, class: directAttemptClass}

	sup.failSafeRunChildTransition(child, resultFault(childAttemptResult{
		exitCode: 7, sessionID: "ses_failsafe_hint", stopReason: runtime.RateLimitedStopReason, retryAfter: 20,
	}, runtime.RateLimitedStopReason))

	content := readSentinel(t, child.sentinelFile)
	for _, want := range []string{"STOP_REASON=rate_limited\n", "EXIT_CODE=7\n", "RETRY_AFTER=20\n"} {
		if !strings.Contains(content, want) {
			t.Fatalf("sentinel = %q, want %q", content, want)
		}
	}
}

func TestRunLoopChildClearsStalePhaseOnAttemptSetupFailure(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: -1,
		scripts: []stableScriptedAttempt{{sessionID: "ses_loop_failure", startErr: fmt.Errorf("start failed")}},
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-loop-setup-phase.sock", MaxRuntimes: 1})
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) { return provider, nil }
	child := &childRuntime{id: "rt_loop_setup_phase", done: make(chan struct{}), promptCh: make(chan struct{}, 1), eventWriter: stableTestSink{}, phase: "done", phaseLabel: "stale", cancelFn: func() {}}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass, phase: "done", phaseLabel: "stale"})
	sup.runLoopChild(context.Background(), child, &looprunner.LoopConfig{MaxIterations: 1, Pre: []phaseconfig.Phase{{Name: "work", Prompt: "work"}}}, 0, 0, "", "", "", "", "", "")
	child.mu.Lock()
	phase, phaseLabel := child.phase, child.phaseLabel
	child.mu.Unlock()
	if phase != "" || phaseLabel != "" {
		t.Fatalf("loop setup failure phase state = %q/%q, want empty", phase, phaseLabel)
	}
}

func TestRunTeamChildClearsStalePhaseOnAttemptSetupFailure(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: -1,
		scripts: []stableScriptedAttempt{{sessionID: "ses_team_failure", startErr: fmt.Errorf("start failed")}},
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-team-setup-phase.sock", MaxRuntimes: 1})
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) { return provider, nil }
	child := &childRuntime{id: "rt_team_setup_phase", done: make(chan struct{}), promptCh: make(chan struct{}, 1), eventWriter: stableTestSink{}, phase: "done", phaseLabel: "stale", cancelFn: func() {}}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass, phase: "done", phaseLabel: "stale"})
	sup.runTeamChild(context.Background(), child, &teamrunner.TeamConfig{Team: []phaseconfig.Phase{{Name: "work", Prompt: "work"}}}, 0, 0, "", "", "", "", "", "unknown-backend")
	child.mu.Lock()
	phase, phaseLabel := child.phase, child.phaseLabel
	child.mu.Unlock()
	if phase != "" || phaseLabel != "" {
		t.Fatalf("team setup failure phase state = %q/%q, want empty", phase, phaseLabel)
	}
}

func waitForStableChild(t *testing.T, child *childRuntime, condition func(active, completed bool, phase, phaseLabel string) bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		child.mu.Lock()
		active, completed, phase, phaseLabel := child.lc.isActive(), child.lc.isCompleted(), child.phase, child.phaseLabel
		child.mu.Unlock()
		if condition(active, completed, string(phase), phaseLabel) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	child.mu.Lock()
	active, completed, phase, phaseLabel := child.lc.isActive(), child.lc.isCompleted(), child.phase, child.phaseLabel
	child.mu.Unlock()
	t.Fatalf("timed out waiting for child state: active=%v completed=%v phase=%q phase_label=%q", active, completed, string(phase), phaseLabel)
}

func waitForStableDone(t *testing.T, child *childRuntime) {
	t.Helper()
	select {
	case <-child.done:
	case <-time.After(5 * time.Second):
		t.Fatal("stable child did not finish")
	}
	waitForStableChild(t, child, func(_ bool, completed bool, _ string, _ string) bool {
		return completed
	})
}

func TestShutdownRejectsSpawnAfterReservationBoundary(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:   newStableSocketPath(t, "shutdown-spawn-boundary"),
		MaxRuntimes:     2,
		ShutdownTimeout: 0,
	})
	defer func() { _ = sup.broker.Stop() }()

	cancelStarted := make(chan struct{})
	releaseCancel := make(chan struct{})
	child := &childRuntime{
		id:       "rt_existing",
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	initializeTestLifecycle(t, child, testLifecycleOptions{id: "rt_existing", exec: execStarting, class: directAttemptClass})
	trackTestChildCompletion(t, child)
	child.cancelFn = func() {
		close(cancelStarted)
		<-releaseCancel
		finishSyntheticRunChild(sup, child)
	}
	sup.runtimes[child.id] = child

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- sup.Shutdown("graceful") }()
	select {
	case <-cancelStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not cross the reservation boundary")
	}

	providerCalled := false
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		providerCalled = true
		return nil, fmt.Errorf("must not be called")
	}
	beforeID := sup.nextID
	if _, err := sup.spawn(SpawnParams{Prompt: "too late", Dir: t.TempDir()}); err == nil || !strings.Contains(err.Error(), "shutting down") {
		t.Fatalf("spawn after shutdown boundary error = %v, want shutting-down rejection", err)
	}
	if providerCalled {
		t.Fatal("rejected spawn reached provider creation")
	}
	if sup.nextID != beforeID {
		t.Fatalf("nextID = %d, want unchanged %d after rejected reservation", sup.nextID, beforeID)
	}
	sup.controlMu.Lock()
	_, added := sup.runtimes["rt_1"]
	sup.controlMu.Unlock()
	if added {
		t.Fatal("spawn registered a runtime after shutdown started")
	}

	close(releaseCancel)
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not finish after existing reservation completed")
	}
}

func TestShutdownClosesPermissionAdmissionBeforeManagedHTTPTeardown(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:   newStableSocketPath(t, "shutdown-permission-boundary"),
		MaxRuntimes:     1,
		ShutdownTimeout: 0,
	})
	defer func() { _ = sup.broker.Stop() }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	child := &childRuntime{
		id:           "rt_shutdown_permission_boundary",
		lifecycleCtx: ctx,
		cancelFn:     func() { cancel() },
		done:         make(chan struct{}),
		eventWriter:  stableTestSink{},
	}
	writer := &runtimeFanoutWriter{base: child.eventWriter, runtimeID: child.id, child: child, supervisor: sup, control: sup.control}
	lifecycle := sup.installChildProvider(child, &permRecordingProvider{}, runtime.Session{SessionID: "ses_shutdown_permission_boundary"})
	initializeTestLifecycle(t, child, testLifecycleOptions{id: "rt_shutdown_permission_boundary", exec: execStarting, class: directAttemptClass})
	trackTestChildCompletion(t, child)
	child.cancelFn = func() {
		cancel()
		finishSyntheticRunChild(sup, child)
	}
	sup.runtimes[child.id] = child

	shutdownStarted := make(chan struct{})
	releaseHTTPTeardown := make(chan struct{})
	sup.afterShutdownAdmissionClosed = func() {
		close(shutdownStarted)
		<-releaseHTTPTeardown
	}
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- sup.Shutdown("graceful") }()
	select {
	case <-shutdownStarted:
	case <-time.After(time.Second):
		t.Fatal("shutdown did not close supervisor admission")
	}
	child.writeMu.Lock()
	locallyClosing := child.lc.isShuttingDown()
	child.writeMu.Unlock()
	if locallyClosing {
		t.Fatal("test did not stop in the managed HTTP teardown gap")
	}
	if sup.prepareChildPermissionClaim(context.Background(), child, lifecycle, writer, lifecycle.sessionID, child.id, "req_too_late", control.PermissionResolverNoResolver, nil) {
		t.Fatal("permission claim was admitted after supervisor shutdown started")
	}
	if state := sup.control.PermissionResolverState(child.id, "req_too_late"); state != control.PermissionResolverUnknown {
		t.Fatalf("rejected claim state = %v, want unknown", state)
	}

	close(releaseHTTPTeardown)
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown did not finish")
	}
}

func TestConcurrentShutdownDoesNotCloseChannelTwice(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "concurrent-shutdown"), MaxRuntimes: 1})
	defer func() { _ = sup.broker.Stop() }()
	cancelled := make(chan struct{})
	child := &childRuntime{id: "rt_concurrent_shutdown", done: make(chan struct{})}
	initializeTestLifecycle(t, child, testLifecycleOptions{id: "rt_concurrent_shutdown", exec: execStarting, class: directAttemptClass})
	trackTestChildCompletion(t, child)
	child.cancelFn = func() {
		close(cancelled) // a second invocation would panic and fail the test
		finishSyntheticRunChild(sup, child)
	}
	sup.runtimes[child.id] = child
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- sup.Shutdown("kill")
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Shutdown: %v", err)
		}
	}
	select {
	case <-cancelled:
	default:
		t.Fatal("concurrent shutdown did not cancel child")
	}
}

func TestShutdownTimeoutDoesNotHangWithMultipleStuckRuntimes(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:   "/tmp/test-shutdown-timeout.sock",
		MaxRuntimes:     2,
		ShutdownTimeout: 10 * time.Millisecond,
	})
	lcFixtureChild := &childRuntime{
		id:       "rt_1",
		done:     make(chan struct{}),
		cancelFn: func() {},
	}
	registerSyntheticChild(t, sup, lcFixtureChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild)
	lcFixtureChild2 := &childRuntime{
		id:       "rt_2",
		done:     make(chan struct{}),
		cancelFn: func() {},
	}
	registerSyntheticChild(t, sup, lcFixtureChild2, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild2)

	done := make(chan struct{})
	go func() {
		sup.shutdown("graceful")
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("shutdown did not return after timeout with multiple stuck runtimes")
	}
}

// assertShutdownWaitsForNestedChildCleanup holds the cleanup lock after
// shutdown snapshots and cancels a live nested child. It proves child.done
// cannot release Shutdown before permission, runtime, and broker cleanup.
func assertShutdownWaitsForNestedChildCleanup(t *testing.T, kind string, run func(*Supervisor, context.Context, *childRuntime, *stableScriptedProvider)) {
	t.Helper()
	sup := newTestSupervisor(t, Config{
		ControlSocket:   newStableSocketPath(t, kind+"-cleanup-order"),
		MaxRuntimes:     1,
		ShutdownTimeout: 0,
	})
	if sup.broker == nil {
		t.Fatal("supervisor did not create a broker")
	}
	defer func() { _ = sup.broker.Stop() }()

	releasePrompt := make(chan struct{})
	provider := &stableScriptedProvider{
		attempt: -1,
		scripts: []stableScriptedAttempt{{
			sessionID: "ses_" + kind + "_cleanup",
			events:    []stableScriptedEvent{{release: releasePrompt}},
		}},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	shutdownCancellationStarted := make(chan struct{})
	releaseCancellation := make(chan struct{})
	var cancelOnce sync.Once
	var releasePromptOnce sync.Once
	releasePromptWait := func() { releasePromptOnce.Do(func() { close(releasePrompt) }) }
	child := &childRuntime{
		id:          "rt_" + kind + "_cleanup",
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		eventWriter: &closeNotifyingSink{closed: make(chan struct{})},
		cancelFn: func() {
			cancelOnce.Do(func() {
				close(shutdownCancellationStarted)
				<-releaseCancellation
				cancel()
				releasePromptWait()
			})
		},
	}
	sink := child.eventWriter.(*closeNotifyingSink)
	sup.controlMu.Lock()
	// The nested child runs a loop or team run function, so the immutable
	// attempt class is workflow.
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
	sup.permissions.mu.Lock()
	sup.permissions.permOptions[child.id+":req_cleanup"] = []any{"allow"}
	sup.permissions.mu.Unlock()
	sup.controlMu.Unlock()

	locked := false
	defer func() {
		if locked {
			sup.controlMu.Unlock()
		}
		select {
		case <-releaseCancellation:
		default:
			close(releaseCancellation)
		}
		releasePromptWait()
	}()

	go run(sup, ctx, child, provider)
	waitForStableChild(t, child, func(active, _ bool, _ string, _ string) bool { return active })

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- sup.Shutdown("graceful") }()
	select {
	case <-shutdownCancellationStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not snapshot and cancel nested child")
	}

	// Shutdown has already snapshotted the child. Block cleanup immediately
	// after writer close; the old ordering closed done before this lock.
	sup.controlMu.Lock()
	locked = true
	close(releaseCancellation)
	select {
	case <-sink.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("nested child did not close its event writer")
	}
	select {
	case <-child.done:
		t.Fatal("nested child published completion before cleanup")
	default:
	}
	select {
	case err := <-shutdownDone:
		t.Fatalf("Shutdown returned before nested cleanup: %v", err)
	default:
	}

	sup.controlMu.Unlock()
	locked = false
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return after nested cleanup")
	}

	child.mu.Lock()
	completed := child.lc.isCompleted()
	providerCleared := child.provider == nil
	child.mu.Unlock()
	if !completed {
		t.Fatal("nested child was not marked completed")
	}
	if !providerCleared {
		t.Fatal("nested child provider was not cleaned up")
	}
	sup.controlMu.Lock()
	retained := sup.runtimes[child.id]
	sup.permissions.mu.Lock()
	_, optionsCached := sup.permissions.permOptions[child.id+":req_cleanup"]
	sup.permissions.mu.Unlock()
	sup.controlMu.Unlock()
	if retained != child {
		t.Fatal("completed nested child was not retained as a status tombstone")
	}
	if optionsCached {
		t.Fatal("nested child permission options remained after completion")
	}
	if got := sup.broker.RunCount(); got != 1 {
		t.Fatalf("broker run count = %d, want 1 (supervisor run only) after nested cleanup", got)
	}
}

func TestShutdownWaitsForLoopChildCleanup(t *testing.T) {
	t.Parallel()
	assertShutdownWaitsForNestedChildCleanup(t, "loop", func(sup *Supervisor, ctx context.Context, child *childRuntime, provider *stableScriptedProvider) {
		sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
			return provider, nil
		}
		sup.runLoopChild(ctx, child, &looprunner.LoopConfig{
			MaxIterations: 1,
			Pre:           []phaseconfig.Phase{{Name: "work", Prompt: "wait for shutdown"}},
		}, 0, 0, "", "", "", "", "", "test")
	})
}

func TestShutdownWaitsForTeamChildCleanup(t *testing.T) {
	t.Parallel()
	assertShutdownWaitsForNestedChildCleanup(t, "team", func(sup *Supervisor, ctx context.Context, child *childRuntime, provider *stableScriptedProvider) {
		sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
			return provider, nil
		}
		sup.runTeamChild(ctx, child, &teamrunner.TeamConfig{
			Team: []phaseconfig.Phase{{Name: "work", Prompt: "wait for shutdown"}},
		}, 0, 0, "", "", "", "", "", "test")
	})
}

func TestRunLoopChildCleansUpOnLooprunnerError(t *testing.T) {
	b := broker.New("loop-test-token")
	if err := b.Start(); err != nil {
		t.Fatalf("broker.Start: %v", err)
	}
	defer b.Stop()

	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-loop-cleanup.sock",
		MaxRuntimes:   1,
	})
	sup.broker = b
	sink := &closeRecordingSink{}
	cancelled := false
	child := &childRuntime{
		id:          "rt_loop",
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		eventWriter: sink,
		cancelFn:    func() { cancelled = true },
	}

	cfg := &looprunner.LoopConfig{
		MaxIterations: 1,
		Pre:           []phaseconfig.Phase{{Name: "broken", Prompt: "{{"}},
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
	sup.runLoopChild(context.Background(), child, cfg, 0, 0, "", "", "", "", "", "")

	select {
	case <-child.done:
	default:
		t.Fatal("loop child done channel was not closed")
	}
	if !sink.closed {
		t.Fatal("loop child event writer was not closed")
	}
	if len(sink.events) == 0 {
		t.Fatal("loop child did not write lifecycle events")
	}
	for _, ev := range sink.events {
		if ev.Fields["runtime_id"] != "rt_loop" {
			t.Fatalf("event %s runtime_id = %v, want rt_loop", ev.Event, ev.Fields["runtime_id"])
		}
	}
	if !cancelled {
		t.Fatal("loop child cancel function was not called")
	}
	child.mu.Lock()
	exitCode := child.exitCode
	child.mu.Unlock()
	if exitCode != 1 {
		t.Fatalf("loop child exitCode = %d, want 1", exitCode)
	}
	if retained := sup.runtimes[child.id]; retained != child {
		t.Fatal("completed loop child was not retained as a status tombstone")
	}
	if got := b.RunCount(); got != 0 {
		t.Fatalf("broker run count = %d, want 0 after loop cleanup", got)
	}
}

func TestRunTeamChildCleansUpBrokerRuns(t *testing.T) {
	t.Parallel()
	b := broker.New("team-test-token")
	if err := b.Start(); err != nil {
		t.Fatalf("broker.Start: %v", err)
	}
	defer b.Stop()

	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-team-cleanup.sock",
		MaxRuntimes:   1,
	})
	sup.broker = b
	sink := &closeRecordingSink{}
	cancelled := false
	child := &childRuntime{
		id:          "rt_team",
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		eventWriter: sink,
		cancelFn:    func() { cancelled = true },
	}

	// Pre-register the child's broker run so the EnsureRun inside runTeamChild
	// settles on this exact token.
	wantToken, _, _ := b.EnsureRun(child.id, "")

	cfg := &teamrunner.TeamConfig{
		Team: []phaseconfig.Phase{{Name: "review", Prompt: "review"}},
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
	sup.runTeamChild(context.Background(), child, cfg, 0, 0, "", "", "", "", "", "unknown-backend")

	select {
	case <-child.done:
	default:
		t.Fatal("team child done channel was not closed")
	}
	if !cancelled {
		t.Fatal("team child cancel function was not called")
	}
	child.mu.Lock()
	brokerToken := child.brokerToken
	child.mu.Unlock()
	if brokerToken != wantToken {
		t.Fatalf("child.brokerToken = %q, want the token from broker.EnsureRun (%q)", brokerToken, wantToken)
	}
	if retained := sup.runtimes[child.id]; retained != child {
		t.Fatal("completed team child was not retained as a status tombstone")
	}

	if got := b.RunCount(); got != 0 {
		t.Fatalf("broker run count = %d, want 0 after team cleanup", got)
	}
}

func TestRuntimeFanoutWriterFeedsRecorder(t *testing.T) {
	t.Parallel()
	b := broker.New("writer-test-token")
	if err := b.Start(); err != nil {
		t.Fatalf("broker.Start: %v", err)
	}
	defer b.Stop()
	if _, err := b.CreateRun("writer-run", ""); err != nil {
		t.Fatalf("broker.CreateRun: %v", err)
	}

	writer := &runtimeFanoutWriter{
		base:      stableTestSink{},
		runtimeID: "rt_writer",
		recorder:  broker.NewRecorder(b, "writer-run"),
	}

	if err := writer.Write(events.Event{
		Event:     "session.end",
		SessionID: "ses_writer",
		Fields: map[string]any{
			"stop_reason": "done",
			"exit_code":   0,
		},
	}); err != nil {
		t.Fatalf("Write: %v", err)
	}

	if got := b.FinishCount("writer-run"); got != 1 {
		t.Fatalf("finish count = %d, want 1", got)
	}
	if got := b.LastFinishStatus("writer-run"); got != "done" {
		t.Fatalf("finish status = %q, want done", got)
	}

	t.Run("nil recorder", func(t *testing.T) {
		writer := &runtimeFanoutWriter{
			base:      stableTestSink{},
			runtimeID: "rt_writer_nil",
		}
		if err := writer.Write(events.Event{Event: "agent.status", Fields: map[string]any{"phase": "idle"}}); err != nil {
			t.Fatalf("Write with nil recorder: %v", err)
		}
	})
}

func TestRuntimeAnswerPermissionRejectsRuntimeWithoutActiveSession(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-loop-answer-no-session.sock",
		MaxRuntimes:   1,
	})
	lcFixtureChild := &childRuntime{
		id:       "rt_loop",
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, lcFixtureChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild)

	if err := sup.RuntimeAnswerPermission("rt_loop", "req_1", "allow", ""); err == nil {
		t.Fatal("RuntimeAnswerPermission should reject runtime without active session")
	}
}

// TestRuntimeStatusSurfacesPhaseAndPermission verifies that RuntimeStatus
// reflects phase, phase_label, and pending_permission updated via the event
// fanout writer. Without this, a stable-mode sub-agent asking a question or
// requesting a permission is invisible to status polling — the orchestrator
// spins forever because it never observes the blocked state.
// TestNonWorkflowEventMetadataHasNoWorkflowFields is the Stage-7 backward
// compatibility regression: a direct run without workflow metadata must keep
// exactly its prior run/runtime/label identity and must NOT gain any workflow
// fields.
func TestNonWorkflowEventMetadataHasNoWorkflowFields(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-non-wf-meta.sock", MaxRuntimes: 1})
	defer func() { _ = sup.broker.Stop() }()
	child := &childRuntime{id: "rt_meta", label: "lbl"}
	meta := workflowEventMetadata(sup, child)
	stamped := meta.Stamp(events.Event{Event: "session.start", Fields: map[string]any{}})
	if stamped.Fields["run_id"] != sup.runID {
		t.Fatalf("run_id = %v, want %s", stamped.Fields["run_id"], sup.runID)
	}
	if stamped.Fields["runtime_id"] != "rt_meta" {
		t.Fatalf("runtime_id = %v, want rt_meta", stamped.Fields["runtime_id"])
	}
	if stamped.Fields["run_label"] != "lbl" {
		t.Fatalf("run_label = %v, want lbl", stamped.Fields["run_label"])
	}
	for _, k := range []string{"workflow_id", "node_id", "activation_id", "attempt_id"} {
		if _, ok := stamped.Fields[k]; ok {
			t.Fatalf("non-workflow event unexpectedly carries %q = %v", k, stamped.Fields[k])
		}
	}
}

// TestWorkflowRunChildRecordsSucceededTermination verifies the direct-run
// termination hook: a workflow child that ends its turn successfully records
// AttemptSucceeded (and does not park awaiting a follow-up prompt).
func TestWorkflowRunChildRecordsSucceededTermination(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: 0,
		scripts: []stableScriptedAttempt{{
			sessionID: "ses_wf_0",
			events:    []stableScriptedEvent{{event: events.Event{Event: "session.end", SessionID: "ses_wf_0", Fields: map[string]any{"stop_reason": "end_turn"}}}},
		}},
	}
	ctx, cancel := context.WithCancel(context.Background())
	child := &childRuntime{
		id:           "rt_wf_success",
		workflowID:   "wf1",
		nodeID:       "start",
		activationID: "act1",
		attemptID:    "att1",
		provider:     provider,
		session:      runtime.Session{SessionID: "ses_wf_0"},
		eventWriter:  stableTestSink{},
		lifecycleCtx: ctx,
		cancelFn:     cancel,
		done:         make(chan struct{}),
		promptCh:     make(chan struct{}, 1),
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-wf-success.sock", MaxRuntimes: 1})
	defer func() { _ = sup.broker.Stop() }()

	var mu sync.Mutex
	var called bool
	var gotStatus workflow.AttemptStatus
	child.onWorkflowTerminate = func(status workflow.AttemptStatus, _, _ string) {
		mu.Lock()
		called = true
		gotStatus = status
		mu.Unlock()
	}

	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	go sup.runChild(ctx, child, "hello", 60, 0)
	waitForStableDone(t, child)

	mu.Lock()
	wasCalled, status := called, gotStatus
	mu.Unlock()
	if !wasCalled {
		t.Fatal("workflow child did not record termination on successful end_turn")
	}
	if status != workflow.AttemptSucceeded {
		t.Fatalf("workflow termination status = %s, want succeeded", status)
	}
}

func TestRuntimeStatusSurfacesPhaseAndPermission(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-runtime-status-surface.sock",
		MaxRuntimes:   2,
	})
	child := &childRuntime{
		id:          "rt_status",
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		autoApprove: true,
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execRunning, attempts: 1, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	writer := &runtimeFanoutWriter{
		base:       stableTestSink{},
		runtimeID:  child.id,
		child:      child,
		supervisor: sup,
	}

	// 1) agent.status with phase=waiting and a label must surface as phase
	//    "waiting" and phase_label.
	if err := writer.Write(events.Event{
		Event: "agent.status",
		Fields: map[string]any{
			"phase": "waiting",
			"label": "Allow exec?",
		},
	}); err != nil {
		t.Fatalf("write agent.status: %v", err)
	}

	statusAny, err := sup.RuntimeStatus(child.id)
	if err != nil {
		t.Fatalf("RuntimeStatus: %v", err)
	}
	status, ok := statusAny.(map[string]any)
	if !ok {
		t.Fatalf("RuntimeStatus returned %T, want map[string]any", statusAny)
	}
	if got, _ := status["phase"].(string); got != "waiting" {
		t.Errorf("phase = %q, want waiting", got)
	}
	if got, _ := status["phase_label"].(string); got != "Allow exec?" {
		t.Errorf("phase_label = %q, want \"Allow exec?\"", got)
	}
	if got, _ := status["pending_permission"].(bool); got {
		t.Errorf("pending_permission = %v, want false before permission.request", got)
	}

	// 2) permission.request must set pending_permission=true and copy the
	//    request fields into the permission map.
	if err := writer.Write(events.Event{
		Event: "permission.request",
		Fields: map[string]any{
			"request_id": "req_42",
			"question":   "Run bash?",
			"options":    []any{map[string]any{"optionId": "allow", "kind": "allow"}},
		},
	}); err != nil {
		t.Fatalf("write permission.request: %v", err)
	}

	statusAny, err = sup.RuntimeStatus(child.id)
	if err != nil {
		t.Fatalf("RuntimeStatus after permission.request: %v", err)
	}
	status, ok = statusAny.(map[string]any)
	if !ok {
		t.Fatalf("RuntimeStatus returned %T, want map[string]any", statusAny)
	}
	if got, _ := status["pending_permission"].(bool); !got {
		t.Errorf("pending_permission = false, want true after permission.request")
	}
	perm, ok := status["permission"].(map[string]any)
	if !ok {
		t.Fatalf("permission field missing or wrong type: %T", status["permission"])
	}
	if got, _ := perm["request_id"].(string); got != "req_42" {
		t.Errorf("permission.request_id = %q, want req_42", got)
	}

	// 3) permission.response must clear pending_permission. The phase stays
	//    "waiting" until a subsequent agent.status (e.g. PermissionAnswered
	//    emitting phase=working) updates it — the response itself does not
	//    flip the phase, so assert it's unchanged.
	if err := writer.Write(events.Event{
		Event: "permission.response",
		Fields: map[string]any{
			"request_id": "req_42",
			"outcome":    "selected",
		},
	}); err != nil {
		t.Fatalf("write permission.response: %v", err)
	}

	statusAny, _ = sup.RuntimeStatus(child.id)
	status, _ = statusAny.(map[string]any)
	if got, _ := status["pending_permission"].(bool); got {
		t.Errorf("pending_permission = true, want false after permission.response")
	}
	if status["permission"] != nil {
		t.Errorf("permission = %v, want nil after permission.response", status["permission"])
	}
	if got, _ := status["phase"].(string); got != "waiting" {
		t.Errorf("phase = %q, want waiting (response clears permission but not phase)", got)
	}

	// 4) session.end sets phase to "done".
	if err := writer.Write(events.Event{
		Event: "session.end",
		Fields: map[string]any{
			"stop_reason": "end_turn",
			"exit_code":   0,
		},
	}); err != nil {
		t.Fatalf("write session.end: %v", err)
	}

	statusAny, _ = sup.RuntimeStatus(child.id)
	status, _ = statusAny.(map[string]any)
	if got, _ := status["phase"].(string); got != "done" {
		t.Errorf("phase = %q, want done after session.end", got)
	}

	// 5) A stale agent.status arriving after session.end must not overwrite
	//    the terminal "done" phase. Event streams normally stop after
	//    session.end, but a defensive guard prevents a late event from
	//    resurrecting a completed runtime's phase.
	if err := writer.Write(events.Event{
		Event: "agent.status",
		Fields: map[string]any{
			"phase": "working",
			"label": "should be ignored",
		},
	}); err != nil {
		t.Fatalf("write stale agent.status: %v", err)
	}

	statusAny, _ = sup.RuntimeStatus(child.id)
	status, _ = statusAny.(map[string]any)
	if got, _ := status["phase"].(string); got != "done" {
		t.Errorf("phase = %q, want done (stale agent.status must not overwrite terminal phase)", got)
	}

	if got, _ := status["auto_approve"].(bool); !got {
		t.Errorf("auto_approve = %v, want true", got)
	}
}

// TestListRuntimesSurfacesPhaseAndPermission verifies the list path also
// surfaces phase and pending_permission for each runtime.
func TestListRuntimesSurfacesPhaseAndPermission(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-list-surface.sock",
		MaxRuntimes:   2,
	})
	child := &childRuntime{
		id:                "rt_list",
		done:              make(chan struct{}),
		promptCh:          make(chan struct{}, 1),
		phase:             "waiting",
		phaseLabel:        "Need approval",
		pendingPermission: true,
		autoApprove:       true,
		permission:        map[string]any{"request_id": "req_99"},
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execRunning, attempts: 1, class: directAttemptClass, phase: "waiting", phaseLabel: "Need approval"})
	finishUnrunChildAtCleanup(t, sup, child)

	listAny := sup.List()
	list, ok := listAny.([]map[string]any)
	if !ok {
		t.Fatalf("List() returned %T, want []map[string]any", listAny)
	}
	if len(list) != 1 {
		t.Fatalf("List() = %d entries, want 1", len(list))
	}
	entry := list[0]
	if got, _ := entry["phase"].(string); got != "waiting" {
		t.Errorf("list phase = %q, want waiting", got)
	}
	if got, _ := entry["phase_label"].(string); got != "Need approval" {
		t.Errorf("list phase_label = %q, want \"Need approval\"", got)
	}
	if got, _ := entry["pending_permission"].(bool); !got {
		t.Errorf("list pending_permission = false, want true")
	}
	perm, ok := entry["permission"].(map[string]any)
	if !ok {
		t.Fatalf("list permission missing or wrong type: %T", entry["permission"])
	}
	if got, _ := perm["request_id"].(string); got != "req_99" {
		t.Errorf("list permission.request_id = %q, want req_99", got)
	}

	if got, _ := entry["auto_approve"].(bool); !got {
		t.Errorf("list auto_approve = %v, want true", got)
	}
}

func TestRuntimeStatusAndListRuntimesSurfaceAutoApproveFalse(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-auto-approve-false.sock",
		MaxRuntimes:   1,
	})
	child := &childRuntime{
		id:       "rt_auto_approve_false",
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	statusAny, err := sup.RuntimeStatus(child.id)
	if err != nil {
		t.Fatalf("RuntimeStatus: %v", err)
	}
	status := statusAny.(map[string]any)
	if got, ok := status["auto_approve"].(bool); !ok || got {
		t.Errorf("RuntimeStatus auto_approve = %v, want bool false", status["auto_approve"])
	}

	list := sup.listRuntimes()
	if len(list) != 1 {
		t.Fatalf("listRuntimes() = %d entries, want 1", len(list))
	}
	if got, ok := list[0]["auto_approve"].(bool); !ok || got {
		t.Errorf("listRuntimes auto_approve = %v, want bool false", list[0]["auto_approve"])
	}
}

func TestRuntimeStatusMetadataIncludesUsageFinalOutputAndStamp(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-runtime-meta.sock", MaxRuntimes: 1})
	child := &childRuntime{
		id:           "rt_meta",
		label:        "worker",
		agent:        "horse",
		agentProfile: "cloud",
		model:        "model-x",
		backend:      "pi",
		runID:        sup.runID,
		dir:          "/tmp/work",
		onEvent:      "/tmp/work/events.ndjson",
		sentinelFile: "/tmp/work/sentinel.env",
		done:         make(chan struct{}),
		promptCh:     make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	sink := &metadataCaptureSink{}
	writer := &runtimeFanoutWriter{base: sink, runtimeID: child.id, child: child, supervisor: sup, control: sup.control}
	if err := writer.Write(events.Event{Event: "session.end", SessionID: "ses_meta", Fields: map[string]any{"stop_reason": "end_turn", "usage": map[string]any{"total_tokens": 7, "cached_read_tokens": 1, "cached_write_tokens": 4, "thought_tokens": 6}, "final_output": "final text"}}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if len(sink.events) != 1 {
		t.Fatalf("captured %d events, want 1", len(sink.events))
	}
	if got, _ := sink.events[0].Fields["run_id"].(string); got != sup.runID {
		t.Fatalf("run_id = %q, want %q", got, sup.runID)
	}
	if _, ok := sink.events[0].Fields["seq"]; !ok {
		t.Fatal("expected seq to be stamped")
	}
	if _, ok := sink.events[0].Fields["ts"]; !ok {
		t.Fatal("expected ts to be stamped")
	}

	statusAny, err := sup.RuntimeStatus(child.id)
	if err != nil {
		t.Fatalf("RuntimeStatus: %v", err)
	}
	status := statusAny.(map[string]any)
	for key, want := range map[string]any{"agent": "horse", "agent_profile": "cloud", "model": "model-x", "backend": "pi", "event_path": "/tmp/work/events.ndjson", "final_output": "final text"} {
		if got := status[key]; got != want {
			t.Fatalf("status[%q] = %v, want %v", key, got, want)
		}
	}
	if got := sup.listRuntimes()[0]["agent_profile"]; got != "cloud" {
		t.Fatalf("list agent_profile = %v, want cloud", got)
	}
	usage, _ := status["usage"].(map[string]any)
	for key, want := range map[string]int{"total_tokens": 7, "cached_read_tokens": 1, "cached_write_tokens": 4, "thought_tokens": 6} {
		if got, _ := usage[key].(int); got != want {
			if gotf, _ := usage[key].(float64); int(gotf) != want {
				t.Fatalf("usage.%s = %v, want %d", key, usage[key], want)
			}
		}
	}
	if got, _ := status["latest_seq"].(int64); got == 0 {
		if gotf, _ := status["latest_seq"].(float64); gotf == 0 {
			t.Fatal("expected latest_seq to be populated")
		}
	}

	list := sup.List().([]map[string]any)
	if len(list) != 1 {
		t.Fatalf("List() = %d entries, want 1", len(list))
	}
	if list[0]["final_output"] != "final text" {
		t.Fatalf("list final_output = %v, want final text", list[0]["final_output"])
	}
}

func TestRuntimeFanoutWriterPreservesBackendFinalOutputAndBoundsStatus(t *testing.T) {
	t.Parallel()
	owner := newLifecycleTestOwner()
	child := newTestChildLifecycle(t, owner, testLifecycleOptions{id: "rt_bound", exec: execStarting, class: directAttemptClass})
	sink := &metadataCaptureSink{}
	writer := &runtimeFanoutWriter{base: sink, runtimeID: child.id, child: child, supervisor: owner}
	finalOutput := strings.Repeat("é", events.MaxFinalOutputRunes+10)

	if err := writer.Write(events.Event{
		Event:  "session.end",
		Fields: map[string]any{"final_output": finalOutput},
	}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if len(sink.events) != 1 {
		t.Fatalf("captured %d events, want 1", len(sink.events))
	}
	got, _ := sink.events[0].Fields["final_output"].(string)
	if got != finalOutput {
		t.Fatal("durable event did not preserve the complete final_output")
	}
	child.mu.Lock()
	childOutput := child.finalOutput
	fullChildOutput := child.fullFinalOutput
	child.mu.Unlock()
	if count := len([]rune(childOutput)); count != events.MaxFinalOutputRunes {
		t.Fatalf("status final_output rune count = %d, want %d", count, events.MaxFinalOutputRunes)
	}
	if fullChildOutput != finalOutput {
		t.Fatal("child result storage did not preserve the complete final_output")
	}
	if !child.finalOutputTruncated {
		t.Fatal("bounded stable status preview did not expose truncation metadata")
	}
	// No run goroutine: finish the modeled lifecycle explicitly after the
	// writer observation.
	finishSyntheticChildLifecycle(owner, child)
	assertNoLifecycleErrors(t, owner)
	resultSup := &Supervisor{runtimes: map[string]*childRuntime{child.id: child}}
	result, err := resultSup.RuntimeResult(child.id)
	if err != nil {
		t.Fatalf("RuntimeResult: %v", err)
	}
	if got := result.(map[string]any)["final_output"]; got != finalOutput {
		t.Fatal("RuntimeResult did not return the complete terminal output")
	}
}

func TestStableResultOverControlSocketUsesRuntimeIDAndPreservesLargeOutput(t *testing.T) {
	t.Parallel()
	socket := filepath.Join(newStableSocketTestDir(t, "stable-result"), "control.sock")
	sup := newTestSupervisor(t, Config{ControlSocket: socket, MaxRuntimes: 1})
	complete := strings.Repeat("é", 40_000) // 80 KiB UTF-8, beyond Scanner's 64 KiB default.
	lcFixtureChild := &childRuntime{id: "rt_large", fullFinalOutput: complete}
	registerSyntheticChild(t, sup, lcFixtureChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild)
	if err := sup.control.Start(socket); err != nil {
		t.Fatalf("start control: %v", err)
	}
	defer sup.control.Stop()

	c, err := client.Dial(socket)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.Close()
	result, err := c.Result("rt_large")
	if err != nil {
		t.Fatalf("Result: %v", err)
	}
	if got, _ := result["final_output"].(string); got != complete {
		t.Fatalf("final_output byte length = %d, want %d", len(got), len(complete))
	}
}

// attachOwnerForTest authenticates c as the owner published at socketPath.
func attachOwnerForTest(t *testing.T, c *client.Client, socketPath string) {
	t.Helper()
	record, err := control.LoadOwnerRecord(socketPath)
	if err != nil {
		t.Fatalf("load owner record: %v", err)
	}
	owner := control.OwnerCapability{ID: record.CapabilityID, Secret: record.Secret}
	if err := c.AuthenticateOwner(owner); err != nil {
		t.Fatalf("authenticate owner: %v", err)
	}
}

func TestRuntimeFanoutWriterWritesSameStampedEventToFileAndControl(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-runtime-live.sock", MaxRuntimes: 1})
	path := filepath.Join(t.TempDir(), "events.ndjson")
	fileWriter, err := cli.NewEventWriter(path)
	if err != nil {
		t.Fatalf("NewEventWriter: %v", err)
	}

	child := &childRuntime{
		id:          "rt_live",
		runID:       sup.runID,
		label:       "review",
		eventWriter: fileWriter,
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	liveCh := sup.control.SubscribeEvents(ctx)
	writer := &runtimeFanoutWriter{
		base:       fileWriter,
		runtimeID:  child.id,
		child:      child,
		supervisor: sup,
		control:    sup.control,
		metadata:   cli.NewEventMetadata(sup.runID, child.label, child.id),
	}
	if err := writer.Write(events.Event{Event: "agent.status", SessionID: "ses_live", Fields: map[string]any{"phase": "working", "label": "dispatch"}}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	var live events.Event
	select {
	case live = <-liveCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for live event")
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	line := strings.TrimSpace(string(data))
	if line == "" {
		t.Fatal("expected stamped event in file")
	}
	var logged events.Event
	if err := json.Unmarshal([]byte(line), &logged); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if logged.Fields["run_id"] != sup.runID {
		t.Fatalf("run_id = %v, want %v", logged.Fields["run_id"], sup.runID)
	}
	if logged.Fields["run_label"] != "review" {
		t.Fatalf("run_label = %v, want review", logged.Fields["run_label"])
	}
	if logged.Fields["runtime_id"] != "rt_live" {
		t.Fatalf("runtime_id = %v, want rt_live", logged.Fields["runtime_id"])
	}
	if seq := logged.Fields["seq"]; seq != float64(1) {
		t.Fatalf("seq = %v, want 1", seq)
	}
	if ts, ok := logged.Fields["ts"].(float64); !ok || ts <= 0 {
		t.Fatalf("ts = %v, want positive", logged.Fields["ts"])
	}
	loggedJSON, err := json.Marshal(logged)
	if err != nil {
		t.Fatalf("Marshal logged: %v", err)
	}
	liveJSON, err := json.Marshal(live)
	if err != nil {
		t.Fatalf("Marshal live: %v", err)
	}
	if string(loggedJSON) != string(liveJSON) {
		t.Fatalf("file/live mismatch\nfile=%s\nlive=%s", loggedJSON, liveJSON)
	}
}

type metadataCaptureSink struct{ events []events.Event }

func (s *metadataCaptureSink) Write(ev events.Event) error {
	s.events = append(s.events, ev)
	return nil
}

func (s *metadataCaptureSink) Close() error { return nil }

type stableTestSink struct{}

func (stableTestSink) Write(events.Event) error { return nil }
func (stableTestSink) Close() error             { return nil }

type blockingResponseSink struct {
	mu              sync.Mutex
	events          []events.Event
	responseStarted chan struct{}
	releaseResponse chan struct{}
	responseOnce    sync.Once
}

func (s *blockingResponseSink) Write(ev events.Event) error {
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.mu.Unlock()
	if ev.Event == "permission.response" {
		s.responseOnce.Do(func() { close(s.responseStarted) })
		<-s.releaseResponse
	}
	return nil
}

func (s *blockingResponseSink) Close() error { return nil }

type orderedCloseSink struct {
	mu    sync.Mutex
	order []string
}

type failingResponseSink struct {
	mu     sync.Mutex
	events []events.Event
	fail   bool
}

func (s *failingResponseSink) Write(ev events.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail && ev.Event == "permission.response" {
		return fmt.Errorf("intentional durable response failure")
	}
	s.events = append(s.events, ev)
	return nil
}

func (*failingResponseSink) Close() error { return nil }

func (s *orderedCloseSink) Write(ev events.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.order = append(s.order, ev.Event)
	return nil
}

func (s *orderedCloseSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.order = append(s.order, "close")
	return nil
}

func (s *orderedCloseSink) recordedOrder() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.order...)
}

func cachePermissionOptionsThroughFanout(t *testing.T, sup *Supervisor, runtimeID string, ev events.Event) {
	t.Helper()
	writer := &runtimeFanoutWriter{
		base:            stableTestSink{},
		runtimeID:       runtimeID,
		onPermissionReq: sup.permissions.cachePermissionOptions,
	}
	if err := writer.Write(ev); err != nil {
		t.Fatalf("fanout write: %v", err)
	}
	if ev.Event == "permission.request" {
		requestID, _ := ev.Fields["request_id"].(string)
		sup.controlMu.Lock()
		sup.permissions.mu.Lock()
		_, ok := sup.permissions.permOptions[runtimeID+":"+requestID]
		sup.permissions.mu.Unlock()
		sup.controlMu.Unlock()
		if !ok {
			t.Fatalf("fanout writer did not cache permission options for %s:%s", runtimeID, requestID)
		}
	}
}

type closeNotifyingSink struct {
	closed chan struct{}
	once   sync.Once
}

func (*closeNotifyingSink) Write(events.Event) error { return nil }

func (s *closeNotifyingSink) Close() error {
	s.once.Do(func() { close(s.closed) })
	return nil
}

type closeRecordingSink struct {
	closed bool
	events []events.Event
}

func (s *closeRecordingSink) Write(ev events.Event) error {
	s.events = append(s.events, ev)
	return nil
}
func (s *closeRecordingSink) Close() error {
	s.closed = true
	return nil
}

type promptRecordingProvider struct {
	*stableFakeProvider
	mu      sync.Mutex
	prompts []string
}

func (p *promptRecordingProvider) Prompt(ctx context.Context, sessionID, prompt string) error {
	p.mu.Lock()
	p.prompts = append(p.prompts, prompt)
	p.mu.Unlock()
	return p.stableFakeProvider.Prompt(ctx, sessionID, prompt)
}

type stableFakeProvider struct {
	events     chan events.Event
	startCalls int
}

func (p *stableFakeProvider) Start(context.Context, runtime.StartOptions) (runtime.Session, error) {
	p.startCalls++
	return runtime.Session{SessionID: "ses_started"}, nil
}

func (p *stableFakeProvider) Resume(context.Context, string) (runtime.Session, error) {
	return runtime.Session{SessionID: "ses_resumed"}, nil
}

func (p *stableFakeProvider) Prompt(context.Context, string, string) error {
	p.events <- events.Event{
		Event:     "session.end",
		SessionID: "ses_initial",
		Fields:    map[string]any{"stop_reason": "end_turn"},
	}
	close(p.events)
	return nil
}

func (p *stableFakeProvider) Cancel(context.Context, string) error { return nil }

func (p *stableFakeProvider) Events(context.Context, string) (<-chan events.Event, error) {
	return p.events, nil
}

func (p *stableFakeProvider) AnswerPermission(context.Context, string, string, runtime.PermissionResponse) error {
	return nil
}

func (p *stableFakeProvider) Capabilities(context.Context) (runtime.Capabilities, error) {
	return runtime.Capabilities{}, nil
}

type stableScriptedEvent struct {
	event   events.Event
	release <-chan struct{}
}

type stableScriptedAttempt struct {
	sessionID string
	startErr  error
	events    []stableScriptedEvent
}

type stableNonCleanCancelProvider struct {
	*stableScriptedProvider
	cancelled   chan string
	mu          sync.Mutex
	cancelCalls int
}

func (p *stableNonCleanCancelProvider) Cancel(_ context.Context, sessionID string) error {
	p.mu.Lock()
	p.cancelCalls++
	p.mu.Unlock()
	p.cancelled <- sessionID
	return nil
}

type stableScriptedProvider struct {
	mu       sync.Mutex
	attempt  int
	scripts  []stableScriptedAttempt
	channels map[string]chan events.Event
	emitted  chan int
}

func (p *stableScriptedProvider) openSession() (runtime.Session, error) {
	p.mu.Lock()
	p.attempt++
	index := p.attempt
	if index >= len(p.scripts) {
		p.mu.Unlock()
		return runtime.Session{}, fmt.Errorf("missing scripted attempt %d", index)
	}
	script := p.scripts[index]
	sessionID := script.sessionID
	if sessionID == "" {
		sessionID = fmt.Sprintf("ses_scripted_%d", index)
	}
	if script.startErr != nil {
		p.mu.Unlock()
		return runtime.Session{}, script.startErr
	}
	if p.channels == nil {
		p.channels = make(map[string]chan events.Event)
	}
	p.channels[sessionID] = make(chan events.Event, len(script.events)+1)
	if p.emitted != nil {
		select {
		case p.emitted <- index:
		default:
		}
	}
	p.mu.Unlock()
	return runtime.Session{SessionID: sessionID}, nil
}

func (p *stableScriptedProvider) Start(context.Context, runtime.StartOptions) (runtime.Session, error) {
	return p.openSession()
}

func (p *stableScriptedProvider) Resume(context.Context, string) (runtime.Session, error) {
	return p.openSession()
}

func (p *stableScriptedProvider) Prompt(ctx context.Context, sessionID, _ string) error {
	p.mu.Lock()
	index := p.attempt
	if index < 0 || index >= len(p.scripts) {
		p.mu.Unlock()
		return fmt.Errorf("missing scripted prompt attempt %d", index)
	}
	script := p.scripts[index]
	eventCh := p.channels[sessionID]
	p.mu.Unlock()
	if eventCh == nil {
		return fmt.Errorf("missing event channel for %s", sessionID)
	}
	defer close(eventCh)
	for _, step := range script.events {
		if step.release != nil {
			select {
			case <-step.release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		select {
		case eventCh <- step.event:
		case <-ctx.Done():
			return ctx.Err()
		}
		if p.emitted != nil {
			select {
			case p.emitted <- index:
			default:
			}
		}
	}
	return nil
}

func (p *stableScriptedProvider) Cancel(context.Context, string) error { return nil }

func (p *stableScriptedProvider) Events(_ context.Context, sessionID string) (<-chan events.Event, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if ch := p.channels[sessionID]; ch != nil {
		return ch, nil
	}
	if p.attempt < 0 || p.attempt >= len(p.scripts) {
		return nil, fmt.Errorf("missing scripted attempt %d", p.attempt)
	}
	if p.channels == nil {
		p.channels = make(map[string]chan events.Event)
	}
	ch := make(chan events.Event, len(p.scripts[p.attempt].events)+1)
	p.channels[sessionID] = ch
	return ch, nil
}

func (p *stableScriptedProvider) AnswerPermission(context.Context, string, string, runtime.PermissionResponse) error {
	return nil
}

func (p *stableScriptedProvider) Capabilities(context.Context) (runtime.Capabilities, error) {
	return runtime.Capabilities{}, nil
}

// permRecordingProvider records PermissionResponse from AnswerPermission calls.
type permRecordingProvider struct {
	lastAllow    bool
	lastOptionID string
	lastMessage  string
	called       bool
}

type blockingPermissionProvider struct {
	permRecordingProvider
	started chan struct{}
	release chan struct{}
	mu      sync.Mutex
	calls   int
}

func (p *blockingPermissionProvider) AnswerPermission(_ context.Context, _ string, _ string, _ runtime.PermissionResponse) error {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	select {
	case p.started <- struct{}{}:
	default:
	}
	<-p.release
	return nil
}

func (p *blockingPermissionProvider) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// cancellablePermissionProvider blocks until its caller's context is canceled.
// It makes teardown races deterministic without relying on scheduling delays.
type cancellablePermissionProvider struct {
	permRecordingProvider
	started   chan struct{}
	cancelled chan struct{}
}

type cancelUnblocksPermissionProvider struct {
	permRecordingProvider
	started      chan struct{}
	cancelCalled chan struct{}
	startOnce    sync.Once
	cancelOnce   sync.Once
}

func (p *cancelUnblocksPermissionProvider) AnswerPermission(context.Context, string, string, runtime.PermissionResponse) error {
	p.startOnce.Do(func() { close(p.started) })
	<-p.cancelCalled
	return nil
}

func (p *cancelUnblocksPermissionProvider) Cancel(context.Context, string) error {
	p.cancelOnce.Do(func() { close(p.cancelCalled) })
	return nil
}

func (p *cancellablePermissionProvider) AnswerPermission(ctx context.Context, _ string, _ string, _ runtime.PermissionResponse) error {
	close(p.started)
	<-ctx.Done()
	close(p.cancelled)
	return ctx.Err()
}

// shutdownBlockedDirectPermissionProvider drives the normal stable spawn path
// to a backend-owned permission that remains blocked until shutdown cancels the
// child lifecycle context.
type shutdownBlockedDirectPermissionProvider struct {
	events          chan events.Event
	answerStarted   chan struct{}
	answerCancelled chan struct{}
	releaseAnswer   chan struct{}
	closed          chan struct{}
	closeOnce       sync.Once
}

func (p *shutdownBlockedDirectPermissionProvider) Start(context.Context, runtime.StartOptions) (runtime.Session, error) {
	return runtime.Session{SessionID: "ses_shutdown_direct"}, nil
}

func (p *shutdownBlockedDirectPermissionProvider) Resume(context.Context, string) (runtime.Session, error) {
	return runtime.Session{}, nil
}

func (p *shutdownBlockedDirectPermissionProvider) Prompt(context.Context, string, string) error {
	p.events <- events.Event{
		Event:     "permission.request",
		SessionID: "ses_shutdown_direct",
		Fields: map[string]any{
			"request_id":          "req_shutdown_direct",
			"requires_user_input": true,
			"options": []any{
				map[string]any{"optionId": "allow", "kind": "allow"},
			},
		},
	}
	return nil
}

func (*shutdownBlockedDirectPermissionProvider) Cancel(context.Context, string) error { return nil }

func (p *shutdownBlockedDirectPermissionProvider) Events(context.Context, string) (<-chan events.Event, error) {
	return p.events, nil
}

func (p *shutdownBlockedDirectPermissionProvider) AnswerPermission(ctx context.Context, _ string, _ string, _ runtime.PermissionResponse) error {
	close(p.answerStarted)
	<-ctx.Done()
	close(p.answerCancelled)
	<-p.releaseAnswer
	return ctx.Err()
}

func (*shutdownBlockedDirectPermissionProvider) Capabilities(context.Context) (runtime.Capabilities, error) {
	return runtime.Capabilities{}, nil
}

func (p *shutdownBlockedDirectPermissionProvider) Close() error {
	p.closeOnce.Do(func() { close(p.closed) })
	return nil
}

type drainingPermissionProvider struct {
	sessionID     string
	requestID     string
	events        chan events.Event
	requestSent   chan struct{}
	finishPrompt  chan struct{}
	answerStarted chan struct{}
	releaseAnswer chan struct{}
	closed        chan struct{}
	requestOnce   sync.Once
	answerOnce    sync.Once
	closeOnce     sync.Once
	mu            sync.Mutex
	answerCalls   int
}

func newDrainingPermissionProvider(sessionID string) *drainingPermissionProvider {
	return &drainingPermissionProvider{
		sessionID:     sessionID,
		requestID:     "req_provider_drain",
		events:        make(chan events.Event, 2),
		requestSent:   make(chan struct{}),
		finishPrompt:  make(chan struct{}),
		answerStarted: make(chan struct{}),
		releaseAnswer: make(chan struct{}),
		closed:        make(chan struct{}),
	}
}

func (p *drainingPermissionProvider) Start(context.Context, runtime.StartOptions) (runtime.Session, error) {
	return runtime.Session{SessionID: p.sessionID}, nil
}

func (p *drainingPermissionProvider) Resume(context.Context, string) (runtime.Session, error) {
	return runtime.Session{SessionID: p.sessionID}, nil
}

func (p *drainingPermissionProvider) Prompt(ctx context.Context, sessionID, _ string) error {
	p.events <- events.Event{
		Event:     "permission.request",
		SessionID: sessionID,
		Fields: map[string]any{
			"request_id":          p.requestID,
			"requires_user_input": true,
			"options": []any{
				map[string]any{"optionId": "allow", "kind": "allow"},
			},
		},
	}
	p.requestOnce.Do(func() { close(p.requestSent) })
	select {
	case <-p.finishPrompt:
		p.events <- events.Event{Event: "session.end", SessionID: sessionID, Fields: map[string]any{"stop_reason": "end_turn"}}
		close(p.events)
		return nil
	case <-ctx.Done():
		close(p.events)
		return ctx.Err()
	}
}

func (*drainingPermissionProvider) Cancel(context.Context, string) error { return nil }

func (p *drainingPermissionProvider) Events(context.Context, string) (<-chan events.Event, error) {
	return p.events, nil
}

func (p *drainingPermissionProvider) AnswerPermission(context.Context, string, string, runtime.PermissionResponse) error {
	p.mu.Lock()
	p.answerCalls++
	p.mu.Unlock()
	p.answerOnce.Do(func() { close(p.answerStarted) })
	<-p.releaseAnswer
	return nil
}

func (*drainingPermissionProvider) Capabilities(context.Context) (runtime.Capabilities, error) {
	return runtime.Capabilities{}, nil
}

func (p *drainingPermissionProvider) Close() error {
	p.closeOnce.Do(func() { close(p.closed) })
	return nil
}

func (p *drainingPermissionProvider) answerCallCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.answerCalls
}

type retryPermissionProvider struct {
	permRecordingProvider
	mu    sync.Mutex
	calls int
}

func (p *retryPermissionProvider) AnswerPermission(_ context.Context, _ string, _ string, _ runtime.PermissionResponse) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	if p.calls == 1 {
		return fmt.Errorf("temporary provider failure")
	}
	return nil
}

type stablePermissionProvider struct {
	answers chan string
}

func (p *stablePermissionProvider) Start(context.Context, runtime.StartOptions) (runtime.Session, error) {
	return runtime.Session{}, nil
}
func (p *stablePermissionProvider) Resume(context.Context, string) (runtime.Session, error) {
	return runtime.Session{}, nil
}
func (p *stablePermissionProvider) Prompt(context.Context, string, string) error { return nil }
func (p *stablePermissionProvider) Cancel(context.Context, string) error         { return nil }
func (p *stablePermissionProvider) Events(context.Context, string) (<-chan events.Event, error) {
	return nil, nil
}
func (p *stablePermissionProvider) AnswerPermission(_ context.Context, _ string, requestID string, _ runtime.PermissionResponse) error {
	p.answers <- requestID
	return nil
}
func (p *stablePermissionProvider) Capabilities(context.Context) (runtime.Capabilities, error) {
	return runtime.Capabilities{}, nil
}

// stableDeferredProvider simulates a headless backend with a provisional
// session ID. Start returns that provisional ID.
// The first session.start event carries the real conversation_id.
// cli.WaitForSession's AdoptSessionID callback adopts that ID.
// A release gate delays session.start so tests can inspect the provisional
// identity.
type stableDeferredProvider struct {
	provisionalID string
	realID        string
	backend       string
	pid           int
	startOpts     runtime.StartOptions
	events        []stableScriptedEvent
	mu            sync.Mutex
	channels      map[string]chan events.Event
	started       chan struct{}
	promptErr     error
	starts        int
	resumes       int
	prompts       int
}

func (p *stableDeferredProvider) Start(_ context.Context, opts runtime.StartOptions) (runtime.Session, error) {
	p.mu.Lock()
	p.starts++
	if p.channels == nil {
		p.channels = map[string]chan events.Event{}
	}
	p.channels[p.provisionalID] = make(chan events.Event, len(p.events)+1)
	if p.started != nil {
		close(p.started)
	}
	p.mu.Unlock()
	return runtime.Session{SessionID: p.provisionalID, Backend: p.backend, Dir: opts.Dir, PID: p.pid}, nil
}

func (p *stableDeferredProvider) Resume(ctx context.Context, sessionID string) (runtime.Session, error) {
	p.mu.Lock()
	p.resumes++
	p.mu.Unlock()
	return p.Start(ctx, runtime.StartOptions{})
}

func (p *stableDeferredProvider) Prompt(ctx context.Context, sessionID, _ string) error {
	p.mu.Lock()
	p.prompts++
	ch := p.channels[sessionID]
	p.mu.Unlock()
	if ch == nil {
		return fmt.Errorf("missing deferred channel for %q", sessionID)
	}
	defer close(ch)
	for _, step := range p.events {
		if step.release != nil {
			select {
			case <-step.release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		select {
		case ch <- step.event:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return p.promptErr
}

func (p *stableDeferredProvider) Cancel(context.Context, string) error { return nil }

func (p *stableDeferredProvider) Events(_ context.Context, sessionID string) (<-chan events.Event, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if ch := p.channels[sessionID]; ch != nil {
		return ch, nil
	}
	if p.channels == nil {
		p.channels = map[string]chan events.Event{}
	}
	ch := make(chan events.Event, len(p.events)+1)
	p.channels[sessionID] = ch
	return ch, nil
}

func (p *stableDeferredProvider) AnswerPermission(context.Context, string, string, runtime.PermissionResponse) error {
	return nil
}

func (p *stableDeferredProvider) Capabilities(context.Context) (runtime.Capabilities, error) {
	return runtime.Capabilities{}, nil
}

// checkingSink records forwarded events.
// It can inspect child state when session.start arrives.
// Tests use it to verify that the aggregate child SessionID is updated before
// the authoritative event is forwarded.
type checkingSink struct {
	onSessionStart func()
	events         []events.Event
}

func (s *checkingSink) Write(ev events.Event) error {
	if ev.Event == "session.start" && s.onSessionStart != nil {
		s.onSessionStart()
	}
	s.events = append(s.events, ev)
	return nil
}

func (s *checkingSink) Close() error { return nil }

type synchronousStablePermissionSink struct {
	answer    func() error
	responses chan events.Event
}

func (s *synchronousStablePermissionSink) Write(event events.Event) error {
	if event.Event == "permission.request" {
		return s.answer()
	}
	if event.Event == "permission.response" {
		s.responses <- event
	}
	return nil
}
func (s *synchronousStablePermissionSink) Close() error { return nil }

func (p *permRecordingProvider) Start(context.Context, runtime.StartOptions) (runtime.Session, error) {
	return runtime.Session{SessionID: "ses_rec"}, nil
}
func (p *permRecordingProvider) Resume(context.Context, string) (runtime.Session, error) {
	return runtime.Session{}, nil
}
func (p *permRecordingProvider) Prompt(context.Context, string, string) error { return nil }
func (p *permRecordingProvider) Cancel(context.Context, string) error         { return nil }
func (p *permRecordingProvider) Events(context.Context, string) (<-chan events.Event, error) {
	return nil, nil
}
func (p *permRecordingProvider) AnswerPermission(_ context.Context, _ string, _ string, resp runtime.PermissionResponse) error {
	p.called = true
	p.lastAllow = resp.Allow
	p.lastOptionID = resp.OptionID
	p.lastMessage = resp.Message
	return nil
}
func (p *permRecordingProvider) Capabilities(context.Context) (runtime.Capabilities, error) {
	return runtime.Capabilities{}, nil
}

// controlClaimProvider drives one permission.request through a real session so
// the control-claim wiring in runChildAttempt is exercised end to end.
type controlClaimProvider struct {
	events   chan events.Event
	answered chan string
}

func (p *controlClaimProvider) Start(context.Context, runtime.StartOptions) (runtime.Session, error) {
	return runtime.Session{SessionID: "ses_claim"}, nil
}
func (p *controlClaimProvider) Resume(context.Context, string) (runtime.Session, error) {
	return runtime.Session{}, nil
}
func (p *controlClaimProvider) Prompt(context.Context, string, string) error {
	p.events <- events.Event{
		Event:     "permission.request",
		SessionID: "ses_claim",
		Fields: map[string]any{
			"request_id": "0",
			"options":    []any{map[string]any{"optionId": "allow", "kind": "allow"}},
		},
	}
	return nil
}
func (p *controlClaimProvider) Cancel(context.Context, string) error { return nil }
func (p *controlClaimProvider) Events(context.Context, string) (<-chan events.Event, error) {
	return p.events, nil
}
func (p *controlClaimProvider) AnswerPermission(_ context.Context, _ string, requestID string, _ runtime.PermissionResponse) error {
	p.answered <- requestID
	p.events <- events.Event{
		Event:     "session.end",
		SessionID: "ses_claim",
		Fields:    map[string]any{"stop_reason": "end_turn"},
	}
	return nil
}
func (p *controlClaimProvider) Capabilities(context.Context) (runtime.Capabilities, error) {
	return runtime.Capabilities{}, nil
}

// TestRunChildAttemptWiresControlServerForClaims guards the ownership-claim
// wiring: runChildAttempt must pass s.control into WaitForSession, otherwise no
// control permission claim is ever registered and avenor_answer_permission
// fails with "no registered resolver state" for every stable run.
func TestRunChildAttemptWiresControlServerForClaims(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:          filepath.Join(newStableSocketTestDir(t, "stable-attempt-claim"), "control.sock"),
		MaxRuntimes:            1,
		PermissionClaimTimeout: 2 * time.Second,
	})
	if err := sup.control.Start(sup.config.ControlSocket); err != nil {
		t.Fatalf("start control server: %v", err)
	}
	defer sup.control.Stop()

	conn, err := net.Dial("unix", sup.config.ControlSocket)
	if err != nil {
		t.Fatalf("dial control server: %v", err)
	}
	defer conn.Close()
	deadline := time.Now().Add(time.Second)
	for !sup.control.HasClients() {
		if time.Now().After(deadline) {
			t.Fatal("control client was not registered")
		}
		time.Sleep(time.Millisecond)
	}

	provider := &controlClaimProvider{
		events:   make(chan events.Event, 4),
		answered: make(chan string, 1),
	}
	answerErr := make(chan error, 1)
	child := &childRuntime{
		id:               "rt_claim",
		provider:         provider,
		permClaimTimeout: 2 * time.Second,
		done:             make(chan struct{}),
		promptCh:         make(chan struct{}, 1),
		eventWriter: &synchronousStablePermissionSink{
			responses: make(chan events.Event, 1),
			answer: func() error {
				err := sup.permissions.answerPermission("rt_claim", "0", "allow", "")
				answerErr <- err
				return err
			},
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)
	// Join the attempt goroutine before cleanup: the cleanup finish helper
	// must not race the attempt defer.
	attemptDone := make(chan struct{})
	go func() {
		defer close(attemptDone)
		sup.runChildAttempt(ctx, child, "", "do it", 1)
	}()

	select {
	case err := <-answerErr:
		if err != nil {
			t.Fatalf("answerPermission through control claim failed: %v (ControlServer not wired into runChildAttempt?)", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("permission.request never reached the answer path")
	}

	select {
	case reqID := <-provider.answered:
		if reqID != "0" {
			t.Fatalf("provider answered request %q, want 0", reqID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("control claim did not deliver the answer to the provider")
	}

	select {
	case <-attemptDone:
	case <-time.After(5 * time.Second):
		t.Fatal("runChildAttempt did not finish after the answered claim")
	}
}

// TestRunLoopChildWiresControlServerForClaims exercises the full loop-run path
// through runLoopChild with a control permission claim. It overrides the
// provider-construction seam so that each phase attempt emits a
// permission.request, then answers via sup.answerPermission and verifies the
// provider received the answer.
func TestRunLoopChildWiresControlServerForClaims(t *testing.T) {
	t.Parallel()
	socketPath := filepath.Join(newStableSocketTestDir(t, "loop-claim"), "control.sock")

	sup := newTestSupervisor(t, Config{
		ControlSocket:          socketPath,
		MaxRuntimes:            1,
		PermissionClaimTimeout: 2 * time.Second,
	})
	if err := sup.control.Start(socketPath); err != nil {
		t.Fatalf("start control server: %v", err)
	}
	defer sup.control.Stop()

	// Connect a client so the control claim can deliver.
	conn, err := net.Dial("unix", socketPath)
	if err != nil {
		t.Fatalf("dial control server: %v", err)
	}
	defer conn.Close()
	deadline := time.Now().Add(time.Second)
	for !sup.control.HasClients() {
		if time.Now().After(deadline) {
			t.Fatal("control client was not registered")
		}
		time.Sleep(time.Millisecond)
	}

	provider := &controlClaimProvider{
		events:   make(chan events.Event, 4),
		answered: make(chan string, 1),
	}
	answerErr := make(chan error, 1)
	child := &childRuntime{
		id:       "rt_loop_claim",
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
		eventWriter: &synchronousStablePermissionSink{
			responses: make(chan events.Event, 1),
			answer: func() error {
				err := sup.permissions.answerPermission("rt_loop_claim", "0", "allow", "")
				answerErr <- err
				return err
			},
		},
		permClaimTimeout: 2 * time.Second,
		cancelFn:         func() {},
	}

	// Inject the controlClaimProvider into the provider construction seam.
	startOptions := make(chan runtime.StartOptions, 1)
	sup.newProviderFunc = func(startOpts runtime.StartOptions, backend string) (runtime.Provider, error) {
		startOptions <- startOpts
		return provider, nil
	}

	cfg := &looprunner.LoopConfig{
		MaxIterations: 1,
		Pre:           []phaseconfig.Phase{{Name: "test", Prompt: "do work"}},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
	go sup.runLoopChild(ctx, child, cfg, 0, 0, "", "cloud", "", "", "", "")

	// Wait for the child to complete (with timeout).
	select {
	case <-child.done:
	case <-time.After(5 * time.Second):
		t.Fatal("runLoopChild did not complete within timeout")
	}

	select {
	case startOpts := <-startOptions:
		if startOpts.AgentProfile != "cloud" {
			t.Fatalf("loop start AgentProfile = %q, want cloud", startOpts.AgentProfile)
		}
	default:
		t.Fatal("loop child did not create a provider")
	}

	// Verify the permission.request was answered via sup.answerPermission.
	select {
	case err := <-answerErr:
		if err != nil {
			t.Fatalf("answerPermission through control claim failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("permission.request never reached the answer path")
	}

	// Verify the provider received the answer (end-to-end claim delivery).
	select {
	case reqID := <-provider.answered:
		if reqID != "0" {
			t.Fatalf("provider answered request %q, want 0", reqID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("control claim did not deliver the answer to the provider")
	}
}

// TestRunTeamChildWiresControlServerForClaims exercises the full team-run path
// through runTeamChild with a control permission claim. It overrides the
// provider-construction seam so that the phase attempt emits a
// permission.request, then answers via sup.answerPermission and verifies the
// provider received the answer.
func TestRunTeamChildWiresControlServerForClaims(t *testing.T) {
	t.Parallel()
	soc := filepath.Join(newStableSocketTestDir(t, "team-claim"), "control.sock")

	sup := newTestSupervisor(t, Config{
		ControlSocket:          soc,
		MaxRuntimes:            1,
		PermissionClaimTimeout: 2 * time.Second,
	})
	if err := sup.control.Start(soc); err != nil {
		t.Fatalf("start control server: %v", err)
	}
	defer sup.control.Stop()

	// Connect a client so the control claim can deliver.
	conn, err := net.Dial("unix", soc)
	if err != nil {
		t.Fatalf("dial control server: %v", err)
	}
	defer conn.Close()
	deadline := time.Now().Add(time.Second)
	for !sup.control.HasClients() {
		if time.Now().After(deadline) {
			t.Fatal("control client was not registered")
		}
		time.Sleep(time.Millisecond)
	}

	provider := &controlClaimProvider{
		events:   make(chan events.Event, 4),
		answered: make(chan string, 1),
	}
	answerErr := make(chan error, 1)
	child := &childRuntime{
		id:       "rt_team_claim",
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
		eventWriter: &synchronousStablePermissionSink{
			responses: make(chan events.Event, 1),
			answer: func() error {
				err := sup.permissions.answerPermission("rt_team_claim", "0", "allow", "")
				answerErr <- err
				return err
			},
		},
		permClaimTimeout: 2 * time.Second,
		cancelFn:         func() {},
	}

	// Inject the controlClaimProvider into the provider construction seam.
	startOptions := make(chan runtime.StartOptions, 1)
	sup.newProviderFunc = func(startOpts runtime.StartOptions, backend string) (runtime.Provider, error) {
		startOptions <- startOpts
		return provider, nil
	}

	cfg := &teamrunner.TeamConfig{
		Team: []phaseconfig.Phase{{Name: "review", Prompt: "do work"}},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
	go sup.runTeamChild(ctx, child, cfg, 0, 0, "", "cloud", "", "", "", "unknown-backend")

	// Wait for the child to complete (with timeout).
	select {
	case <-child.done:
	case <-time.After(5 * time.Second):
		t.Fatal("runTeamChild did not complete within timeout")
	}

	select {
	case startOpts := <-startOptions:
		if startOpts.AgentProfile != "cloud" {
			t.Fatalf("team start AgentProfile = %q, want cloud", startOpts.AgentProfile)
		}
	default:
		t.Fatal("team child did not create a provider")
	}

	// Verify the permission.request was answered via sup.answerPermission.
	select {
	case err := <-answerErr:
		if err != nil {
			t.Fatalf("answerPermission through control claim failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("permission.request never reached the answer path")
	}

	// Verify the provider received the answer (end-to-end claim delivery).
	select {
	case reqID := <-provider.answered:
		if reqID != "0" {
			t.Fatalf("provider answered request %q, want 0", reqID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("control claim did not deliver the answer to the provider")
	}
}

func TestAnswerPermissionRejectsUnknownOptionIDWithoutConsumingCache(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:          "/tmp/test-answer-unknown.sock",
		MaxRuntimes:            1,
		PermissionClaimTimeout: 5 * time.Second,
	})
	provider := &permRecordingProvider{}
	lcFixtureChild := &childRuntime{
		id:       "rt_unknown",
		provider: provider,
		session:  runtime.Session{SessionID: "ses_unknown"},
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, lcFixtureChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild)
	cachePermissionOptionsThroughFanout(t, sup, "rt_unknown", events.Event{
		Event: "permission.request",
		Fields: map[string]any{
			"request_id": "req_unknown",
			"options": []any{
				map[string]any{"optionId": "allow_it", "kind": "allow"},
				map[string]any{"optionId": "deny_it", "kind": "reject"},
			},
		},
	})

	if err := sup.permissions.answerPermission("rt_unknown", "req_unknown", "missing", ""); err == nil {
		t.Fatal("answerPermission with unknown option_id should error")
	}
	if provider.called {
		t.Fatal("AnswerPermission was called for unknown option_id")
	}
	sup.permissions.mu.Lock()
	_, cached := sup.permissions.permOptions["rt_unknown:req_unknown"]
	sup.permissions.mu.Unlock()
	if !cached {
		t.Fatal("cache entry was consumed on invalid option_id")
	}
}

func TestAnswerPermissionRequiresWriteInBeforeConsumingClaim(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-answer-write-in.sock", MaxRuntimes: 1, PermissionClaimTimeout: 5 * time.Second})
	provider := &permRecordingProvider{}
	lcFixtureChild := &childRuntime{id: "rt_write", provider: provider, session: runtime.Session{SessionID: "ses_write"}, done: make(chan struct{}), promptCh: make(chan struct{}, 1)}
	registerSyntheticChild(t, sup, lcFixtureChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild)
	cachePermissionOptionsThroughFanout(t, sup, "rt_write", events.Event{Event: "permission.request", Fields: map[string]any{
		"request_id": "req_write",
		"options":    []any{map[string]any{"optionId": "other", "kind": "allow", "requiresMessage": true}},
	}})
	if !sup.control.PreparePermissionClaim("rt_write", "req_write", control.PermissionResolverNoResolver, nil) {
		t.Fatal("PreparePermissionClaim returned false")
	}
	if err := sup.permissions.answerPermission("rt_write", "req_write", "other", ""); err == nil {
		t.Fatal("empty required write-in succeeded")
	}
	if provider.called {
		t.Fatal("provider called for empty write-in")
	}
	sup.permissions.mu.Lock()
	_, cached := sup.permissions.permOptions["rt_write:req_write"]
	sup.permissions.mu.Unlock()
	if !cached {
		t.Fatal("empty write-in consumed cached request")
	}
	if err := sup.permissions.answerPermission("rt_write", "req_write", "other", "typed response"); err != nil {
		t.Fatalf("write-in answer: %v", err)
	}
	if !provider.called || provider.lastMessage != "typed response" {
		t.Fatalf("provider write-in called=%v message=%q", provider.called, provider.lastMessage)
	}
}

func TestAnswerPermissionUsesActiveControlClaim(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:          "/tmp/test-answer-claim.sock",
		MaxRuntimes:            1,
		PermissionClaimTimeout: 5 * time.Second,
	})
	provider := &permRecordingProvider{}
	lcFixtureChild := &childRuntime{
		id:       "rt_claim",
		provider: provider,
		session:  runtime.Session{SessionID: "ses_claim"},
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, lcFixtureChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild)
	cachePermissionOptionsThroughFanout(t, sup, "rt_claim", events.Event{
		Event: "permission.request",
		Fields: map[string]any{
			"request_id": "req_claim",
			"options": []any{
				map[string]any{"optionId": "allow_it", "kind": "allow"},
			},
		},
	})
	answerCh, _, ok := sup.control.BeginPermissionClaim("rt_claim", "req_claim")
	if !ok {
		t.Fatal("BeginPermissionClaim returned false")
	}
	defer sup.control.EndPermissionClaim("rt_claim", "req_claim")

	if err := sup.permissions.answerPermission("rt_claim", "req_claim", "allow_it", ""); err != nil {
		t.Fatalf("answerPermission: %v", err)
	}
	if provider.called {
		t.Fatal("provider was called directly instead of through the active resolver claim")
	}
	sup.permissions.mu.Lock()
	_, cached := sup.permissions.permOptions["rt_claim:req_claim"]
	sup.permissions.mu.Unlock()
	if cached {
		t.Fatal("cache entry was not consumed after delivering the claim answer")
	}
	select {
	case answer := <-answerCh:
		if answer.RequestID != "req_claim" || answer.OptionID != "allow_it" {
			t.Fatalf("claim answer = %+v", answer)
		}
	default:
		t.Fatal("active resolver claim did not receive the answer")
	}
}

func TestAnswerPermissionScopesSameRequestIDByRuntime(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:          "/tmp/test-answer-scoped-claims.sock",
		MaxRuntimes:            2,
		PermissionClaimTimeout: 5 * time.Second,
	})
	for _, runtimeID := range []string{"rt_1", "rt_2"} {
		scopedChild := &childRuntime{
			id:       runtimeID,
			provider: &permRecordingProvider{},
			session:  runtime.Session{SessionID: "ses_" + runtimeID},
			done:     make(chan struct{}),
			promptCh: make(chan struct{}, 1),
		}
		registerSyntheticChild(t, sup, scopedChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
		finishUnrunChildAtCleanup(t, sup, scopedChild)
		cachePermissionOptionsThroughFanout(t, sup, runtimeID, events.Event{
			Event: "permission.request",
			Fields: map[string]any{
				"request_id": "0",
				"options": []any{
					map[string]any{"optionId": "always_" + runtimeID, "kind": "allow_always"},
				},
			},
		})
	}

	first, _, ok := sup.control.BeginPermissionClaim("rt_1", "0")
	if !ok {
		t.Fatal("claim for rt_1 was rejected")
	}
	second, _, ok := sup.control.BeginPermissionClaim("rt_2", "0")
	if !ok {
		t.Fatal("claim for rt_2 was rejected")
	}
	defer sup.control.EndPermissionClaim("rt_1", "0")
	defer sup.control.EndPermissionClaim("rt_2", "0")

	if err := sup.permissions.answerPermission("rt_2", "0", "always_rt_2", ""); err != nil {
		t.Fatalf("answer rt_2: %v", err)
	}
	select {
	case answer := <-first:
		t.Fatalf("rt_2 answer was delivered to rt_1: %+v", answer)
	default:
	}
	select {
	case answer := <-second:
		if answer.OptionID != "always_rt_2" {
			t.Fatalf("rt_2 answer = %+v", answer)
		}
	default:
		t.Fatal("rt_2 claim did not receive its answer")
	}
	sup.permissions.mu.Lock()
	_, cached := sup.permissions.permOptions["rt_1:0"]
	sup.permissions.mu.Unlock()
	if !cached {
		t.Fatal("answering rt_2 consumed rt_1 options")
	}
}

func TestStableWaitersRouteSameRequestIDThroughScopedResolvers(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:          filepath.Join(newStableSocketTestDir(t, "stable-claims"), "control.sock"),
		MaxRuntimes:            2,
		PermissionClaimTimeout: time.Second,
	})
	if err := sup.control.Start(sup.config.ControlSocket); err != nil {
		t.Fatalf("start control server: %v", err)
	}
	defer sup.control.Stop()
	conn, err := net.Dial("unix", sup.config.ControlSocket)
	if err != nil {
		t.Fatalf("dial control server: %v", err)
	}
	defer conn.Close()
	deadline := time.Now().Add(time.Second)
	for !sup.control.HasClients() {
		if time.Now().After(deadline) {
			t.Fatal("control client was not registered")
		}
		time.Sleep(time.Millisecond)
	}

	type waiter struct {
		runtimeID string
		provider  *stablePermissionProvider
		child     *childRuntime
		responses chan events.Event
		result    chan int
	}
	waiters := []*waiter{
		{runtimeID: "rt_1", provider: &stablePermissionProvider{answers: make(chan string, 1)}, responses: make(chan events.Event, 1), result: make(chan int, 1)},
		{runtimeID: "rt_2", provider: &stablePermissionProvider{answers: make(chan string, 1)}, responses: make(chan events.Event, 1), result: make(chan int, 1)},
	}
	for _, w := range waiters {
		w.child = &childRuntime{
			id:       w.runtimeID,
			provider: w.provider,
			session:  runtime.Session{SessionID: "ses_" + w.runtimeID},
			done:     make(chan struct{}),
			promptCh: make(chan struct{}, 1),
		}
		initializeTestLifecycle(t, w.child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
		trackTestChildCompletion(t, w.child)
		sup.runtimes[w.runtimeID] = w.child
		finishUnrunChildAtCleanup(t, sup, w.child)
	}
	for _, w := range waiters {
		sink := &synchronousStablePermissionSink{
			responses: w.responses,
			answer: func() error {
				return sup.permissions.answerPermission(w.runtimeID, "0", "always_"+w.runtimeID, "")
			},
		}
		writer := &runtimeFanoutWriter{
			base:            sink,
			runtimeID:       w.runtimeID,
			child:           w.child,
			supervisor:      sup,
			control:         sup.control,
			onPermissionReq: sup.permissions.cachePermissionOptions,
		}
		eventCh := make(chan events.Event, 2)
		eventCh <- events.Event{
			Event:     "permission.request",
			SessionID: "ses_" + w.runtimeID,
			Fields: map[string]any{
				"request_id": "0",
				"options": []any{
					map[string]any{"optionId": "always_" + w.runtimeID, "kind": "allow_always"},
				},
			},
		}
		eventCh <- events.Event{
			Event:     "session.end",
			SessionID: "ses_" + w.runtimeID,
			Fields:    map[string]any{"stop_reason": "end_turn"},
		}
		close(eventCh)
		promptDone := make(chan error, 1)
		promptDone <- nil
		go func() {
			result := cli.WaitForSession(context.Background(), w.provider, cli.SessionWaitConfig{
				EventCh:                eventCh,
				PromptDone:             promptDone,
				SessionID:              "ses_" + w.runtimeID,
				RunID:                  "run_1",
				PermissionClaimScope:   w.runtimeID,
				PermissionClaimTimeout: time.Second,
			}, cli.SessionWaitDeps{
				Writer:        writer,
				ControlServer: sup.control,
				Stderr:        io.Discard,
			})
			w.result <- result.ExitCode
		}()
	}

	for _, w := range waiters {
		select {
		case requestID := <-w.provider.answers:
			if requestID != "0" {
				t.Fatalf("%s provider request = %q", w.runtimeID, requestID)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s provider was not answered", w.runtimeID)
		}
		select {
		case response := <-w.responses:
			if got := response.Fields["runtime_id"]; got != w.runtimeID {
				t.Fatalf("%s permission.response runtime_id = %v", w.runtimeID, got)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s permission.response was not emitted", w.runtimeID)
		}
		select {
		case exitCode := <-w.result:
			if exitCode != 0 {
				t.Fatalf("%s WaitForSession exit code = %d", w.runtimeID, exitCode)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s WaitForSession did not complete", w.runtimeID)
		}
		w.child.mu.Lock()
		pending := w.child.pendingPermission
		w.child.mu.Unlock()
		if pending {
			t.Fatalf("%s pending permission was not cleared", w.runtimeID)
		}
	}
}

func TestAnswerPermissionRejectsLateAnswerOwnedByFileResolver(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-file-owned.sock", MaxRuntimes: 1})
	provider := &permRecordingProvider{}
	lcFixtureChild := &childRuntime{
		id:       "rt_file",
		provider: provider,
		session:  runtime.Session{SessionID: "ses_file"},
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, lcFixtureChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild)
	cachePermissionOptionsThroughFanout(t, sup, "rt_file", events.Event{
		Event: "permission.request",
		Fields: map[string]any{
			"request_id": "0",
			"options": []any{
				map[string]any{"optionId": "always", "kind": "allow_always"},
			},
		},
	})
	sup.control.PreparePermissionClaim("rt_file", "0", control.PermissionResolverFile, nil)

	if err := sup.permissions.answerPermission("rt_file", "0", "always", ""); err == nil {
		t.Fatal("late stable answer succeeded while file resolver owned the request")
	}
	if provider.called {
		t.Fatal("stable answer bypassed file resolver and called provider directly")
	}
	sup.permissions.mu.Lock()
	_, cached := sup.permissions.permOptions["rt_file:0"]
	sup.permissions.mu.Unlock()
	if !cached {
		t.Fatal("blocked late answer consumed cached permission options")
	}
}

func TestAnswerPermissionRejectsUnsupportedKindWithoutConsumingCache(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:          "/tmp/test-answer-kind-bad.sock",
		MaxRuntimes:            1,
		PermissionClaimTimeout: 5 * time.Second,
	})
	provider := &permRecordingProvider{}
	lcFixtureChild := &childRuntime{
		id:       "rt_kind_bad",
		provider: provider,
		session:  runtime.Session{SessionID: "ses_kind_bad"},
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, lcFixtureChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild)
	cachePermissionOptionsThroughFanout(t, sup, "rt_kind_bad", events.Event{
		Event: "permission.request",
		Fields: map[string]any{
			"request_id": "req_kind_bad",
			"options": []any{
				map[string]any{"optionId": "weird", "kind": "maybe"},
			},
		},
	})

	if err := sup.permissions.answerPermission("rt_kind_bad", "req_kind_bad", "weird", ""); err == nil {
		t.Fatal("answerPermission with unsupported kind should error")
	}
	if provider.called {
		t.Fatal("AnswerPermission was called for unsupported kind")
	}
	sup.permissions.mu.Lock()
	_, cached := sup.permissions.permOptions["rt_kind_bad:req_kind_bad"]
	sup.permissions.mu.Unlock()
	if !cached {
		t.Fatal("cache entry was consumed on unsupported kind")
	}
}

func TestAnswerPermissionMapsAllowByKind(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:          "/tmp/test-answer-kind.sock",
		MaxRuntimes:            1,
		PermissionClaimTimeout: 5 * time.Second,
	})
	provider := &permRecordingProvider{}
	lcFixtureChild := &childRuntime{
		id:       "rt_kind",
		provider: provider,
		session:  runtime.Session{SessionID: "ses_kind"},
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, lcFixtureChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild)
	cachePermissionOptionsThroughFanout(t, sup, "rt_kind", events.Event{
		Event: "permission.request",
		Fields: map[string]any{
			"request_id": "req_kind",
			"options": []any{
				map[string]any{"optionId": "nope_please", "kind": "reject"},
				map[string]any{"optionId": "yes_please", "kind": "allow"},
			},
		},
	})
	sup.control.PreparePermissionClaim("rt_kind", "req_kind", control.PermissionResolverNoResolver, nil)

	if err := sup.permissions.answerPermission("rt_kind", "req_kind", "yes_please", ""); err != nil {
		t.Fatalf("answerPermission allow: %v", err)
	}
	if !provider.called {
		t.Fatal("AnswerPermission was not called")
	}
	if !provider.lastAllow {
		t.Fatal("Allow = false, want true for kind=allow option")
	}
	if provider.lastOptionID != "yes_please" {
		t.Fatalf("OptionID = %q, want yes_please", provider.lastOptionID)
	}

	provider.called = false
	provider.lastAllow = false
	provider.lastOptionID = ""

	cachePermissionOptionsThroughFanout(t, sup, "rt_kind", events.Event{
		Event: "permission.request",
		Fields: map[string]any{
			"request_id": "req_kind",
			"options": []any{
				map[string]any{"optionId": "nope_please", "kind": "reject"},
				map[string]any{"optionId": "yes_please", "kind": "allow"},
			},
		},
	})
	sup.control.PreparePermissionClaim("rt_kind", "req_kind", control.PermissionResolverNoResolver, nil)

	if err := sup.permissions.answerPermission("rt_kind", "req_kind", "nope_please", ""); err != nil {
		t.Fatalf("answerPermission reject: %v", err)
	}
	if !provider.called {
		t.Fatal("AnswerPermission was not called")
	}
	if provider.lastAllow {
		t.Fatal("Allow = true, want false for kind=reject option")
	}
	if provider.lastOptionID != "nope_please" {
		t.Fatalf("OptionID = %q, want nope_please", provider.lastOptionID)
	}
}

func TestAnswerPermissionClearsCacheEntry(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:          "/tmp/test-answer-clear.sock",
		MaxRuntimes:            1,
		PermissionClaimTimeout: 5 * time.Second,
	})
	provider := &permRecordingProvider{}
	lcFixtureChild := &childRuntime{
		id:       "rt_clear",
		provider: provider,
		session:  runtime.Session{SessionID: "ses_clear"},
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, lcFixtureChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild)
	cachePermissionOptionsThroughFanout(t, sup, "rt_clear", events.Event{
		Event: "permission.request",
		Fields: map[string]any{
			"request_id": "req_clear",
			"options": []any{
				map[string]any{"optionId": "ok", "kind": "allow"},
			},
		},
	})
	sup.control.PreparePermissionClaim("rt_clear", "req_clear", control.PermissionResolverNoResolver, nil)

	if err := sup.permissions.answerPermission("rt_clear", "req_clear", "ok", ""); err != nil {
		t.Fatalf("answerPermission: %v", err)
	}
	sup.permissions.mu.Lock()
	_, cached := sup.permissions.permOptions["rt_clear:req_clear"]
	sup.permissions.mu.Unlock()
	if cached {
		t.Fatal("cache entry was not cleared after use")
	}
}

func TestAnswerPermissionDirectPublishesThroughCanonicalFanout(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-answer-direct-fanout.sock", MaxRuntimes: 1})
	provider := &permRecordingProvider{}
	sink := &metadataCaptureSink{}
	child := &childRuntime{
		id:          "rt_direct_fanout",
		label:       "direct",
		provider:    provider,
		session:     runtime.Session{SessionID: "ses_direct_fanout"},
		eventWriter: sink,
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
	}
	writer := &runtimeFanoutWriter{
		base:            sink,
		runtimeID:       child.id,
		child:           child,
		supervisor:      sup,
		control:         sup.control,
		metadata:        cli.NewEventMetadata(sup.runID, child.label, child.id),
		onPermissionReq: sup.permissions.cachePermissionOptions,
	}
	sup.setFanoutWriter(child, writer)
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	options := []any{map[string]any{"optionId": "allow", "kind": "allow"}}
	if !sup.control.PreparePermissionClaim(child.id, "req_direct_fanout", control.PermissionResolverNoResolver, options) {
		t.Fatal("PreparePermissionClaim returned false")
	}
	if err := writer.Write(events.Event{
		Event:     "permission.request",
		SessionID: child.session.SessionID,
		Fields: map[string]any{
			"request_id": "req_direct_fanout",
			"options":    options,
			"resolver":   "none",
		},
	}); err != nil {
		t.Fatalf("write permission.request: %v", err)
	}

	if err := sup.permissions.answerPermission(child.id, "req_direct_fanout", "allow", ""); err != nil {
		t.Fatalf("answerPermission: %v", err)
	}
	if len(sink.events) != 2 {
		t.Fatalf("durable events = %d, want request and response: %+v", len(sink.events), sink.events)
	}
	response := sink.events[1]
	if response.Event != "permission.response" {
		t.Fatalf("second event = %+v, want permission.response", response)
	}
	if got := response.Fields["source"]; got != "control" {
		t.Fatalf("permission.response source = %v, want control", got)
	}
	if got := response.Fields["runtime_id"]; got != child.id {
		t.Fatalf("permission.response runtime_id = %v, want %s", got, child.id)
	}
	if got := response.Fields["run_id"]; got != sup.runID {
		t.Fatalf("permission.response run_id = %v, want %s", got, sup.runID)
	}
	if seq, ok := events.Int64(response.Fields["seq"]); !ok || seq != 2 {
		t.Fatalf("permission.response seq = %v, want 2", response.Fields["seq"])
	}
	child.mu.Lock()
	pending := child.pendingPermission
	child.mu.Unlock()
	if pending {
		t.Fatal("pending permission remained true after canonical response")
	}
}

func TestFailedDirectResponseWriteKeepsReusedIDTombstone(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-answer-direct-write-failure.sock", MaxRuntimes: 1})
	defer func() { _ = sup.broker.Stop() }()
	provider := &permRecordingProvider{}
	sink := &failingResponseSink{fail: true}
	child := &childRuntime{
		id:          "rt_direct_write_failure",
		provider:    provider,
		session:     runtime.Session{SessionID: "ses_direct_write_failure"},
		eventWriter: sink,
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
	}
	writer := &runtimeFanoutWriter{base: sink, runtimeID: child.id, child: child, supervisor: sup, control: sup.control, metadata: cli.NewEventMetadata(sup.runID, "write-failure", child.id), onPermissionReq: sup.permissions.cachePermissionOptions}
	sup.setFanoutWriter(child, writer)
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)
	options := []any{map[string]any{"optionId": "allow", "kind": "allow"}}
	if !sup.control.PreparePermissionClaim(child.id, "reused", control.PermissionResolverNoResolver, options) {
		t.Fatal("old claim was not prepared")
	}
	if err := writer.Write(events.Event{Event: "permission.request", SessionID: child.session.SessionID, Fields: map[string]any{
		"request_id": "reused", "resolver": "none", "options": options,
	}}); err != nil {
		t.Fatalf("write permission.request: %v", err)
	}

	if err := sup.permissions.answerPermission(child.id, "reused", "allow", ""); err == nil || !strings.Contains(err.Error(), "intentional durable response failure") {
		t.Fatalf("answer error = %v, want durable response failure", err)
	}
	if state := sup.control.PermissionResolverState(child.id, "reused"); state != control.PermissionResolverNoResolver {
		t.Fatalf("claim state after failed publication = %v, want non-terminal no-resolver", state)
	}
	sup.permissions.mu.Lock()
	_, cached := sup.permissions.permOptions[child.id+":reused"]
	sup.permissions.mu.Unlock()
	if !cached {
		t.Fatal("failed publication removed the old permission options")
	}
	if sup.control.PreparePermissionClaim(child.id, "reused", control.PermissionResolverNoResolver, options) {
		t.Fatal("reused ID replaced a claim whose canonical response was not durable")
	}
}

func TestDirectPermissionResponseOrdersReusedRequestIDStatus(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-answer-direct-reuse-order.sock", MaxRuntimes: 1})
	provider := &blockingPermissionProvider{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	sink := &blockingResponseSink{
		responseStarted: make(chan struct{}),
		releaseResponse: make(chan struct{}),
	}
	child := &childRuntime{
		id:          "rt_direct_reuse_order",
		provider:    provider,
		session:     runtime.Session{SessionID: "ses_direct_reuse_order"},
		eventWriter: sink,
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
	}
	writer := &runtimeFanoutWriter{
		base:            sink,
		runtimeID:       child.id,
		child:           child,
		supervisor:      sup,
		control:         sup.control,
		metadata:        cli.NewEventMetadata(sup.runID, "reuse", child.id),
		onPermissionReq: sup.permissions.cachePermissionOptions,
	}
	sup.setFanoutWriter(child, writer)
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	oldOptions := []any{map[string]any{"optionId": "old", "kind": "allow"}}
	if !sup.control.PreparePermissionClaim(child.id, "reused", control.PermissionResolverNoResolver, oldOptions) {
		t.Fatal("old claim was not prepared")
	}
	if err := writer.Write(events.Event{Event: "permission.request", SessionID: child.session.SessionID, Fields: map[string]any{
		"request_id": "reused", "resolver": "none", "options": oldOptions,
	}}); err != nil {
		t.Fatalf("write old request: %v", err)
	}

	answerDone := make(chan error, 1)
	go func() { answerDone <- sup.permissions.answerPermission(child.id, "reused", "old", "") }()
	select {
	case <-provider.started:
	case <-time.After(time.Second):
		t.Fatal("direct provider call did not start")
	}
	deadline := time.Now().Add(time.Second)
	for sup.control.PermissionResolverState(child.id, "reused") != control.PermissionResolverDirectDelivery {
		if time.Now().After(deadline) {
			t.Fatal("claim did not enter direct-delivery state")
		}
		time.Sleep(time.Millisecond)
	}
	close(provider.release)

	select {
	case <-sink.responseStarted:
	case <-time.After(time.Second):
		t.Fatal("canonical response was not started")
	}

	newOptions := []any{map[string]any{"optionId": "new", "kind": "reject"}}
	if sup.control.PreparePermissionClaim(child.id, "reused", control.PermissionResolverNoResolver, newOptions) {
		t.Fatal("reused ID replaced the old claim before its response was durable")
	}

	close(sink.releaseResponse)
	select {
	case err := <-answerDone:
		if err != nil {
			t.Fatalf("old direct answer: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("old direct answer did not finish")
	}
	if !sup.control.PreparePermissionClaim(child.id, "reused", control.PermissionResolverNoResolver, newOptions) {
		t.Fatal("reused ID was not replaceable after the old response became durable")
	}
	if err := writer.Write(events.Event{Event: "permission.request", SessionID: child.session.SessionID, Fields: map[string]any{
		"request_id": "reused", "resolver": "none", "options": newOptions,
	}}); err != nil {
		t.Fatalf("new request write: %v", err)
	}

	child.mu.Lock()
	pending := child.pendingPermission
	child.mu.Unlock()
	if !pending {
		t.Fatal("old response cleared pending status for the reused new request")
	}
}

func TestCloseChildEventWriterIsIdempotent(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-writer-close-idempotent.sock", MaxRuntimes: 1})
	defer func() { _ = sup.broker.Stop() }()
	sink := &orderedCloseSink{}
	child := &childRuntime{eventWriter: sink}
	initializeTestLifecycle(t, child, testLifecycleOptions{class: directAttemptClass})
	sup.closeChildEventWriter(child)
	sup.closeChildEventWriter(child)
	if got := sink.recordedOrder(); fmt.Sprint(got) != fmt.Sprint([]string{"close"}) {
		t.Fatalf("writer close order = %v, want one close", got)
	}
}

func TestTerminationCancelsProviderBeforeJoiningContextIgnoringAnswer(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-answer-cancel-before-join.sock", MaxRuntimes: 1})
	defer func() { _ = sup.broker.Stop() }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	provider := &cancelUnblocksPermissionProvider{
		started:      make(chan struct{}),
		cancelCalled: make(chan struct{}),
	}
	sink := &orderedCloseSink{}
	child := &childRuntime{
		id:           "rt_cancel_before_join",
		lifecycleCtx: ctx,
		cancelFn:     cancel,
		done:         make(chan struct{}),
		promptCh:     make(chan struct{}, 1),
		eventWriter:  sink,
	}
	writer := &runtimeFanoutWriter{base: sink, runtimeID: child.id, child: child, supervisor: sup, control: sup.control, metadata: cli.NewEventMetadata(sup.runID, "cancel-before-join", child.id), onPermissionReq: sup.permissions.cachePermissionOptions}
	sup.setFanoutWriter(child, writer)
	lifecycle := sup.installChildProvider(child, provider, runtime.Session{SessionID: "ses_cancel_before_join"})
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)
	options := []any{map[string]any{"optionId": "allow", "kind": "allow"}}
	if !sup.prepareChildPermissionClaim(context.Background(), child, lifecycle, writer, lifecycle.sessionID, child.id, "req_cancel_before_join", control.PermissionResolverNoResolver, options) {
		t.Fatal("permission claim was not prepared")
	}
	if err := writer.Write(events.Event{Event: "permission.request", SessionID: lifecycle.sessionID, Fields: map[string]any{
		"request_id": "req_cancel_before_join", "resolver": "none", "options": options,
	}}); err != nil {
		t.Fatalf("write permission.request: %v", err)
	}

	answerDone := make(chan error, 1)
	go func() {
		answerDone <- sup.permissions.answerPermission(child.id, "req_cancel_before_join", "allow", "")
	}()
	select {
	case <-provider.started:
	case <-time.After(time.Second):
		t.Fatal("context-ignoring AnswerPermission did not start")
	}
	teardownDone := make(chan struct{})
	go func() {
		sup.beginChildShutdown(child)
		sup.closeChildEventWriter(child)
		close(teardownDone)
	}()
	select {
	case <-provider.cancelCalled:
	case <-time.After(time.Second):
		t.Fatal("provider Cancel was not called before the answer join")
	}
	select {
	case err := <-answerDone:
		if err != nil {
			t.Fatalf("answer after provider Cancel: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("AnswerPermission remained blocked after provider Cancel")
	}
	select {
	case <-teardownDone:
	case <-time.After(time.Second):
		t.Fatal("writer teardown deadlocked joining AnswerPermission")
	}
	want := []string{"permission.request", "permission.response", "close"}
	if got := sink.recordedOrder(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("durable order = %v, want %v", got, want)
	}
}

func TestNormalChildTeardownWaitsForAcceptedDirectResponse(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-answer-direct-teardown.sock", MaxRuntimes: 1})
	provider := &blockingPermissionProvider{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	sink := &orderedCloseSink{}
	child := &childRuntime{
		id:          "rt_direct_teardown",
		provider:    provider,
		session:     runtime.Session{SessionID: "ses_direct_teardown"},
		eventWriter: sink,
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
	}
	writer := &runtimeFanoutWriter{
		base:            sink,
		runtimeID:       child.id,
		child:           child,
		supervisor:      sup,
		control:         sup.control,
		metadata:        cli.NewEventMetadata(sup.runID, "teardown", child.id),
		onPermissionReq: sup.permissions.cachePermissionOptions,
	}
	sup.setFanoutWriter(child, writer)
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	options := []any{map[string]any{"optionId": "allow", "kind": "allow"}}
	if !sup.control.PreparePermissionClaim(child.id, "req_teardown", control.PermissionResolverNoResolver, options) {
		t.Fatal("permission claim was not prepared")
	}
	if err := writer.Write(events.Event{Event: "permission.request", SessionID: child.session.SessionID, Fields: map[string]any{
		"request_id": "req_teardown", "resolver": "none", "options": options,
	}}); err != nil {
		t.Fatalf("write permission request: %v", err)
	}

	answerDone := make(chan error, 1)
	go func() { answerDone <- sup.permissions.answerPermission(child.id, "req_teardown", "allow", "") }()
	<-provider.started

	teardownWaiting := make(chan struct{})
	var teardownOnce sync.Once
	sup.beforeChildWriterCloseWait = func() { teardownOnce.Do(func() { close(teardownWaiting) }) }
	closeDone := make(chan struct{})
	go func() {
		sup.closeChildEventWriter(child)
		close(closeDone)
	}()
	<-teardownWaiting
	close(provider.release)

	if err := <-answerDone; err != nil {
		t.Fatalf("accepted direct answer: %v", err)
	}
	<-closeDone
	want := []string{"permission.request", "permission.response", "close"}
	if got := sink.recordedOrder(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("durable order = %v, want %v", got, want)
	}
}

func TestCancellingLifecycleReleasesDirectAnswerAndWriterClose(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-answer-direct-cancel-teardown.sock", MaxRuntimes: 1})
	lifecycleCtx, cancelLifecycle := context.WithCancel(context.Background())
	defer cancelLifecycle()
	provider := &cancellablePermissionProvider{
		started:   make(chan struct{}),
		cancelled: make(chan struct{}),
	}
	sink := &orderedCloseSink{}
	child := &childRuntime{
		id:           "rt_direct_cancel_teardown",
		lifecycleCtx: lifecycleCtx,
		cancelFn:     cancelLifecycle,
		provider:     provider,
		session:      runtime.Session{SessionID: "ses_direct_cancel_teardown"},
		eventWriter:  sink,
		done:         make(chan struct{}),
		promptCh:     make(chan struct{}, 1),
	}
	writer := &runtimeFanoutWriter{
		base:            sink,
		runtimeID:       child.id,
		child:           child,
		supervisor:      sup,
		control:         sup.control,
		metadata:        cli.NewEventMetadata(sup.runID, "cancel-teardown", child.id),
		onPermissionReq: sup.permissions.cachePermissionOptions,
	}
	sup.setFanoutWriter(child, writer)
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	options := []any{map[string]any{"optionId": "allow", "kind": "allow"}}
	if !sup.control.PreparePermissionClaim(child.id, "req_cancel_teardown", control.PermissionResolverNoResolver, options) {
		t.Fatal("permission claim was not prepared")
	}
	if err := writer.Write(events.Event{Event: "permission.request", SessionID: child.session.SessionID, Fields: map[string]any{
		"request_id": "req_cancel_teardown", "resolver": "none", "options": options,
	}}); err != nil {
		t.Fatalf("write permission request: %v", err)
	}

	answerDone := make(chan error, 1)
	go func() { answerDone <- sup.permissions.answerPermission(child.id, "req_cancel_teardown", "allow", "") }()
	select {
	case <-provider.started:
	case <-time.After(time.Second):
		t.Fatal("direct provider call did not start")
	}
	child.writeMu.Lock()
	answers := child.directAnswers
	child.writeMu.Unlock()
	if answers != 1 {
		t.Fatalf("direct answers while provider blocks = %d, want 1", answers)
	}

	teardownWaiting := make(chan struct{})
	var teardownOnce sync.Once
	sup.beforeChildWriterCloseWait = func() { teardownOnce.Do(func() { close(teardownWaiting) }) }
	closeDone := make(chan struct{})
	go func() {
		sup.closeChildEventWriter(child)
		close(closeDone)
	}()
	select {
	case <-teardownWaiting:
	case <-time.After(time.Second):
		t.Fatal("writer teardown did not wait for the direct answer")
	}

	if err := sup.cancelRuntime(child.id); err != nil {
		t.Fatalf("cancelRuntime: %v", err)
	}
	select {
	case <-provider.cancelled:
	case <-time.After(time.Second):
		t.Fatal("provider did not receive lifecycle cancellation")
	}
	select {
	case err := <-answerDone:
		if err != context.Canceled {
			t.Fatalf("canceled direct answer error = %v, want %v", err, context.Canceled)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled direct answer did not complete")
	}
	select {
	case <-closeDone:
	case <-time.After(time.Second):
		t.Fatal("writer close remained blocked after direct answer cancellation")
	}

	child.writeMu.Lock()
	answers = child.directAnswers
	child.writeMu.Unlock()
	if answers != 0 {
		t.Fatalf("direct answers after cancellation = %d, want 0", answers)
	}
	want := []string{"permission.request", "close"}
	if got := sink.recordedOrder(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("durable order = %v, want %v", got, want)
	}
}

func TestShutdownWaitsForDirectPermissionTeardown(t *testing.T) {
	t.Parallel()
	provider := &shutdownBlockedDirectPermissionProvider{
		events:          make(chan events.Event, 1),
		answerStarted:   make(chan struct{}),
		answerCancelled: make(chan struct{}),
		releaseAnswer:   make(chan struct{}),
		closed:          make(chan struct{}),
	}
	sup := newTestSupervisor(t, Config{
		ControlSocket:   newStableSocketPath(t, "shutdown-direct-teardown"),
		MaxRuntimes:     1,
		ShutdownTimeout: 0,
	})
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		return provider, nil
	}

	spawn, err := sup.spawn(SpawnParams{
		Prompt:      "wait for permission",
		Dir:         t.TempDir(),
		AutoApprove: true, // requires_user_input below deliberately keeps this backend-owned.
	})
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}

	sup.controlMu.Lock()
	child := sup.runtimes[spawn.RuntimeID]
	sup.controlMu.Unlock()
	if child == nil {
		t.Fatal("spawned runtime was not registered")
	}

	deadline := time.After(5 * time.Second)
	for {
		sup.controlMu.Lock()
		sup.permissions.mu.Lock()
		_, cached := sup.permissions.permOptions[spawn.RuntimeID+":req_shutdown_direct"]
		sup.permissions.mu.Unlock()
		sup.controlMu.Unlock()
		if cached && sup.control.PermissionResolverState(spawn.RuntimeID, "req_shutdown_direct") == control.PermissionResolverNoResolver {
			break
		}
		select {
		case <-deadline:
			t.Fatal("spawned runtime never published its backend-owned permission")
		case <-time.After(time.Millisecond):
		}
	}

	answerDone := make(chan error, 1)
	go func() {
		answerDone <- sup.RuntimeAnswerPermission(spawn.RuntimeID, "req_shutdown_direct", "allow", "")
	}()
	select {
	case <-provider.answerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("direct AnswerPermission did not block")
	}

	writerCloseWaiting := make(chan struct{})
	releaseWriterClose := make(chan struct{})
	sup.beforeChildWriterCloseWait = func() {
		close(writerCloseWaiting)
		<-releaseWriterClose
	}
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- sup.Shutdown("graceful") }()

	select {
	case <-writerCloseWaiting:
	case <-time.After(5 * time.Second):
		t.Fatal("direct teardown never reached event-writer wait")
	}
	select {
	case <-provider.answerCancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not cancel the direct AnswerPermission lifecycle")
	}
	select {
	case <-child.done:
		t.Fatal("child completion was published before direct teardown finished")
	default:
	}
	select {
	case err := <-shutdownDone:
		t.Fatalf("Shutdown returned before child teardown completed: %v", err)
	default:
	}

	close(releaseWriterClose)
	close(provider.releaseAnswer)
	select {
	case err := <-answerDone:
		if err != context.Canceled {
			t.Fatalf("direct AnswerPermission error = %v, want %v", err, context.Canceled)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("direct AnswerPermission did not finish after lifecycle cancellation")
	}
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return after direct teardown completed")
	}
	select {
	case <-provider.closed:
	default:
		t.Fatal("provider was not closed before shutdown returned")
	}
	sup.controlMu.Lock()
	sup.permissions.mu.Lock()
	_, cached := sup.permissions.permOptions[spawn.RuntimeID+":req_shutdown_direct"]
	sup.permissions.mu.Unlock()
	sup.controlMu.Unlock()
	if cached {
		t.Fatal("permission options were not cleared before shutdown returned")
	}
	sup.permissions.mu.Lock()
	_, providerBound := sup.permissions.permissionProviders[spawn.RuntimeID+":req_shutdown_direct"]
	sup.permissions.mu.Unlock()
	if providerBound {
		t.Fatal("permission provider binding was not cleared before shutdown returned")
	}
}

func TestChildModesDrainAcceptedDirectAnswerBeforeProviderClose(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"direct", "loop", "team"} {
		t.Run(mode, func(t *testing.T) {
			assertChildModeDrainsAcceptedDirectAnswer(t, mode)
		})
	}
}

func assertChildModeDrainsAcceptedDirectAnswer(t *testing.T, mode string) {
	t.Helper()
	sup := newTestSupervisor(t, Config{
		ControlSocket: newStableSocketPath(t, mode+"-provider-drain"),
		MaxRuntimes:   1,
	})
	defer func() { _ = sup.broker.Stop() }()
	provider := newDrainingPermissionProvider("ses_" + mode + "_provider_drain")
	sink := &orderedCloseSink{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	child := &childRuntime{
		id:           "rt_" + mode + "_provider_drain",
		lifecycleCtx: ctx,
		cancelFn:     cancel,
		done:         make(chan struct{}),
		promptCh:     make(chan struct{}, 1),
		eventWriter:  sink,
		autoApprove:  true,
	}
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) { return provider, nil }

	teardownWaiting := make(chan struct{})
	var teardownOnce sync.Once
	if mode == "direct" {
		sup.beforeChildWriterCloseWait = func() { teardownOnce.Do(func() { close(teardownWaiting) }) }
		sup.installChildProvider(child, provider, runtime.Session{SessionID: provider.sessionID})
		registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
		go sup.runChild(ctx, child, "ask", 0, 0)
	} else {
		sup.beforeChildProviderCloseWait = func() { teardownOnce.Do(func() { close(teardownWaiting) }) }
		if mode == "loop" {
			registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
			go sup.runLoopChild(ctx, child, &looprunner.LoopConfig{
				MaxIterations: 1,
				Pre:           []phaseconfig.Phase{{Name: "ask", Prompt: "ask"}},
			}, 0, 0, "", "", "", "", "", "test")
		} else {
			registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
			go sup.runTeamChild(ctx, child, &teamrunner.TeamConfig{
				Team: []phaseconfig.Phase{{Name: "ask", Prompt: "ask"}},
			}, 0, 0, "", "", "", "", "", "test")
		}
	}

	select {
	case <-provider.requestSent:
	case <-time.After(5 * time.Second):
		t.Fatal("provider did not emit permission request")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		sup.controlMu.Lock()
		sup.permissions.mu.Lock()
		_, cached := sup.permissions.permOptions[child.id+":"+provider.requestID]
		sup.permissions.mu.Unlock()
		sup.controlMu.Unlock()
		if cached && sup.control.PermissionResolverState(child.id, provider.requestID) == control.PermissionResolverNoResolver {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("permission request did not reach direct-delivery state")
		}
		time.Sleep(time.Millisecond)
	}

	answerDone := make(chan error, 1)
	go func() { answerDone <- sup.permissions.answerPermission(child.id, provider.requestID, "allow", "") }()
	select {
	case <-provider.answerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("direct permission answer did not start")
	}
	child.mu.Lock()
	providerLifecycle := child.providerLifecycle
	child.mu.Unlock()
	if providerLifecycle == nil {
		t.Fatal("accepted answer had no provider lifecycle reservation")
	}

	if mode == "direct" {
		if err := sup.cancelRuntime(child.id); err != nil {
			t.Fatalf("cancelRuntime: %v", err)
		}
	} else {
		close(provider.finishPrompt)
	}
	select {
	case <-teardownWaiting:
	case <-time.After(5 * time.Second):
		t.Fatal("provider teardown did not wait for accepted direct answer")
	}
	select {
	case <-provider.closed:
		t.Fatal("provider closed before accepted direct answer drained")
	default:
	}
	reservationID := "req_reservation_after_close_" + mode
	if sup.prepareChildPermissionClaim(context.Background(), child, providerLifecycle, sup.fanoutWriterLocked(child), provider.sessionID, child.id, reservationID, control.PermissionResolverNoResolver, nil) {
		t.Fatal("permission reservation was admitted after provider shutdown started")
	}
	if state := sup.control.PermissionResolverState(child.id, reservationID); state != control.PermissionResolverUnknown {
		t.Fatalf("rejected reservation state = %v, want unknown", state)
	}

	lateID := "req_late_" + mode
	lateOptions := []any{map[string]any{"optionId": "allow", "kind": "allow"}}
	sup.permissions.cachePermissionOptions(child.id, lateID, lateOptions)
	if !sup.control.PreparePermissionClaim(child.id, lateID, control.PermissionResolverNoResolver, lateOptions) {
		t.Fatal("could not seed late direct claim")
	}
	if err := sup.permissions.answerPermission(child.id, lateID, "allow", ""); err == nil || !strings.Contains(err.Error(), "closing") {
		t.Fatalf("late answer error = %v, want provider-closing rejection", err)
	}
	if got := provider.answerCallCount(); got != 1 {
		t.Fatalf("provider answer calls after late rejection = %d, want 1", got)
	}

	close(provider.releaseAnswer)
	select {
	case err := <-answerDone:
		if err != nil {
			t.Fatalf("accepted direct answer: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("accepted direct answer did not finish")
	}
	select {
	case <-provider.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("provider did not close after accepted direct answer drained")
	}
	waitForStableDone(t, child)

	order := sink.recordedOrder()
	responses := 0
	for _, event := range order {
		if event == "permission.response" {
			responses++
		}
	}
	if responses != 1 {
		t.Fatalf("durable permission responses = %d, want 1; order=%v", responses, order)
	}
}

func TestProviderCloseWaitsForAdmittedPermissionReservation(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-provider-reservation-drain.sock", MaxRuntimes: 1})
	defer func() { _ = sup.broker.Stop() }()
	provider := newDrainingPermissionProvider("ses_reservation_drain")
	child := &childRuntime{id: "rt_reservation_drain", done: make(chan struct{}), eventWriter: stableTestSink{}}
	writer := &runtimeFanoutWriter{base: child.eventWriter, runtimeID: child.id, child: child, supervisor: sup, control: sup.control}
	sup.setFanoutWriter(child, writer)
	lifecycle := sup.installChildProvider(child, provider, runtime.Session{SessionID: provider.sessionID})

	const requestID = "req_reused_reservation"
	if !sup.control.PreparePermissionClaim(child.id, requestID, control.PermissionResolverNoResolver, nil) {
		t.Fatal("old direct claim was not prepared")
	}
	if got := sup.control.DeliverPendingPermission(child.id, requestID, "old", ""); got != control.PermissionAnswerNoResolver {
		t.Fatalf("old direct delivery = %v, want no-resolver", got)
	}

	prepared := make(chan bool, 1)
	go func() {
		prepared <- sup.prepareChildPermissionClaim(context.Background(), child, lifecycle, writer, provider.sessionID, child.id, requestID, control.PermissionResolverNoResolver, nil)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		child.writeMu.Lock()
		reservations := lifecycle.permissionReservations
		child.writeMu.Unlock()
		if reservations == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("replacement claim never acquired its lifecycle reservation")
		}
		time.Sleep(time.Millisecond)
	}

	closeWaiting := make(chan struct{})
	sup.beforeChildProviderCloseWait = func() { close(closeWaiting) }
	closeDone := make(chan struct{})
	go func() {
		sup.closeChildProvider(child, lifecycle)
		close(closeDone)
	}()
	select {
	case <-closeWaiting:
	case <-time.After(5 * time.Second):
		t.Fatal("provider close did not wait for admitted claim reservation")
	}
	select {
	case <-provider.closed:
		t.Fatal("provider closed before admitted claim registration completed")
	default:
	}

	if !sup.control.MarkPermissionClaimResolved(child.id, requestID, "test", "", "") {
		t.Fatal("old direct claim was not released")
	}
	select {
	case ok := <-prepared:
		if !ok {
			t.Fatal("claim admitted before close boundary was rejected")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("admitted claim reservation did not finish")
	}
	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("provider close did not finish after claim registration")
	}
	select {
	case <-provider.closed:
	default:
		t.Fatal("provider was not closed after admitted reservation drained")
	}
}

func TestConcurrentTeamStreamsUseProviderAndWriterGenerationThatReservedClaim(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-answer-provider-generation.sock", MaxRuntimes: 1})
	defer func() { _ = sup.broker.Stop() }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	oldProvider := &permRecordingProvider{}
	newProvider := &permRecordingProvider{}
	oldSink := &metadataCaptureSink{}
	newSink := &metadataCaptureSink{}
	child := &childRuntime{
		id:           "rt_provider_generation",
		lifecycleCtx: ctx,
		cancelFn:     cancel,
		done:         make(chan struct{}),
		promptCh:     make(chan struct{}, 1),
		eventWriter:  oldSink,
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)
	oldWriter := &runtimeFanoutWriter{base: oldSink, runtimeID: child.id, child: child, supervisor: sup, control: sup.control, metadata: cli.NewEventMetadata(sup.runID, "old-team-member", child.id)}
	newWriter := &runtimeFanoutWriter{base: newSink, runtimeID: child.id, child: child, supervisor: sup, control: sup.control, metadata: cli.NewEventMetadata(sup.runID, "new-team-member", child.id)}
	oldLifecycle := sup.installChildProvider(child, oldProvider, runtime.Session{SessionID: "ses_old_generation"})

	const requestID = "req_old_generation"
	options := []any{map[string]any{"optionId": "allow", "kind": "allow"}}
	if !sup.prepareChildPermissionClaim(context.Background(), child, oldLifecycle, oldWriter, "ses_old_generation", child.id, requestID, control.PermissionResolverNoResolver, options) {
		t.Fatal("old team stream did not reserve claim")
	}
	// A concurrent team member becomes the mutable current generation before
	// the older stream's answer completes.
	sup.installChildProvider(child, newProvider, runtime.Session{SessionID: "ses_new_generation"})
	sup.setFanoutWriter(child, newWriter)
	sup.permissions.cachePermissionOptions(child.id, requestID, options)
	if err := sup.permissions.answerPermission(child.id, requestID, "allow", ""); err != nil {
		t.Fatalf("answerPermission: %v", err)
	}
	if !oldProvider.called {
		t.Fatal("claim answer did not reach its reserving provider generation")
	}
	if newProvider.called {
		t.Fatal("claim answer was misrouted to the current newer provider generation")
	}
	if len(oldSink.events) != 1 || oldSink.events[0].Event != "permission.response" {
		t.Fatalf("old stream events = %+v, want its permission.response", oldSink.events)
	}
	if len(newSink.events) != 0 {
		t.Fatalf("new stream received old generation response: %+v", newSink.events)
	}
}

func TestAnswerPermissionNoResolverAllowsOnlyOneConcurrentProviderCall(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:          "/tmp/test-answer-direct-concurrent.sock",
		MaxRuntimes:            1,
		PermissionClaimTimeout: 5 * time.Second,
	})
	provider := &blockingPermissionProvider{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	var releaseOnce sync.Once
	releaseProvider := func() { releaseOnce.Do(func() { close(provider.release) }) }
	t.Cleanup(releaseProvider)
	lcFixtureChild := &childRuntime{
		id:       "rt_direct",
		provider: provider,
		session:  runtime.Session{SessionID: "ses_direct"},
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, lcFixtureChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild)
	cachePermissionOptionsThroughFanout(t, sup, "rt_direct", events.Event{
		Event: "permission.request",
		Fields: map[string]any{
			"request_id": "req_direct",
			"options": []any{
				map[string]any{"optionId": "allow_it", "kind": "allow"},
			},
		},
	})
	if !sup.control.PreparePermissionClaim("rt_direct", "req_direct", control.PermissionResolverNoResolver, nil) {
		t.Fatal("PreparePermissionClaim returned false")
	}

	firstErr := make(chan error, 1)
	go func() {
		firstErr <- sup.permissions.answerPermission("rt_direct", "req_direct", "allow_it", "")
	}()
	select {
	case <-provider.started:
	case <-time.After(time.Second):
		t.Fatal("provider call did not start")
	}

	secondErrCh := make(chan error, 1)
	go func() {
		secondErrCh <- sup.permissions.answerPermission("rt_direct", "req_direct", "allow_it", "")
	}()
	var secondErr error
	select {
	case secondErr = <-secondErrCh:
	case <-time.After(time.Second):
		t.Fatal("duplicate answerPermission did not complete")
	}
	if secondErr == nil {
		t.Fatal("concurrent duplicate answer unexpectedly succeeded")
	}
	if got := provider.callCount(); got != 1 {
		t.Fatalf("provider calls before release = %d, want 1", got)
	}

	releaseProvider()
	select {
	case err := <-firstErr:
		if err != nil {
			t.Fatalf("first answerPermission: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("first answerPermission did not complete")
	}
	if got := provider.callCount(); got != 1 {
		t.Fatalf("provider calls = %d, want 1", got)
	}
	if state := sup.control.PermissionResolverState("rt_direct", "req_direct"); state != control.PermissionResolverResolved {
		t.Fatalf("resolver state after success = %v, want resolved", state)
	}
	sup.permissions.mu.Lock()
	_, cached := sup.permissions.permOptions["rt_direct:req_direct"]
	sup.permissions.mu.Unlock()
	if cached {
		t.Fatal("cache entry was not cleared after direct delivery")
	}
	if err := sup.permissions.answerPermission("rt_direct", "req_direct", "allow_it", ""); err != nil {
		t.Fatalf("matching repeat after direct resolution: %v", err)
	}
	if err := sup.permissions.answerPermission("rt_direct", "req_direct", "stale", ""); err == nil {
		t.Fatal("conflicting repeat after direct resolution unexpectedly succeeded")
	} else if err.Error() != "permission request already resolved" {
		t.Fatalf("conflicting repeat error = %q, want 'permission request already resolved'", err.Error())
	}
}

func TestAnswerPermissionAlreadyResolvedWithoutOptionsComparesRepeat(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-answer-resolved.sock", MaxRuntimes: 1})
	provider := &permRecordingProvider{}
	lcFixtureChild := &childRuntime{
		id:       "rt_resolved",
		provider: provider,
		session:  runtime.Session{SessionID: "ses_resolved"},
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, lcFixtureChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild)
	if !sup.control.PreparePermissionClaim("rt_resolved", "req_resolved", control.PermissionResolverAutomatic, nil) {
		t.Fatal("PreparePermissionClaim returned false")
	}
	if !sup.control.MarkPermissionClaimResolved("rt_resolved", "req_resolved", "avenor", "allow", "") {
		t.Fatal("MarkPermissionClaimResolved returned false")
	}
	if err := sup.permissions.answerPermission("rt_resolved", "req_resolved", "allow", ""); err != nil {
		t.Fatalf("matching repeat after resolution: %v", err)
	}
	if err := sup.permissions.answerPermission("rt_resolved", "req_resolved", "allow", "different"); err == nil {
		t.Fatal("same option with different message unexpectedly succeeded")
	} else if err.Error() != "permission request already resolved" {
		t.Fatalf("mismatch error = %q, want 'permission request already resolved'", err.Error())
	}
	if err := sup.permissions.answerPermission("rt_resolved", "req_resolved", "stale", ""); err == nil {
		t.Fatal("conflicting repeat after resolution unexpectedly succeeded")
	}
	if provider.called {
		t.Fatal("repeat answer invoked provider")
	}
}

func TestAnswerPermissionNoResolverRetriesAfterProviderError(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:          "/tmp/test-answer-direct-retry.sock",
		MaxRuntimes:            1,
		PermissionClaimTimeout: 5 * time.Second,
	})
	provider := &retryPermissionProvider{}
	lcFixtureChild := &childRuntime{
		id:       "rt_retry",
		provider: provider,
		session:  runtime.Session{SessionID: "ses_retry"},
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, lcFixtureChild, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, lcFixtureChild)
	cachePermissionOptionsThroughFanout(t, sup, "rt_retry", events.Event{
		Event: "permission.request",
		Fields: map[string]any{
			"request_id": "req_retry",
			"options": []any{
				map[string]any{"optionId": "allow_it", "kind": "allow"},
			},
		},
	})
	if !sup.control.PreparePermissionClaim("rt_retry", "req_retry", control.PermissionResolverNoResolver, nil) {
		t.Fatal("PreparePermissionClaim returned false")
	}

	if err := sup.permissions.answerPermission("rt_retry", "req_retry", "allow_it", ""); err == nil {
		t.Fatal("first answerPermission unexpectedly succeeded")
	}
	if state := sup.control.PermissionResolverState("rt_retry", "req_retry"); state != control.PermissionResolverNoResolver {
		t.Fatalf("resolver state after failure = %v, want no-resolver", state)
	}
	sup.permissions.mu.Lock()
	_, cached := sup.permissions.permOptions["rt_retry:req_retry"]
	sup.permissions.mu.Unlock()
	if !cached {
		t.Fatal("cache entry was removed after failed provider delivery")
	}

	if err := sup.permissions.answerPermission("rt_retry", "req_retry", "allow_it", ""); err != nil {
		t.Fatalf("retry answerPermission: %v", err)
	}
	if state := sup.control.PermissionResolverState("rt_retry", "req_retry"); state != control.PermissionResolverResolved {
		t.Fatalf("resolver state after retry = %v, want resolved", state)
	}
	sup.permissions.mu.Lock()
	_, cached = sup.permissions.permOptions["rt_retry:req_retry"]
	sup.permissions.mu.Unlock()
	if cached {
		t.Fatal("cache entry was not removed after successful retry")
	}
}

// holdDirectCleanup installs the directCleanupPost test seam and runs one
// delivered direct answer's cleanup on its own goroutine. It returns once the
// hook is reached and the router lock is free, which it asserts because the
// hook runs with only the control envelope held. release ends the hook's
// window; cleanupDone closes when the cleanup returns.
func holdDirectCleanup(t *testing.T, sup *Supervisor, runtimeID, requestID, optionID string) (release func(), cleanupDone <-chan struct{}) {
	t.Helper()
	cleanupReached := make(chan struct{})
	releaseCleanup := make(chan struct{})
	var reachedOnce, releaseOnce sync.Once
	release = func() { releaseOnce.Do(func() { close(releaseCleanup) }) }
	t.Cleanup(release)
	sup.testHooks.directCleanupPost = func() {
		reachedOnce.Do(func() { close(cleanupReached) })
		<-releaseCleanup
	}
	done := make(chan struct{})
	go func() {
		sup.permissions.cleanupDirectPermission(runtimeID, requestID, optionID, "")
		close(done)
	}()
	select {
	case <-cleanupReached:
	case <-time.After(time.Second):
		t.Fatal("production cleanup did not reach claim release")
	}

	muFree := make(chan struct{})
	go func() {
		sup.permissions.mu.Lock()
		sup.permissions.mu.Unlock()
		close(muFree)
	}()
	select {
	case <-muFree:
	case <-time.After(time.Second):
		t.Fatal("router lock stayed held inside the cleanup window")
	}
	return release, done
}

func TestDirectPermissionCleanupBlocksReuseUntilOldOptionsAreDeleted(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-answer-cleanup-order.sock",
		MaxRuntimes:   1,
	})
	const key = "rt_reuse:req_reuse"
	sup.permissions.mu.Lock()
	sup.permissions.permOptions[key] = []any{
		map[string]any{"optionId": "old", "kind": "allow"},
	}
	sup.permissions.mu.Unlock()
	if !sup.control.PreparePermissionClaim("rt_reuse", "req_reuse", control.PermissionResolverNoResolver, nil) {
		t.Fatal("PreparePermissionClaim returned false")
	}
	if got := sup.control.DeliverPendingPermission("rt_reuse", "req_reuse", "old", ""); got != control.PermissionAnswerNoResolver {
		t.Fatalf("direct delivery = %v, want no-resolver", got)
	}

	release, cleanupDone := holdDirectCleanup(t, sup, "rt_reuse", "req_reuse", "old")

	replacementAttempt := make(chan bool, 1)
	go func() {
		prepared := sup.control.PreparePermissionClaim("rt_reuse", "req_reuse", control.PermissionResolverNoResolver, nil)
		if prepared {
			sup.permissions.cachePermissionOptions("rt_reuse", "req_reuse", []any{
				map[string]any{"optionId": "new", "kind": "reject"},
			})
		}
		replacementAttempt <- prepared
	}()
	select {
	case prepared := <-replacementAttempt:
		if prepared {
			t.Fatal("replacement prepared while production cleanup retained the old claim")
		}
	case <-time.After(time.Second):
		t.Fatal("replacement attempt blocked during cleanup")
	}
	release()
	select {
	case <-cleanupDone:
	case <-time.After(time.Second):
		t.Fatal("production cleanup did not complete")
	}

	if !sup.control.PreparePermissionClaim("rt_reuse", "req_reuse", control.PermissionResolverNoResolver, nil) {
		t.Fatal("replacement could not prepare after old cleanup")
	}
	replacement := []any{
		map[string]any{"optionId": "new", "kind": "reject"},
	}
	sup.permissions.cachePermissionOptions("rt_reuse", "req_reuse", replacement)
	sup.permissions.mu.Lock()
	got := sup.permissions.permOptions[key]
	sup.permissions.mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("replacement options = %+v, want one intact entry", got)
	} else if option, _ := got[0].(map[string]any); option["optionId"] != "new" {
		t.Fatalf("replacement options were overwritten: %+v", got)
	}
}

func TestAnswerPermissionOptionReadWaitsForDirectCleanupEnvelope(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket:          "/tmp/test-answer-options-envelope.sock",
		MaxRuntimes:            1,
		PermissionClaimTimeout: 5 * time.Second,
	})
	provider := &permRecordingProvider{}
	child := &childRuntime{
		id:       "rt_envelope",
		provider: provider,
		session:  runtime.Session{SessionID: "ses_envelope"},
		done:     make(chan struct{}),
		promptCh: make(chan struct{}, 1),
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)
	cachePermissionOptionsThroughFanout(t, sup, child.id, events.Event{
		Event: "permission.request",
		Fields: map[string]any{
			"request_id": "req_envelope",
			"options": []any{
				map[string]any{"optionId": "allow_it", "kind": "allow"},
			},
		},
	})
	if !sup.control.PreparePermissionClaim(child.id, "req_envelope", control.PermissionResolverNoResolver, nil) {
		t.Fatal("PreparePermissionClaim returned false")
	}
	if got := sup.control.DeliverPendingPermission(child.id, "req_envelope", "allow_it", ""); got != control.PermissionAnswerNoResolver {
		t.Fatalf("direct delivery = %v, want no-resolver", got)
	}

	release, cleanupDone := holdDirectCleanup(t, sup, child.id, "req_envelope", "allow_it")

	// The option read shares the cleanup's control envelope, so it cannot see
	// the removed options before the claim is marked resolved, and an identical
	// repeat answer submitted in that window resolves against that claim
	// instead of reporting a missing request.
	optionsRead := make(chan []any, 1)
	go func() { optionsRead <- sup.permissions.cachedOptions(child.id, "req_envelope") }()
	repeatAnswer := make(chan error, 1)
	go func() { repeatAnswer <- sup.permissions.answerPermission(child.id, "req_envelope", "allow_it", "") }()
	select {
	case <-optionsRead:
		t.Fatal("option read completed while direct cleanup held its envelope")
	case err := <-repeatAnswer:
		t.Fatalf("repeat answer across direct cleanup = %v, want it blocked until cleanup completes", err)
	case <-time.After(100 * time.Millisecond):
	}

	release()
	select {
	case <-cleanupDone:
	case <-time.After(time.Second):
		t.Fatal("production cleanup did not complete")
	}
	select {
	case options := <-optionsRead:
		if options != nil {
			t.Fatalf("option read after cleanup = %+v, want no cached options", options)
		}
	case <-time.After(time.Second):
		t.Fatal("option read did not complete after cleanup")
	}
	select {
	case err := <-repeatAnswer:
		if err != nil {
			t.Fatalf("repeat answer across direct cleanup: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("repeat answer did not complete after cleanup")
	}
	if provider.called {
		t.Fatal("repeat answer invoked the provider instead of the resolved claim")
	}
}

func TestReleasePermissionDeciderReleasesEachLabelOnce(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-decider-release-once.sock",
		MaxRuntimes:   1,
	})
	labels := make([]string, 0, maxConcurrentPermissionDeciders)
	for i := 0; i < maxConcurrentPermissionDeciders; i++ {
		label := permdecLabelPrefix + fmt.Sprintf("rt_cap:req_cap_%d", i)
		if !sup.permissions.acquirePermissionDeciderSlot(label) {
			t.Fatalf("decider slot %d refused below the cap of %d", i, maxConcurrentPermissionDeciders)
		}
		labels = append(labels, label)
	}
	if sup.permissions.acquirePermissionDeciderSlot(permdecLabelPrefix + "rt_cap:req_over_cap") {
		t.Fatal("decider slot acquired above the cap")
	}

	sup.permissions.blockPermissionRequestForRetry("rt_cap", "req_blocked")
	sup.permissions.releasePermissionDecider(labels[0])
	sup.permissions.mu.Lock()
	active := sup.permissions.permDeciderActive
	_, stillBlocked := sup.permissions.permDeciderBlocked["rt_cap\x00req_blocked"]
	sup.permissions.mu.Unlock()
	if active != maxConcurrentPermissionDeciders-1 {
		t.Fatalf("active deciders after one release = %d, want %d", active, maxConcurrentPermissionDeciders-1)
	}
	if stillBlocked {
		t.Fatal("release did not re-route the request blocked at the cap")
	}

	sup.permissions.blockPermissionRequestForRetry("rt_cap", "req_blocked")
	sup.permissions.releasePermissionDecider(labels[0])
	sup.permissions.mu.Lock()
	active = sup.permissions.permDeciderActive
	_, reBlocked := sup.permissions.permDeciderBlocked["rt_cap\x00req_blocked"]
	_, reHeld := sup.permissions.permDeciderSlots[labels[0]]
	sup.permissions.mu.Unlock()
	if active != maxConcurrentPermissionDeciders-1 {
		t.Fatalf("active deciders after repeated release = %d, want %d", active, maxConcurrentPermissionDeciders-1)
	}
	if !reBlocked {
		t.Fatal("repeated release re-routed a request blocked after the slot was freed")
	}
	if reHeld {
		t.Fatal("repeated release handed the freed decider label back a slot")
	}
}

func TestChildQuestionTimeoutStartupDiagnostic(t *testing.T) {
	t.Parallel()
	// The default (120s) is applied when the config leaves the field unset,
	// and the passthrough keeps an explicit value intact.
	defaulted := newTestSupervisor(t, Config{
		ControlSocket: newStableSocketPath(t, "cqt-default"),
		MaxRuntimes:   1,
	})
	if defaulted.childQuestionTimeout != 120*time.Second || !defaulted.childQuestionTimeoutDefaulted {
		t.Fatalf("childQuestionTimeout = %s defaulted = %v, want 2m0s defaulted",
			defaulted.childQuestionTimeout, defaulted.childQuestionTimeoutDefaulted)
	}
	explicit := newTestSupervisor(t, Config{
		ControlSocket:        newStableSocketPath(t, "cqt-explicit"),
		MaxRuntimes:          1,
		ChildQuestionTimeout: 5 * time.Second,
	})
	if explicit.childQuestionTimeout != 5*time.Second || explicit.childQuestionTimeoutDefaulted {
		t.Fatalf("childQuestionTimeout = %s defaulted = %v, want 5s not defaulted",
			explicit.childQuestionTimeout, explicit.childQuestionTimeoutDefaulted)
	}

	// Run() reports the effective value with its source. The control socket
	// path is unwritable, so Run returns immediately after the diagnostic.
	tmpDir := newStableSocketTestDir(t, "cqt-log")
	parentFile := filepath.Join(tmpDir, "not-a-dir")
	if err := os.WriteFile(parentFile, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	sup := newTestSupervisor(t, Config{
		ControlSocket: filepath.Join(parentFile, "test.sock"),
		MaxRuntimes:   1,
		Stderr:        writer,
	})
	code := sup.Run()
	_ = writer.Close()
	if code != 1 {
		t.Fatalf("Run() = %d, want 1", code)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read stderr: %v", err)
	}
	if got := string(data); !strings.Contains(got, "child question timeout 2m0s (default)") {
		t.Fatalf("stderr = %q, want the default child question timeout diagnostic", got)
	}

	// An explicit config renders as "configured": a defect that mislabels
	// the source (inverted selection, hardcoded string) must fail here.
	reader2, writer2, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader2.Close() }()
	sup = newTestSupervisor(t, Config{
		ControlSocket:        filepath.Join(parentFile, "explicit.sock"),
		MaxRuntimes:          1,
		ChildQuestionTimeout: 5 * time.Second,
		Stderr:               writer2,
	})
	if code := sup.Run(); code != 1 {
		t.Fatalf("Run() = %d, want 1", code)
	}
	_ = writer2.Close()
	data2, err := io.ReadAll(reader2)
	if err != nil {
		t.Fatalf("read stderr: %v", err)
	}
	if got := string(data2); !strings.Contains(got, "child question timeout 5s (configured)") {
		t.Fatalf("stderr = %q, want the configured child question timeout diagnostic", got)
	}
}

func TestTombstoneOnStartFailed(t *testing.T) {
	t.Parallel()
	tmpDir := newStableSocketTestDir(t, "startfail")
	parentFile := filepath.Join(tmpDir, "not-a-dir")
	if err := os.WriteFile(parentFile, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	socketPath := filepath.Join(parentFile, "test.sock")
	tombstonePath := filepath.Join(tmpDir, "startfail.dead")

	sup := newTestSupervisor(t, Config{
		ControlSocket: socketPath,
		TombstoneFile: tombstonePath,
		MaxRuntimes:   1,
	})

	code := sup.Run()
	if code != 1 {
		t.Fatalf("Run() = %d, want 1", code)
	}

	data, err := os.ReadFile(tombstonePath)
	if err != nil {
		t.Fatalf("tombstone not written: %v", err)
	}
	content := string(data)
	if !strings.Contains(content, "reason=start_failed") {
		t.Fatalf("tombstone = %q, want reason=start_failed", content)
	}
	if !strings.Contains(content, "STOPPED ") {
		t.Fatalf("tombstone = %q, missing STOPPED prefix", content)
	}
}

func TestTombstoneOnGracefulShutdown(t *testing.T) {
	t.Parallel()
	socketPath := newStableSocketPath(t, "shutdown")
	tombstonePath := socketPath + ".dead"

	sup := newTestSupervisor(t, Config{
		ControlSocket:   socketPath,
		TombstoneFile:   tombstonePath,
		MaxRuntimes:     1,
		ShutdownTimeout: time.Second,
	})

	done := startStableRun(t, sup, socketPath)

	// Trigger graceful shutdown.
	sup.Shutdown("graceful")

	var code int
	select {
	case code = <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not return after shutdown")
	}
	if code != 0 {
		t.Fatalf("Run() = %d, want 0", code)
	}

	data, err := os.ReadFile(tombstonePath)
	if err != nil {
		t.Fatalf("tombstone not written: %v", err)
	}
	content := string(data)
	if !strings.Contains(content, "reason=shutdown") {
		t.Fatalf("tombstone = %q, want reason=shutdown", content)
	}
}

// TestIdleCheckWindowStartsAtLastRuntimeActivity proves the idle timer fires at
// the end of the window that started with the last runtime activity, not one
// full timeout after the loop notices: with activity 200ms ago and a 400ms
// timeout, the end lands about 200ms out, neither immediately nor a further
// 400ms away.
func TestIdleCheckWindowStartsAtLastRuntimeActivity(t *testing.T) {
	t.Parallel()
	const idleTimeout = 400 * time.Millisecond
	idleCh := idleCheck(idleTimeout, 0, time.Now().Add(-200*time.Millisecond))
	if idleCh == nil {
		t.Fatal("idleCheck disarmed the timer with no live runtime")
	}
	start := time.Now()
	select {
	case <-idleCh:
	case <-time.After(3 * idleTimeout):
		t.Fatal("idle timer never fired")
	}
	// A window measured from now instead would end about 400ms out; the upper
	// bound sits just below that so scheduler delay cannot fail the test alone.
	if elapsed := time.Since(start); elapsed < 100*time.Millisecond || elapsed >= idleTimeout-25*time.Millisecond {
		t.Fatalf("idle timer fired after %v, want about %v: the window starts at the last activity", elapsed, idleTimeout/2)
	}
}

func TestTombstoneOnIdleTimeout(t *testing.T) {
	t.Parallel()
	socketPath := newStableSocketPath(t, "idle")
	tombstonePath := socketPath + ".dead"

	sup := newTestSupervisor(t, Config{
		ControlSocket: socketPath,
		TombstoneFile: tombstonePath,
		MaxRuntimes:   1,
		IdleTimeout:   200 * time.Millisecond,
	})

	done := startStableRun(t, sup, socketPath)
	awaitIdleRunExit(t, done, tombstonePath, 2*time.Second)
}

func TestPreparedShutdownHoldsRunUntilItIsFinished(t *testing.T) {
	t.Parallel()
	socketPath := newStableSocketPath(t, "prepared")
	sup := newTestSupervisor(t, Config{ControlSocket: socketPath, MaxRuntimes: 1})
	done := startStableRun(t, sup, socketPath)

	finish, err := sup.PrepareShutdown("graceful")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-sup.shutdownCh:
		t.Fatal("PrepareShutdown signalled Run before finish was called")
	default:
	}
	finish()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("Run() = %d, want 0", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run() did not return after finish")
	}
}

// startStableRun starts Run in the background and blocks until the control
// socket answers, so a test can spawn into a live supervisor.
func startStableRun(t *testing.T, sup *Supervisor, socketPath string) <-chan int {
	t.Helper()
	done := make(chan int, 1)
	go func() {
		done <- sup.Run()
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(socketPath); err == nil {
			return done
		}
		if time.Now().After(deadline) {
			t.Fatal("control socket never appeared")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// awaitIdleRunExit requires Run to return cleanly within timeout and to leave
// an idle tombstone.
func awaitIdleRunExit(t *testing.T, done <-chan int, tombstonePath string, timeout time.Duration) {
	t.Helper()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("Run() = %d, want 0", code)
		}
	case <-time.After(timeout):
		t.Fatal("Run() did not return after the last runtime ended")
	}
	data, err := os.ReadFile(tombstonePath)
	if err != nil {
		t.Fatalf("tombstone not written: %v", err)
	}
	if content := string(data); !strings.Contains(content, "reason=idle") {
		t.Fatalf("tombstone = %q, want reason=idle", content)
	}
}

// TestIdleTimeoutWaitsForParkedRuntime proves a parked runtime counts as live:
// it still owns a backend process, so another runtime ending must not let the
// idle window expire while it is parked. The parked runtime's own reap starts a
// fresh idle window.
func TestIdleTimeoutWaitsForParkedRuntime(t *testing.T) {
	t.Parallel()
	socketPath := newStableSocketPath(t, "idle-parked")
	tombstonePath := socketPath + ".dead"

	const idleTimeout = 400 * time.Millisecond
	sup := newTestSupervisor(t, Config{
		ControlSocket:        socketPath,
		TombstoneFile:        tombstonePath,
		MaxRuntimes:          2,
		IdleTimeout:          idleTimeout,
		ParkedRuntimeTimeout: 3 * time.Second,
	})
	provider := newItestProvider(
		itestAttempt("ses_idle_parked", itestSessionEnd("ses_idle_parked", "end_turn", "done")),
		itestAttempt("ses_idle_second", itestSessionEnd("ses_idle_second", "error", "")),
	)
	sup.newProviderFunc = itestSingleProvider(provider)
	done := startStableRun(t, sup, socketPath)

	parked, err := sup.spawn(SpawnParams{
		Prompt: "go", Dir: t.TempDir(), Backend: "poo", Label: "idle-parked",
	})
	if err != nil {
		t.Fatalf("spawn parked runtime: %v", err)
	}
	awaitRuntimeStatus(t, sup, parked.RuntimeID, func(rt map[string]any) bool {
		return rt["status"] == "idle" && rt["phase"] == "done"
	}, "spawned runtime never parked")
	// A second runtime ends while the first is parked. Its completion wakes
	// the idle loop; the parked runtime must still count as live.
	second, err := sup.spawn(SpawnParams{
		Prompt: "go", Dir: t.TempDir(), Backend: "poo", Label: "idle-second", MaxRetries: 0,
	})
	if err != nil {
		t.Fatalf("spawn second runtime: %v", err)
	}
	awaitRuntimeEnded(t, sup, second.RuntimeID)
	// The reap is three seconds away, so a two-window wait cannot be a
	// false failure under CI load.
	select {
	case code := <-done:
		t.Fatalf("Run() = %d while a parked runtime was still live", code)
	case <-time.After(2 * idleTimeout):
	}

	reapedAt := awaitRuntimeEnded(t, sup, parked.RuntimeID)
	awaitIdleRunExit(t, done, tombstonePath, 5*time.Second)
	// reapedAt trails the reap by the poll interval, so the bound leaves half a
	// window of slack; a reap that never re-armed the window returns at once.
	if elapsed := time.Since(reapedAt); elapsed < idleTimeout/2 {
		t.Fatalf("Run() returned %v after the parked runtime was reaped, want about %v", elapsed, idleTimeout)
	}
}

// awaitRuntimeStatus blocks until the runtime status satisfies cond.
func awaitRuntimeStatus(t *testing.T, sup *Supervisor, rtID string, cond func(map[string]any) bool, what string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		status, err := sup.RuntimeStatus(rtID)
		if err == nil {
			if rt, _ := status.(map[string]any); cond(rt) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// awaitRuntimeEnded blocks until the runtime reports the ended status and
// returns when that was observed.
func awaitRuntimeEnded(t *testing.T, sup *Supervisor, rtID string) time.Time {
	t.Helper()
	awaitRuntimeStatus(t, sup, rtID, func(rt map[string]any) bool {
		return rt["status"] == "ended"
	}, "runtime never ended")
	return time.Now()
}

func TestTombstoneOnSignal(t *testing.T) {
	t.Parallel()
	if os.Getenv("AVENOR_TEST_SIGNAL_SUBPROCESS") == "1" {
		testTombstoneOnSignalSubprocess(t)
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=TestTombstoneOnSignal$")
	cmd.Env = append(os.Environ(), "AVENOR_TEST_SIGNAL_SUBPROCESS=1")
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("signal subprocess failed: %v\n%s", err, output)
	}
}

func testTombstoneOnSignalSubprocess(t *testing.T) {
	if os.PathSeparator == '\\' {
		t.Skip("signal test skipped on Windows")
	}
	socketPath := newStableSocketPath(t, "signal")
	tombstonePath := socketPath + ".dead"

	sup := newTestSupervisor(t, Config{
		ControlSocket: socketPath,
		TombstoneFile: tombstonePath,
		MaxRuntimes:   1,
	})

	done := make(chan int, 1)
	go func() {
		done <- sup.Run()
	}()

	// Wait for socket to exist. signal.NotifyContext is registered before
	// s.control.Start(), so the socket appearing means the handler is ready.
	ready := false
	for i := 0; i < 100; i++ {
		if _, err := os.Stat(socketPath); err == nil {
			ready = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !ready {
		t.Fatal("socket never appeared")
	}
	p, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatalf("FindProcess: %v", err)
	}
	if err := p.Signal(os.Interrupt); err != nil {
		t.Fatalf("Signal: %v", err)
	}

	var code int
	select {
	case code = <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not return after signal")
	}
	if code != 0 {
		t.Fatalf("Run() = %d, want 0", code)
	}

	data, err := os.ReadFile(tombstonePath)
	if err != nil {
		t.Fatalf("tombstone not written: %v", err)
	}
	content := string(data)
	if !strings.Contains(content, "reason=signal") {
		t.Fatalf("tombstone = %q, want reason=signal", content)
	}
}

func TestGetOrCreateHTTPServerConcurrentSameDir(t *testing.T) {
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-http-server-concurrent.sock",
		MaxRuntimes:   2,
	})

	// Write a tiny script that blocks for a while, proving the sentinel
	// dedup works: only the first goroutine reaches the script while others
	// wait on the condition variable.
	scriptDir := t.TempDir()
	scriptPath := filepath.Join(scriptDir, "block.sh")
	if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\nsleep 2\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	const numGoroutines = 5

	// maxInflight tracks the peak number of goroutines simultaneously in
	// the exec call. If the sentinel dedup works correctly, this should be
	// 1 even though numGoroutines goroutines call getOrCreateHTTPServer concurrently.
	var maxInflight atomic.Int32
	var curInflight int
	var mu sync.Mutex
	gate := make(chan struct{})
	arrived := make(chan struct{}, numGoroutines) // buffered so goroutines don't block

	fakeExec := func(name string, arg ...string) *exec.Cmd {
		mu.Lock()
		curInflight++
		if curInflight > int(maxInflight.Load()) {
			maxInflight.Store(int32(curInflight))
		}
		mu.Unlock()

		// Block until the gate opens (signaled after all goroutines have
		// arrived), then run the real script.
		<-gate

		mu.Lock()
		curInflight--
		mu.Unlock()
		return exec.Command(scriptPath)
	}
	oldExecCommand := httpExecCommand
	httpExecCommand = fakeExec
	defer func() { httpExecCommand = oldExecCommand }()

	var wg sync.WaitGroup
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			arrived <- struct{}{}
			_, _ = sup.getOrCreateHTTPServer("/tmp/concurrent-test-dir")
		}()
	}

	// Wait for all goroutines to arrive before opening the gate.
	for i := 0; i < numGoroutines; i++ {
		<-arrived
	}
	close(gate)
	wg.Wait()

	if got := maxInflight.Load(); got != 1 {
		t.Fatalf("max concurrent exec calls = %d, want 1 (concurrent callers should be deduped by the sentinel)", got)
	}
}

func newStableSocketPath(t *testing.T, name string) string {
	t.Helper()
	return filepath.Join(newStableSocketTestDir(t, name), name+".sock")
}

func newStableSocketTestDir(t *testing.T, _ string) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "ast-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// withFakeExec replaces httpExecCommand for the duration of the test,
// restoring it on cleanup.
func withFakeExec(t *testing.T, fake func(name string, arg ...string) *exec.Cmd) {
	t.Helper()
	old := httpExecCommand
	httpExecCommand = fake
	t.Cleanup(func() { httpExecCommand = old })
}

func TestSupervisorAndChildPublishRepo(t *testing.T) {
	root := gitRepoWithBranch(t, "main")
	child := gitRepoWithBranch(t, "main")
	sup := newTestSupervisor(t, Config{WorkingDir: root, MaxRuntimes: 1, ControlSocket: newStableSocketPath(t, "repo")})
	provider := &stableFakeProvider{events: make(chan events.Event, 1)}
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) { return provider, nil }
	result, err := sup.spawn(SpawnParams{Prompt: "Do work.", Dir: child})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "supervisor and child repos", func() bool {
		repos := map[string]string{}
		for _, claim := range sup.broker.ParentRunClaims() {
			repos[claim.RunID] = claim.Repo
		}
		return repos["supervisor"] == filepath.Base(root) && repos[result.RuntimeID] == filepath.Base(child)
	})
}

func TestParentNoteByBackend(t *testing.T) {
	for _, tc := range []struct {
		backend          string
		messaging, alias bool
	}{
		{"poo", true, true}, {"poo", false, false},
		{"pi", true, true}, {"claude", true, true},
		{"agy", true, true}, {"opencode-acp", true, true},
		{"opencode-http", true, false}, {"codex-app-server", true, false},
		{"gemini-acp", true, false}, {"cursor-acp", true, false},
		{"dsh", true, false}, {"fx", true, false}, {"", false, false},
	} {
		note := parentNote("rt_1", tc.backend, tc.messaging)
		if strings.Contains(note, `target:"parent"`) != tc.alias || !strings.Contains(note, `"rt_1"`) {
			t.Errorf("%s messaging=%t: %q", tc.backend, tc.messaging, note)
		}
	}
}

type retryParentNoteProvider struct {
	*promptRecordingProvider
	failed bool
}

func (p *retryParentNoteProvider) Events(context.Context, string) (<-chan events.Event, error) {
	if !p.failed {
		p.failed = true
		return nil, fmt.Errorf("subscription failed before prompt")
	}
	p.events = make(chan events.Event, 1)
	return p.events, nil
}

func TestParentNoteSurvivesUnsubmittedAttempt(t *testing.T) {
	sup := newTestSupervisor(t, Config{})
	provider := &retryParentNoteProvider{promptRecordingProvider: &promptRecordingProvider{stableFakeProvider: &stableFakeProvider{}}}
	child := &childRuntime{
		id: "rt_2", parentRunID: "rt_1", parentNotePending: true, effectiveBackend: "pi",
		provider: provider, session: runtime.Session{SessionID: "ses_initial"}, eventWriter: stableTestSink{},
		done: make(chan struct{}), promptCh: make(chan struct{}, 1),
	}
	initializeTestLifecycle(t, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	trackTestChildCompletion(t, child)
	finishUnrunChildAtCleanup(t, sup, child)
	resumeID := ""
	for i, prompt := range []string{"work", "work", "follow up"} {
		result := sup.runChildAttempt(t.Context(), child, resumeID, prompt, i+1)
		resumeID = result.sessionID
		if (result.exitCode != 0) != (i == 0) {
			t.Fatalf("attempt %d: %+v", i+1, result)
		}
	}
	provider.mu.Lock()
	defer provider.mu.Unlock()
	if len(provider.prompts) != 2 || strings.Count(provider.prompts[0], `target:"parent"`) != 1 || provider.prompts[1] != "follow up" {
		t.Fatalf("want note only on first accepted prompt, got %q", provider.prompts)
	}
}

func TestSpawnParentNoteWithoutMessaging(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: newStableSocketPath(t, "spawn-parent-note"),
		MaxRuntimes:   2,
	})
	provider := &promptRecordingProvider{stableFakeProvider: &stableFakeProvider{events: make(chan events.Event, 1)}}
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) { return provider, nil }

	result, err := sup.spawn(SpawnParams{Prompt: "Do work.", Dir: t.TempDir(), ParentRunID: "parent_run", Backend: "poo", Messaging: new(false)})
	if err != nil {
		t.Fatalf("spawn with parent run id: %v", err)
	}
	sup.controlMu.Lock()
	child := sup.runtimes[result.RuntimeID]
	sup.controlMu.Unlock()
	if child == nil {
		t.Fatalf("spawned runtime %q not found", result.RuntimeID)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		provider.mu.Lock()
		n := len(provider.prompts)
		provider.mu.Unlock()
		if n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("provider did not receive the spawn prompt")
		}
		time.Sleep(5 * time.Millisecond)
	}

	provider.mu.Lock()
	prompts := append([]string(nil), provider.prompts...)
	provider.mu.Unlock()
	if len(prompts) != 1 {
		t.Fatalf("prompts = %d, want 1", len(prompts))
	}
	note := prompts[0]
	// The child has no messaging tools and cannot resolve a parent alias.
	if strings.Contains(note, `"parent"`) {
		t.Fatalf("disabled messaging advertised a parent alias: %q", note)
	}
	for _, token := range strings.FieldsFunc(note, func(r rune) bool {
		return !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9')
	}) {
		switch token {
		case "avenor_send", "avenor_message", "avenor_ask", "avenor_reply", "message":
			t.Fatalf("parent note names the surface-specific tool id %q: %q", token, note)
		}
	}
	if !strings.Contains(note, `"parent_run"`) {
		t.Fatalf("parent note lost the quoted parent run ID: %q", note)
	}
	for _, want := range []string{"tell", "ask", "your surface"} {
		if !strings.Contains(note, want) {
			t.Fatalf("parent note is missing %q: %q", want, note)
		}
	}
	if !strings.HasSuffix(note, "\n\nDo work.") {
		t.Fatalf("parent note is not in front of the prompt: %q", note)
	}
}

func TestSpawnParentRunIDMissingPrompt(t *testing.T) {
	t.Parallel()
	newSup := func(t *testing.T, name string) (*Supervisor, *promptRecordingProvider) {
		sup := newTestSupervisor(t, Config{
			ControlSocket: newStableSocketPath(t, name),
			MaxRuntimes:   2,
		})
		provider := &promptRecordingProvider{stableFakeProvider: &stableFakeProvider{events: make(chan events.Event, 1)}}
		sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) { return provider, nil }
		return sup, provider
	}
	assertRejected := func(t *testing.T, sup *Supervisor, provider *promptRecordingProvider, params SpawnParams) {
		t.Helper()
		_, err := sup.spawn(params)
		if err == nil {
			t.Fatal("spawn with parent run id and no prompt: expected required-prompt error, got nil")
		}
		if !strings.Contains(err.Error(), "required") {
			t.Fatalf("spawn error = %q, want required-prompt error", err)
		}
		if provider.startCalls != 0 {
			t.Fatalf("backend start calls = %d, want 0 (validation must precede spawn)", provider.startCalls)
		}
		provider.mu.Lock()
		n := len(provider.prompts)
		provider.mu.Unlock()
		if n != 0 {
			t.Fatalf("provider prompts = %d, want 0", n)
		}
		if got := sup.broker.GetRun("parent_run"); got != nil {
			t.Fatalf("parent broker run registered for a rejected spawn")
		}
	}

	t.Run("neither prompt nor file", func(t *testing.T) {
		sup, provider := newSup(t, "spawn-parent-note-missing")
		assertRejected(t, sup, provider, SpawnParams{Dir: t.TempDir(), ParentRunID: "parent_run"})
	})

	t.Run("empty prompt file", func(t *testing.T) {
		emptyFile := filepath.Join(t.TempDir(), "empty-prompt.txt")
		if err := os.WriteFile(emptyFile, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		sup, provider := newSup(t, "spawn-parent-note-missing-file")
		assertRejected(t, sup, provider, SpawnParams{Dir: t.TempDir(), PromptFile: emptyFile, ParentRunID: "parent_run"})
	})
}

// TestSpawnAndSendToParent exercises the full parent-child round-trip through
// the control socket: spawn a parent, verify tracking, spawn children with
// parent context, send a message from a child to the parent, and verify the
// child.question event is emitted.
func TestSpawnAndSendToParent(t *testing.T) {
	t.Parallel()
	socketPath := newStableSocketPath(t, "spawn-parent-child")

	sup := newTestSupervisor(t, Config{
		ControlSocket:   socketPath,
		MaxRuntimes:     10,
		ShutdownTimeout: 0,
	})
	var providerSeq int
	var providerMu sync.Mutex
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		providerMu.Lock()
		providerSeq++
		sessionID := fmt.Sprintf("parent-child-%d", providerSeq)
		providerMu.Unlock()
		return scriptedStage5Provider(sessionID, "end_turn"), nil
	}
	// Start the control server so the client can connect.
	if err := sup.control.Start(socketPath); err != nil {
		t.Fatalf("start control server: %v", err)
	}
	defer sup.control.Stop()

	// Connect a client to the control socket.
	c, err := client.Dial(socketPath)
	if err != nil {
		t.Fatalf("dial control socket: %v", err)
	}
	defer c.Close()
	attachOwnerForTest(t, c, socketPath)

	// Subscribe to events so the server pushes them to this client.
	if err := c.Call("subscribe", nil, nil); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	eventCh := c.Events()

	// 1. Spawn a parent runtime (the jockey) using the poo backend so no
	// external server is needed.
	parentParams := map[string]any{
		"prompt":  "You are a jockey.",
		"dir":     ".",
		"backend": "poo",
	}
	parentResult, err := c.Spawn(parentParams)
	if err != nil {
		t.Fatalf("spawn parent: %v", err)
	}
	parentID, ok := parentResult["runtime_id"].(string)
	if !ok || parentID == "" {
		t.Fatalf("parent spawn result missing runtime_id: %v", parentResult)
	}
	parentSesID, _ := parentResult["session_id"].(string)

	t.Logf("parent runtime_id=%s session_id=%s", parentID, parentSesID)

	// Verify parent has no parent and no children yet.
	list := sup.List()
	rts := list.([]map[string]any)
	parentEntry := findRuntimeByID(rts, parentID)
	if parentEntry == nil {
		t.Fatal("parent not found in list")
	}
	if pid, _ := parentEntry["parent_id"].(string); pid != "" {
		t.Errorf("parent.parent_id = %q, want empty", pid)
	}
	if kids := childrenList(parentEntry); len(kids) != 0 {
		t.Errorf("parent.children = %v, want empty", kids)
	}

	// 2. Spawn children using the parent's runtime_id for auto-population.
	childCount := 2
	var childIDs []string
	for i := 0; i < childCount; i++ {
		childParams := map[string]any{
			"prompt":     "Do work.",
			"dir":        ".",
			"backend":    "poo",
			"runtime_id": parentID, // tells supervisor "I am the parent"
			"label":      fmt.Sprintf("child_%d", i+1),
		}
		childResult, err := c.Spawn(childParams)
		if err != nil {
			t.Fatalf("spawn child %d: %v", i, err)
		}
		cid, ok := childResult["runtime_id"].(string)
		if !ok || cid == "" {
			t.Fatalf("child %d spawn result missing runtime_id: %v", i, childResult)
		}
		childIDs = append(childIDs, cid)
	}

	// 3. Verify parent-child tracking.
	list = sup.List()
	rts = list.([]map[string]any)
	parentEntry = findRuntimeByID(rts, parentID)
	kidIDs := childrenList(parentEntry)
	if len(kidIDs) != childCount {
		t.Fatalf("parent.children count = %d, want %d", len(kidIDs), childCount)
	}
	for i, cid := range childIDs {
		if kidIDs[i] != cid {
			t.Errorf("parent.children[%d] = %q, want %q", i, kidIDs[i], cid)
		}
	}

	// Verify each child has the correct parent_id.
	for _, cid := range childIDs {
		entry := findRuntimeByID(rts, cid)
		if entry == nil {
			t.Fatalf("child %s not found in list", cid)
		}
		pid, _ := entry["parent_id"].(string)
		if pid != parentID {
			t.Errorf("child %s parent_id = %q, want %q", cid, pid, parentID)
		}
	}

	childEntry := findRuntimeByID(rts, childIDs[0])
	childSessionID, _ := childEntry["session_id"].(string)

	// 4. Send a message from child_1 to its parent via send_to_parent RPC.
	message := "Which package should I use?"
	err = c.SendToParent(childIDs[0], message)
	if err != nil {
		t.Fatalf("send_to_parent: %v", err)
	}

	// 5. Verify the child.question event was emitted.
	// Drain events until we find it or time out.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	found := false
	for {
		select {
		case evt, ok := <-eventCh:
			if !ok {
				t.Fatal("event channel closed unexpectedly")
			}
			if evt.Event == runtime.EventChildQuestion {
				// Verify event fields.
				if evt.RuntimeID != parentID {
					t.Errorf("child.question runtime_id = %q, want %q", evt.RuntimeID, parentID)
				}
				if evt.SessionID != childSessionID {
					t.Errorf("child.question session_id = %q, want child session %q", evt.SessionID, childSessionID)
				}
				gotMsg, _ := evt.Raw["message"].(string)
				if gotMsg != message {
					t.Errorf("child.question message = %q, want %q", gotMsg, message)
				}
				gotChildID, _ := evt.Raw["child_id"].(string)
				if gotChildID != childIDs[0] {
					t.Errorf("child.question child_id = %q, want %q", gotChildID, childIDs[0])
				}
				gotRequestID, _ := evt.Raw["request_id"].(string)
				if gotRequestID == "" || !strings.HasPrefix(gotRequestID, "cq_") {
					t.Errorf("child.question request_id = %q, want prefix cq_", gotRequestID)
				}
				found = true
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for child.question event")
		}
		if found {
			break
		}
	}
}

func TestSendToParentTimeoutInjectsSyntheticPrompt(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ChildQuestionTimeout: 25 * time.Millisecond})

	parent := &childRuntime{id: "rt_parent", promptCh: make(chan struct{}, 1)}
	parent.session.SessionID = "ses_parent"
	child := &childRuntime{id: "rt_child", parentID: "rt_parent", promptCh: make(chan struct{}, 1)}
	child.session.SessionID = "ses_child"

	sup.controlMu.Lock()
	if child.done == nil {
		child.done = make(chan struct{})
	}
	initializeTestLifecycle(t, parent, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	trackTestChildCompletion(t, parent)
	finishUnrunChildAtCleanup(t, sup, parent)
	sup.runtimes[parent.id] = parent
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)
	sup.controlMu.Unlock()

	if err := sup.RuntimeSendToParent(child.id, "which package?"); err != nil {
		t.Fatalf("RuntimeSendToParent: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	child.mu.Lock()
	defer child.mu.Unlock()
	if len(child.promptQueue) != 1 {
		t.Fatalf("promptQueue len = %d, want 1", len(child.promptQueue))
	}
	if !strings.Contains(child.promptQueue[0], "No parent response received within") {
		t.Fatalf("timeout prompt = %q, want timeout guidance", child.promptQueue[0])
	}
}

func TestSendToParentTimeoutCancelledByPrompt(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ChildQuestionTimeout: 50 * time.Millisecond})

	parent := &childRuntime{id: "rt_parent", promptCh: make(chan struct{}, 1)}
	parent.session.SessionID = "ses_parent"
	child := &childRuntime{id: "rt_child", parentID: "rt_parent", promptCh: make(chan struct{}, 1)}
	child.session.SessionID = "ses_child"

	sup.controlMu.Lock()
	if child.done == nil {
		child.done = make(chan struct{})
	}
	initializeTestLifecycle(t, parent, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	trackTestChildCompletion(t, parent)
	finishUnrunChildAtCleanup(t, sup, parent)
	sup.runtimes[parent.id] = parent
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)
	sup.controlMu.Unlock()

	if err := sup.RuntimeSendToParent(child.id, "need clarification"); err != nil {
		t.Fatalf("RuntimeSendToParent: %v", err)
	}
	if err := sup.RuntimePrompt(child.id, "Use encoding/json", ""); err != nil {
		t.Fatalf("RuntimePrompt: %v", err)
	}

	time.Sleep(120 * time.Millisecond)

	child.mu.Lock()
	defer child.mu.Unlock()
	if len(child.promptQueue) != 1 {
		t.Fatalf("promptQueue len = %d, want 1", len(child.promptQueue))
	}
	if child.promptQueue[0] != "Use encoding/json" {
		t.Fatalf("promptQueue[0] = %q, want parent prompt", child.promptQueue[0])
	}
}

func TestSendToParentDuplicateRequestIDIgnored(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ChildQuestionTimeout: time.Second})

	child := &childRuntime{id: "rt_child", promptCh: make(chan struct{}, 1)}
	sup.controlMu.Lock()
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)
	sup.pendingQuestions[child.id] = pendingChildQuestion{requestID: "cq_42"}
	sup.controlMu.Unlock()

	if err := sup.RuntimePrompt(child.id, "First answer", "cq_42"); err != nil {
		t.Fatalf("RuntimePrompt first call: %v", err)
	}
	if err := sup.RuntimePrompt(child.id, "Duplicate answer", "cq_42"); err != nil {
		t.Fatalf("RuntimePrompt duplicate call: %v", err)
	}

	child.mu.Lock()
	defer child.mu.Unlock()
	if len(child.promptQueue) != 1 {
		t.Fatalf("promptQueue len = %d, want 1", len(child.promptQueue))
	}
	if child.promptQueue[0] != "First answer" {
		t.Fatalf("promptQueue[0] = %q, want First answer", child.promptQueue[0])
	}
}

// findRuntimeByID is a test helper to find a runtime entry by ID in a list.
func findRuntimeByID(rts []map[string]any, id string) map[string]any {
	for _, rt := range rts {
		if rt["runtime_id"] == id {
			return rt
		}
	}
	return nil
}

// childrenList extracts the children field from a runtime entry as a []string,
// handling both []string and []any representations that can arise from direct
// struct access vs JSON round-trips.
func childrenList(entry map[string]any) []string {
	v := entry["children"]
	switch xs := v.(type) {
	case []string:
		return xs
	case []any:
		out := make([]string, len(xs))
		for i, x := range xs {
			out[i], _ = x.(string)
		}
		return out
	default:
		return nil
	}
}

func TestAnalyzeCommandPathsNoEscape(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	probe := filepath.Join(base, "probe-workdir")
	resolved, escapes := analyzeCommandPaths("ls -la "+probe, base)
	if escapes {
		t.Error("expected no escape for path inside cwd")
	}
	if len(resolved) == 0 {
		t.Fatal("expected at least one resolved path")
	}
	found := false
	for _, p := range resolved {
		if p == probe {
			found = true
		}
	}
	if !found {
		t.Errorf("resolved paths = %v, expected to contain %s", resolved, probe)
	}
}

func TestAnalyzeCommandPathsEscapeDetected(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	outside := filepath.Join(t.TempDir(), "passwd")
	resolved, escapes := analyzeCommandPaths("cat "+outside, base)
	if !escapes {
		t.Errorf("expected escape for %s outside cwd %s", outside, base)
	}
	if len(resolved) == 0 {
		t.Fatal("expected at least one resolved path")
	}
}

func TestAnalyzeCommandPathsRelativeEscape(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	sub := filepath.Join(base, "sub")
	resolved, escapes := analyzeCommandPaths("cat ../../../etc/passwd", sub)
	if !escapes {
		t.Error("expected escape for ../../../etc/passwd")
	}
	want := filepath.Clean(filepath.Join(sub, "../../../etc/passwd"))
	found := false
	for _, p := range resolved {
		if p == want {
			found = true
		}
	}
	if !found {
		t.Errorf("resolved paths = %v, expected to contain %s", resolved, want)
	}
}

func TestAnalyzeCommandPathsRelativeInsideCwd(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	_, escapes := analyzeCommandPaths("cat ./subdir/file", base)
	if escapes {
		t.Error("expected no escape for ./subdir inside cwd")
	}
}

func TestAnalyzeCommandPathsFlagsSkipped(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	repo := filepath.Join(t.TempDir(), "repo")
	resolved, _ := analyzeCommandPaths("git -C "+repo+" status", base)
	for _, p := range resolved {
		if p == filepath.Join(base, "-C") {
			t.Error("flag -C should be skipped")
		}
	}
	// Verify the flag argument is still captured as a resolved path.
	foundRepo := false
	for _, p := range resolved {
		if p == repo {
			foundRepo = true
		}
	}
	if !foundRepo {
		t.Errorf("resolved paths = %v, expected to contain %s", resolved, repo)
	}
	// Only the repo path should be resolved — git and status are not paths.
	if len(resolved) != 1 {
		t.Errorf("len(resolved) = %d, want 1 (only %s), got %v", len(resolved), repo, resolved)
	}
}

func TestAnalyzeCommandPathsNoPaths(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	resolved, escapes := analyzeCommandPaths("echo hello", base)
	if escapes {
		t.Error("expected no escape for echo hello")
	}
	if len(resolved) != 0 {
		t.Errorf("expected 0 resolved paths, got %v", resolved)
	}
}

func TestRuntimeFanoutWriterStampsPathAnalysisOnPermissionRequest(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-path-analysis.sock", MaxRuntimes: 1})
	path := filepath.Join(t.TempDir(), "events.ndjson")
	fileWriter, err := cli.NewEventWriter(path)
	if err != nil {
		t.Fatalf("NewEventWriter: %v", err)
	}
	t.Cleanup(func() { _ = fileWriter.Close() })
	base := t.TempDir()
	probe := filepath.Join(base, "probe-workdir")

	child := &childRuntime{
		id:          "rt_path",
		runID:       sup.runID,
		label:       "path-test",
		dir:         base,
		eventWriter: fileWriter,
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
	}

	writer := &runtimeFanoutWriter{
		base:       fileWriter,
		runtimeID:  child.id,
		child:      child,
		supervisor: sup,
		control:    sup.control,
		metadata:   cli.NewEventMetadata(sup.runID, child.label, child.id),
	}

	// Send a permission.request with a command that references a path inside cwd.
	if err := writer.Write(events.Event{
		Event:     "permission.request",
		SessionID: "ses_path",
		Fields: map[string]any{
			"request_id": "req_path_1",
			"kind":       "command",
			"command":    "ls -la " + probe,
			"options":    []any{map[string]any{"optionId": "allow", "kind": "allow"}},
		},
	}); err != nil {
		t.Fatalf("Write: %v", err)
	}

	child.mu.Lock()
	perm := child.permission
	child.mu.Unlock()

	if perm == nil {
		t.Fatal("expected child.permission to be set")
	}
	// cwd must be stamped from child.dir.
	if got, _ := perm["cwd"].(string); got != base {
		t.Errorf("cwd = %q, want %s", got, base)
	}
	// resolved_paths must contain the probe-workdir path.
	resolved, _ := perm["resolved_paths"].([]string)
	found := false
	for _, p := range resolved {
		if p == probe {
			found = true
		}
	}
	if !found {
		t.Errorf("resolved_paths = %v, expected to contain %s", resolved, probe)
	}
	// path_escapes_cwd must be explicitly set to false (not absent).
	escapes, ok := perm["path_escapes_cwd"]
	if !ok {
		t.Error("path_escapes_cwd should be explicitly set, not absent")
	}
	if escapes != false {
		t.Errorf("path_escapes_cwd = %v, want false", escapes)
	}
}

func TestRuntimeFanoutWriterDetectsPathEscape(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-path-escape.sock", MaxRuntimes: 1})
	path := filepath.Join(t.TempDir(), "events.ndjson")
	fileWriter, err := cli.NewEventWriter(path)
	if err != nil {
		t.Fatalf("NewEventWriter: %v", err)
	}
	t.Cleanup(func() { _ = fileWriter.Close() })
	base := t.TempDir()
	outside := filepath.Join(t.TempDir(), "passwd")

	child := &childRuntime{
		id:          "rt_escape",
		runID:       sup.runID,
		label:       "escape-test",
		dir:         base,
		eventWriter: fileWriter,
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
	}

	writer := &runtimeFanoutWriter{
		base:       fileWriter,
		runtimeID:  child.id,
		child:      child,
		supervisor: sup,
		control:    sup.control,
		metadata:   cli.NewEventMetadata(sup.runID, child.label, child.id),
	}

	// Send a permission.request with a command that escapes cwd.
	if err := writer.Write(events.Event{
		Event:     "permission.request",
		SessionID: "ses_escape",
		Fields: map[string]any{
			"request_id": "req_escape_1",
			"kind":       "command",
			"command":    "cat " + outside,
			"options":    []any{map[string]any{"optionId": "allow", "kind": "allow"}},
		},
	}); err != nil {
		t.Fatalf("Write: %v", err)
	}

	child.mu.Lock()
	perm := child.permission
	child.mu.Unlock()

	if perm == nil {
		t.Fatal("expected child.permission to be set")
	}
	if got, _ := perm["path_escapes_cwd"].(bool); !got {
		t.Errorf("path_escapes_cwd should be true for %s outside cwd %s", outside, base)
	}
}

// ---------------------------------------------------------------------------
// Stage 4 — stable default-backend propagation regression tests.
// These verify that the independent default-backend fix in spawn() correctly
// resolves an empty params.Backend to cli.DefaultBackend and that this
// resolved value reaches newProviderFunc (factory.NewProvider) for both
// loop and team children. Explicit backends pass through unchanged.
// ---------------------------------------------------------------------------

func TestSpawnEmptyBackendResolvesToDefault(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-empty-backend.sock",
		MaxRuntimes:   2,
	})

	var capturedBackend string
	provider := &stableFakeProvider{events: make(chan events.Event, 1)}
	sup.newProviderFunc = func(_ runtime.StartOptions, backend string) (runtime.Provider, error) {
		capturedBackend = backend
		return provider, nil
	}

	_, err := sup.spawn(SpawnParams{Prompt: "test", Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("spawn with empty backend: %v", err)
	}
	if capturedBackend != cli.DefaultBackend {
		t.Fatalf("backend passed to newProviderFunc = %q, want %q", capturedBackend, cli.DefaultBackend)
	}
}

func TestSpawnExplicitBackendPreserved(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-explicit-backend.sock",
		MaxRuntimes:   2,
	})

	var capturedBackend string
	provider := &stableFakeProvider{events: make(chan events.Event, 1)}
	sup.newProviderFunc = func(_ runtime.StartOptions, backend string) (runtime.Provider, error) {
		capturedBackend = backend
		return provider, nil
	}

	_, err := sup.spawn(SpawnParams{Prompt: "test", Dir: t.TempDir(), Backend: "agy"})
	if err != nil {
		t.Fatalf("spawn with explicit backend: %v", err)
	}
	if capturedBackend != "agy" {
		t.Fatalf("backend passed to newProviderFunc = %q, want agy", capturedBackend)
	}
}

// TestLoopChildReceivesResolvedDefaultBackend verifies that when spawn is
// called with an empty Backend, the resolved cli.DefaultBackend propagates
// through runLoopChild into every phase attempt's newProviderFunc call.
func TestLoopChildReceivesResolvedDefaultBackend(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: -1,
		scripts: []stableScriptedAttempt{{
			sessionID: "ses_loop_default",
			events:    []stableScriptedEvent{{event: events.Event{Event: "session.end", SessionID: "ses_loop_default", Fields: map[string]any{"stop_reason": "end_turn"}}}},
		}},
	}

	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-loop-default-backend.sock",
		MaxRuntimes:   1,
	})

	var capturedBackend string
	sup.newProviderFunc = func(_ runtime.StartOptions, backend string) (runtime.Provider, error) {
		capturedBackend = backend
		return provider, nil
	}

	child := &childRuntime{
		id:          "rt_loop_default_be",
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		eventWriter: stableTestSink{},
		cancelFn:    func() {},
	}

	cfg := &looprunner.LoopConfig{MaxIterations: 1, Pre: []phaseconfig.Phase{{Name: "work", Prompt: "work"}}}

	// Call runLoopChild directly with an empty backend string, which is what
	// spawn() passes after resolving params.Backend == "" → cli.DefaultBackend.
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
	go sup.runLoopChild(context.Background(), child, cfg, 0, 0, "", "", "", "", "", cli.DefaultBackend)

	select {
	case <-child.done:
	case <-time.After(5 * time.Second):
		t.Fatal("runLoopChild did not complete within timeout")
	}

	if capturedBackend != cli.DefaultBackend {
		t.Fatalf("loop child backend = %q, want %q", capturedBackend, cli.DefaultBackend)
	}
}

// TestLoopChildReceivesExplicitBackend verifies that an explicitly supplied
// backend is propagated unchanged through runLoopChild.
func TestLoopChildReceivesExplicitBackend(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: -1,
		scripts: []stableScriptedAttempt{{
			sessionID: "ses_loop_explicit",
			events:    []stableScriptedEvent{{event: events.Event{Event: "session.end", SessionID: "ses_loop_explicit", Fields: map[string]any{"stop_reason": "end_turn"}}}},
		}},
	}

	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-loop-explicit-backend.sock",
		MaxRuntimes:   1,
	})

	var capturedBackend string
	sup.newProviderFunc = func(_ runtime.StartOptions, backend string) (runtime.Provider, error) {
		capturedBackend = backend
		return provider, nil
	}

	child := &childRuntime{
		id:          "rt_loop_explicit_be",
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		eventWriter: stableTestSink{},
		cancelFn:    func() {},
	}

	cfg := &looprunner.LoopConfig{MaxIterations: 1, Pre: []phaseconfig.Phase{{Name: "work", Prompt: "work"}}}

	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
	go sup.runLoopChild(context.Background(), child, cfg, 0, 0, "", "", "", "", "", "custom-backend")

	select {
	case <-child.done:
	case <-time.After(5 * time.Second):
		t.Fatal("runLoopChild did not complete within timeout")
	}

	if capturedBackend != "custom-backend" {
		t.Fatalf("loop child backend = %q, want custom-backend", capturedBackend)
	}
}

// TestTeamChildReceivesResolvedDefaultBackend verifies that when spawn is
// called with an empty Backend, the resolved cli.DefaultBackend propagates
// through runTeamChild into every phase attempt's newProviderFunc call.
func TestTeamChildReceivesResolvedDefaultBackend(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: -1,
		scripts: []stableScriptedAttempt{{
			sessionID: "ses_team_default",
			events:    []stableScriptedEvent{{event: events.Event{Event: "session.end", SessionID: "ses_team_default", Fields: map[string]any{"stop_reason": "end_turn"}}}},
		}},
	}

	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-team-default-backend.sock",
		MaxRuntimes:   1,
	})

	var capturedBackend string
	sup.newProviderFunc = func(_ runtime.StartOptions, backend string) (runtime.Provider, error) {
		capturedBackend = backend
		return provider, nil
	}

	child := &childRuntime{
		id:          "rt_team_default_be",
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		eventWriter: stableTestSink{},
		cancelFn:    func() {},
	}

	cfg := &teamrunner.TeamConfig{Team: []phaseconfig.Phase{{Name: "work", Prompt: "work"}}}

	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
	go sup.runTeamChild(context.Background(), child, cfg, 0, 0, "", "", "", "", "", cli.DefaultBackend)

	select {
	case <-child.done:
	case <-time.After(5 * time.Second):
		t.Fatal("runTeamChild did not complete within timeout")
	}

	if capturedBackend != cli.DefaultBackend {
		t.Fatalf("team child backend = %q, want %q", capturedBackend, cli.DefaultBackend)
	}
}

// TestTeamChildReceivesExplicitBackend verifies that an explicitly supplied
// backend is propagated unchanged through runTeamChild.
func TestTeamChildReceivesExplicitBackend(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: -1,
		scripts: []stableScriptedAttempt{{
			sessionID: "ses_team_explicit",
			events:    []stableScriptedEvent{{event: events.Event{Event: "session.end", SessionID: "ses_team_explicit", Fields: map[string]any{"stop_reason": "end_turn"}}}},
		}},
	}

	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-team-explicit-backend.sock",
		MaxRuntimes:   1,
	})

	var capturedBackend string
	sup.newProviderFunc = func(_ runtime.StartOptions, backend string) (runtime.Provider, error) {
		capturedBackend = backend
		return provider, nil
	}

	child := &childRuntime{
		id:          "rt_team_explicit_be",
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		eventWriter: stableTestSink{},
		cancelFn:    func() {},
	}

	cfg := &teamrunner.TeamConfig{Team: []phaseconfig.Phase{{Name: "work", Prompt: "work"}}}

	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
	go sup.runTeamChild(context.Background(), child, cfg, 0, 0, "", "", "", "", "", "agy")

	select {
	case <-child.done:
	case <-time.After(5 * time.Second):
		t.Fatal("runTeamChild did not complete within timeout")
	}

	if capturedBackend != "agy" {
		t.Fatalf("team child backend = %q, want agy", capturedBackend)
	}
}

// TestSpawnDirectPathUsesResolvedBackend exercises the non-loop/team spawn path
// to confirm that an empty params.Backend resolves to cli.DefaultBackend and
// that value is passed to newProviderFunc.
func TestSpawnDirectPathUsesResolvedBackend(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-direct-resolved-backend.sock",
		MaxRuntimes:   2,
	})

	var capturedBackend string
	provider := &stableFakeProvider{events: make(chan events.Event, 1)}
	sup.newProviderFunc = func(_ runtime.StartOptions, backend string) (runtime.Provider, error) {
		capturedBackend = backend
		return provider, nil
	}

	_, err := sup.spawn(SpawnParams{
		Prompt: "test direct",
		Dir:    t.TempDir(),
		// No Backend specified — should resolve to cli.DefaultBackend.
	})
	if err != nil {
		t.Fatalf("spawn direct with no backend: %v", err)
	}
	if capturedBackend != cli.DefaultBackend {
		t.Fatalf("direct spawn backend = %q, want %q", capturedBackend, cli.DefaultBackend)
	}
}

// TestSpawnDirectPathPreservesExplicitBackend confirms that a non-empty
// params.Backend survives the spawn path unchanged.
func TestSpawnDirectPathPreservesExplicitBackend(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-direct-explicit-backend.sock",
		MaxRuntimes:   2,
	})

	var capturedBackend string
	provider := &stableFakeProvider{events: make(chan events.Event, 1)}
	sup.newProviderFunc = func(_ runtime.StartOptions, backend string) (runtime.Provider, error) {
		capturedBackend = backend
		return provider, nil
	}

	_, err := sup.spawn(SpawnParams{
		Prompt:  "test direct",
		Dir:     t.TempDir(),
		Backend: "gemini-acp",
	})
	if err != nil {
		t.Fatalf("spawn direct with explicit backend: %v", err)
	}
	if capturedBackend != "gemini-acp" {
		t.Fatalf("direct spawn backend = %q, want gemini-acp", capturedBackend)
	}
}

func TestWorkflowManagerLazyConstruction(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), "wfroot") // path that does not exist yet
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/lazy-wf.sock", WorkflowRoot: root})
	if sup.workflowMgr != nil {
		t.Fatal("workflow manager constructed eagerly")
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("workflow root exists before any workflow use: %v", err)
	}
	mgr := sup.workflowManager()
	if mgr == nil {
		t.Fatal("workflowManager returned nil")
	}
	if sup.workflowMgr == nil {
		t.Fatal("manager not cached after construction")
	}
	if sup.workflowManager() != mgr {
		t.Fatal("workflowManager not idempotent")
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("manager construction created workflow root: %v", err)
	}
}

func TestLazyWorkflowHandlerForwardsToManager(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/lazy-fwd.sock", WorkflowRoot: filepath.Join(t.TempDir(), "wfroot")})
	_, err := (lazyWorkflowHandler{sup}).WorkflowStatus("wf-missing")
	if err == nil || !strings.Contains(err.Error(), "workflow not found") {
		t.Fatalf("lazy handler forward err = %v, want workflow not found", err)
	}
	if sup.workflowMgr == nil {
		t.Fatal("forwarding a workflow method did not construct the manager")
	}
}

// stageTerminalChildComposition pre-stages a durable composition state a
// supervisor would find after a crash: a parent parked awaiting_child on a
// durable claim whose composed child is already terminal (completed with the
// mapped outcome). It returns the parent and child workflow IDs.
func stageTerminalChildComposition(t *testing.T, root string) (parentID, childID string) {
	t.Helper()
	stage := workflow.New(root)
	if err := stage.CreateRoot(); err != nil {
		t.Fatalf("CreateRoot: %v", err)
	}
	child := workflow.Template{
		SchemaVersion:    1,
		TemplateID:       "wfres-child",
		TemplateVersion:  "1",
		EntryNodes:       []workflow.NodeID{"start"},
		Nodes:            []workflow.NodeDefinition{{ID: "start", Action: workflow.Action{Kind: workflow.ActionManual, Manual: &workflow.ManualAction{Instructions: "do"}}}},
		TerminalOutcomes: []workflow.OutcomeName{"done"},
	}
	parent := workflow.Template{
		SchemaVersion:   1,
		TemplateID:      "wfres-parent",
		TemplateVersion: "1",
		EntryNodes:      []workflow.NodeID{"spawn"},
		Nodes: []workflow.NodeDefinition{{
			ID: "spawn",
			Action: workflow.Action{Kind: workflow.ActionWorkflow, Workflow: &workflow.WorkflowAction{
				TemplateID:      "wfres-child",
				TemplateVersion: "1",
				ChildKey:        "c1",
				OutcomeMap:      map[workflow.OutcomeName]workflow.OutcomeName{"done": "done"},
			}},
		}},
		TerminalOutcomes: []workflow.OutcomeName{"done"},
	}
	for _, tmpl := range []workflow.Template{child, parent} {
		if err := stage.StoreTemplate(tmpl.TemplateID, tmpl.TemplateVersion, tmpl); err != nil {
			t.Fatalf("StoreTemplate %s: %v", tmpl.TemplateID, err)
		}
	}
	m := workflow.NewManager(stage)
	payload, err := json.Marshal(map[string]string{"template_id": "wfres-parent", "template_version": "1"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	out, err := m.WorkflowInstantiate(payload)
	if err != nil {
		t.Fatalf("WorkflowInstantiate: %v", err)
	}
	parentID = out.(map[string]any)["workflow_id"].(string)
	childID = string(workflow.DeriveChildWorkflowID(workflow.WorkflowID(parentID), "spawn", "c1"))

	inspect := func(id string) map[string]any {
		t.Helper()
		res, err := m.WorkflowInspect(id)
		if err != nil {
			t.Fatalf("WorkflowInspect %s: %v", id, err)
		}
		mm, ok := res.(map[string]any)
		if !ok {
			t.Fatalf("inspect %s result = %#v, want map", id, res)
		}
		return mm
	}
	activationFor := func(id, node string) workflow.Activation {
		t.Helper()
		acts := inspect(id)["activations"].([]workflow.Activation)
		for _, a := range acts {
			if string(a.NodeID) == node {
				return a
			}
		}
		t.Fatalf("activation for node %q of %s not found: %+v", node, id, acts)
		return workflow.Activation{}
	}
	apply := func(wfID string, cmd workflow.Command) {
		t.Helper()
		if _, err := stage.ApplyCommand(workflow.WorkflowID(wfID), cmd); err != nil {
			t.Fatalf("%s: %v", cmd.Kind, err)
		}
	}

	// Parent: claim -> start -> durable child attach (parked awaiting_child).
	pact := activationFor(parentID, "spawn")
	now := time.Now().UTC()
	apply(parentID, workflow.Command{
		Kind:             workflow.CommandClaim,
		ExpectedRevision: inspect(parentID)["revision"].(int64),
		IdempotencyKey:   "wfres-claim",
		Identity:         workflow.ExecutionIdentity{WorkflowID: workflow.WorkflowID(parentID), NodeID: "spawn", ActivationID: pact.ID},
		LeaseID:          "wfres-lease",
		Actor:            "alice",
		Lease:            &workflow.Lease{ID: "wfres-lease", ActivationID: pact.ID, Owner: "alice", AcquiredAt: now, ExpiresAt: now.Add(time.Hour)},
	})
	apply(parentID, workflow.Command{
		Kind:             workflow.CommandStart,
		ExpectedRevision: inspect(parentID)["revision"].(int64),
		IdempotencyKey:   "wfres-start",
		Identity:         workflow.ExecutionIdentity{WorkflowID: workflow.WorkflowID(parentID), NodeID: "spawn", ActivationID: pact.ID, AttemptID: "wfres-att-1"},
		LeaseID:          "wfres-lease",
	})
	apply(parentID, workflow.Command{
		Kind:             workflow.CommandChildAttach,
		ExpectedRevision: inspect(parentID)["revision"].(int64),
		IdempotencyKey:   "child-attach-wfres-att-1",
		Identity:         workflow.ExecutionIdentity{WorkflowID: workflow.WorkflowID(parentID), NodeID: "spawn", ActivationID: pact.ID, AttemptID: "wfres-att-1"},
		LeaseID:          "wfres-lease",
	})
	if act := activationFor(parentID, "spawn"); act.Status != workflow.ActivationAwaitingChild {
		t.Fatalf("pre-state: parent spawn status = %q, want awaiting_child", act.Status)
	}

	// Child: claim -> start -> complete with the terminal outcome.
	cact := activationFor(childID, "start")
	apply(childID, workflow.Command{
		Kind:             workflow.CommandClaim,
		ExpectedRevision: inspect(childID)["revision"].(int64),
		IdempotencyKey:   "wfres-child-claim",
		Identity:         workflow.ExecutionIdentity{WorkflowID: workflow.WorkflowID(childID), NodeID: "start", ActivationID: cact.ID},
		LeaseID:          "wfres-child-lease",
		Actor:            "bob",
		Lease:            &workflow.Lease{ID: "wfres-child-lease", ActivationID: cact.ID, Owner: "bob", AcquiredAt: now, ExpiresAt: now.Add(time.Hour)},
	})
	apply(childID, workflow.Command{
		Kind:             workflow.CommandStart,
		ExpectedRevision: inspect(childID)["revision"].(int64),
		IdempotencyKey:   "wfres-child-start",
		Identity:         workflow.ExecutionIdentity{WorkflowID: workflow.WorkflowID(childID), NodeID: "start", ActivationID: cact.ID, AttemptID: "wfres-child-att-1"},
		LeaseID:          "wfres-child-lease",
	})
	apply(childID, workflow.Command{
		Kind:             workflow.CommandComplete,
		ExpectedRevision: inspect(childID)["revision"].(int64),
		IdempotencyKey:   "wfres-child-complete",
		Identity:         workflow.ExecutionIdentity{WorkflowID: workflow.WorkflowID(childID), NodeID: "start", ActivationID: cact.ID, AttemptID: "wfres-child-att-1"},
		LeaseID:          "wfres-child-lease",
		Outcome:          "done",
	})
	if st := func() workflow.WorkflowStatus {
		cres, err := m.WorkflowInspect(childID)
		if err != nil {
			t.Fatalf("WorkflowInspect %s: %v", childID, err)
		}
		return cres.(map[string]any)["instance"].(workflow.WorkflowInstance).Status
	}(); st != workflow.WorkflowCompleted {
		t.Fatalf("pre-state: child status = %q, want completed", st)
	}
	return parentID, childID
}

// TestWorkflowManagerStartupResumesAwaitingChildren proves the startup
// composition resume is wired into workflowManager's first construction: a
// pre-staged durable state (a parent parked awaiting_child whose child is
// already terminal) is resolved by the best-effort resume hook on the first
// workflowManager() call, before any normal workflow operation.
func TestWorkflowManagerStartupResumesAwaitingChildren(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), "wfroot")
	parentID, childID := stageTerminalChildComposition(t, root)

	sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "wf-startup-resume"), WorkflowRoot: root})
	mgr := sup.workflowManager() // first construction: the startup resume runs here
	if mgr == nil || sup.workflowMgr != mgr {
		t.Fatalf("workflowManager = %v, sup.workflowMgr = %v, want the same cached manager", mgr, sup.workflowMgr)
	}

	// The startup resume resolved the parent: the spawn activation left
	// awaiting_child (the terminal child's mapped outcome was replayed) and
	// the single-node parent completed with the terminal outcome.
	res, err := mgr.WorkflowInspect(parentID)
	if err != nil {
		t.Fatalf("WorkflowInspect parent: %v", err)
	}
	mm := res.(map[string]any)
	inst := mm["instance"].(workflow.WorkflowInstance)
	if inst.Status != workflow.WorkflowCompleted {
		t.Fatalf("parent status after startup resume = %q, want completed", inst.Status)
	}
	acts := mm["activations"].([]workflow.Activation)
	for _, a := range acts {
		if string(a.NodeID) == "spawn" {
			if a.Status == workflow.ActivationAwaitingChild {
				t.Fatalf("parent spawn still awaiting_child after startup resume: %+v", a)
			}
			if a.Status != workflow.ActivationSatisfied {
				t.Fatalf("parent spawn status after startup resume = %q, want satisfied", a.Status)
			}
			break
		}
	}
	// The child is untouched by the resume.
	cres, err := mgr.WorkflowInspect(childID)
	if err != nil {
		t.Fatalf("WorkflowInspect child: %v", err)
	}
	if cst := cres.(map[string]any)["instance"].(workflow.WorkflowInstance).Status; cst != workflow.WorkflowCompleted {
		t.Fatalf("child status after startup resume = %q, want completed (untouched)", cst)
	}
}

func TestResolveWorkflowRoot(t *testing.T) {
	base := t.TempDir()
	cfgRoot := filepath.Join(base, "cfg", "root")
	xdgRoot := filepath.Join(base, "xdg")
	homeRoot := filepath.Join(base, "home")
	tests := []struct {
		name       string
		configured string
		xdg        string
		home       string
		want       string
	}{
		{"configured wins", cfgRoot, xdgRoot, homeRoot, cfgRoot},
		{"xdg default", "", xdgRoot, "", filepath.Join(xdgRoot, "avenor", "workflows")},
		{"home fallback", "", "", homeRoot, filepath.Join(homeRoot, ".avenor", "workflows")},
		{"degenerate", "", "", "", filepath.Join("avenor", "workflows")},
		{"relative xdg ignored", "", "rel/state", homeRoot, filepath.Join(homeRoot, ".avenor", "workflows")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("XDG_STATE_HOME", tt.xdg)
			t.Setenv("HOME", tt.home)
			t.Setenv("USERPROFILE", tt.home)
			if tt.xdg == "" && tt.home == "" {
				if u, err := os.UserHomeDir(); err == nil && u != "" {
					t.Skipf("os.UserHomeDir resolves %q without HOME; the fallback is unreachable here", u)
				}
			}
			if got := resolveWorkflowRoot(tt.configured); got != tt.want {
				t.Fatalf("resolveWorkflowRoot(%q) = %q, want %q", tt.configured, got, tt.want)
			}
		})
	}
}

// TestWorkflowRunChildRecordsFailedTermination verifies the direct-run
// termination hook records a plain failure as AttemptFailed.
func TestWorkflowRunChildRecordsFailedTermination(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: 0,
		scripts: []stableScriptedAttempt{{
			sessionID: "ses_wf_fail",
			events: []stableScriptedEvent{{event: events.Event{
				Event:     "session.end",
				SessionID: "ses_wf_fail",
				Fields:    map[string]any{"stop_reason": "refusal"},
			}}},
		}},
	}
	ctx, cancel := context.WithCancel(context.Background())
	child := &childRuntime{
		id:           "rt_wf_fail",
		workflowID:   "wf1",
		nodeID:       "start",
		activationID: "act1",
		attemptID:    "att2",
		provider:     provider,
		session:      runtime.Session{SessionID: "ses_wf_fail"},
		eventWriter:  stableTestSink{},
		lifecycleCtx: ctx,
		cancelFn:     cancel,
		done:         make(chan struct{}),
		promptCh:     make(chan struct{}, 1),
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-wf-fail.sock", MaxRuntimes: 1})
	defer func() { _ = sup.broker.Stop() }()

	var mu sync.Mutex
	var called bool
	var gotStatus workflow.AttemptStatus
	child.onWorkflowTerminate = func(status workflow.AttemptStatus, _, _ string) {
		mu.Lock()
		called = true
		gotStatus = status
		mu.Unlock()
	}

	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	go sup.runChild(ctx, child, "hello", 0, 0)
	waitForStableDone(t, child)

	mu.Lock()
	wasCalled, status := called, gotStatus
	mu.Unlock()
	if !wasCalled {
		t.Fatal("workflow child did not record termination on failed run")
	}
	if status != workflow.AttemptFailed {
		t.Fatalf("workflow termination status = %s, want failed", status)
	}
}

// TestWorkflowMarkerForKind pins the action-level marker evidence recorded on
// a workflow attempt at termination: loop/team record the action-declared
// constant as MarkerKind (the aggregate RunResult does not expose the
// terminal marker directive/label), direct runs have no marker, and the label
// is dropped for all kinds.
func TestWorkflowMarkerForKind(t *testing.T) {
	t.Parallel()
	tests := []struct {
		kind                workflow.ActionKind
		wantKind, wantLabel string
	}{
		{workflow.ActionRun, "", ""},
		{workflow.ActionLoop, "loop", ""},
		{workflow.ActionTeam, "team", ""},
	}
	for _, tt := range tests {
		kind, label := workflowMarkerForKind(tt.kind)
		if kind != tt.wantKind || label != tt.wantLabel {
			t.Fatalf("workflowMarkerForKind(%s) = %q/%q, want %q/%q", tt.kind, kind, label, tt.wantKind, tt.wantLabel)
		}
	}
}

// TestWorkflowLoopChildRecordsTermination mirrors
// TestWorkflowRunChildRecordsFailedTermination for the loop child: a loop
// child carrying workflow identity fires the termination callback with
// AttemptSucceeded when the loop completes cleanly.
func TestWorkflowLoopChildRecordsTermination(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: -1,
		scripts: []stableScriptedAttempt{{
			sessionID: "ses_wf_loop",
			events: []stableScriptedEvent{{event: events.Event{
				Event:     "session.end",
				SessionID: "ses_wf_loop",
				Fields:    map[string]any{"stop_reason": "end_turn"},
			}}},
		}},
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-wf-loop-term.sock", MaxRuntimes: 1})
	defer func() { _ = sup.broker.Stop() }()
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) { return provider, nil }
	ctx, cancel := context.WithCancel(context.Background())
	child := &childRuntime{
		id:           "rt_wf_loop_term",
		workflowID:   "wf1",
		nodeID:       "start",
		activationID: "act1",
		attemptID:    "att2",
		done:         make(chan struct{}),
		promptCh:     make(chan struct{}, 1),
		eventWriter:  stableTestSink{},
		cancelFn:     cancel,
	}

	var mu sync.Mutex
	var called bool
	var gotStatus workflow.AttemptStatus
	child.onWorkflowTerminate = func(status workflow.AttemptStatus, _, _ string) {
		mu.Lock()
		called = true
		gotStatus = status
		mu.Unlock()
	}

	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
	go sup.runLoopChild(ctx, child, &looprunner.LoopConfig{MaxIterations: 1, Pre: []phaseconfig.Phase{{Name: "work", Prompt: "work"}}}, 60, 0, "", "", "", "", "", "")
	waitForStableDone(t, child)

	mu.Lock()
	wasCalled, status := called, gotStatus
	mu.Unlock()
	if !wasCalled {
		t.Fatal("workflow loop child did not record termination on clean run")
	}
	if status != workflow.AttemptSucceeded {
		t.Fatalf("workflow loop termination status = %s, want succeeded", status)
	}
}

// TestWorkflowLoopExecutorRegistered proves the loop action is wired into the
// supervisor's workflow manager: a start command for a loop action reaches the
// loop executor (spawn fails loading the missing loop file) instead of being
// rejected as an unsupported/unregistered executor.
func TestWorkflowLoopExecutorRegistered(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-wf-loop-reg.sock", MaxRuntimes: 1, WorkflowRoot: filepath.Join(t.TempDir(), "wfroot")})
	mgr := sup.workflowManager()
	const loopTemplate = `{
  "schema_version": 1,
  "template_id": "loop-reg",
  "template_version": "1",
  "entry_nodes": ["start"],
  "nodes": [{"id": "start", "action": {"type": "loop", "loop_file": "missing.json"}}],
  "terminal_outcomes": ["done"]
}`
	if _, err := mgr.WorkflowCreate([]byte(loopTemplate)); err != nil {
		t.Fatalf("WorkflowCreate: %v", err)
	}
	inst, err := mgr.WorkflowInstantiate([]byte(`{"template_id": "loop-reg", "template_version": "1"}`))
	if err != nil {
		t.Fatalf("WorkflowInstantiate: %v", err)
	}
	wfID, _ := inst.(map[string]any)["workflow_id"].(string)
	if wfID == "" {
		t.Fatalf("instantiate result missing workflow_id: %#v", inst)
	}
	insp, err := mgr.WorkflowInspect(wfID)
	if err != nil {
		t.Fatalf("WorkflowInspect: %v", err)
	}
	acts, ok := insp.(map[string]any)["activations"].([]workflow.Activation)
	if !ok || len(acts) == 0 {
		t.Fatalf("inspect activations = %#v, want one activation", insp.(map[string]any)["activations"])
	}
	actID := string(acts[0].ID)

	mustMarshal := func(v map[string]any) []byte {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		return data
	}
	claim, err := mgr.WorkflowCommand(wfID, mustMarshal(map[string]any{
		"op": "claim", "node_id": "start", "activation_id": actID, "actor": "alice",
	}))
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	cm := claim.(map[string]any)
	_, err = mgr.WorkflowCommand(wfID, mustMarshal(map[string]any{
		"op": "start", "node_id": "start", "activation_id": actID,
		"lease_id": cm["lease_id"], "owner_token": cm["owner_token"],
	}))
	if err == nil {
		t.Fatal("start succeeded, want the loop executor's missing-loop-file spawn error")
	}
	if strings.Contains(err.Error(), "unsupported") || strings.Contains(err.Error(), "not registered") {
		t.Fatalf("loop executor not registered: %v", err)
	}
	if !strings.Contains(err.Error(), "load loop config") {
		t.Fatalf("start error = %v, want loop executor spawn (load loop config) error", err)
	}
}

// TestWorkflowTeamChildRecordsTermination mirrors
// TestWorkflowLoopChildRecordsTermination for the team child: a team child
// carrying workflow identity fires the termination callback with
// AttemptSucceeded when the team completes cleanly. The marker directive
// semantics are teamrunner-local (member exit/continue stay action-local);
// only the aggregate terminal state reaches the kernel.
func TestWorkflowTeamChildRecordsTermination(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: -1,
		scripts: []stableScriptedAttempt{{
			sessionID: "ses_wf_team",
			events: []stableScriptedEvent{{event: events.Event{
				Event:     "session.end",
				SessionID: "ses_wf_team",
				Fields:    map[string]any{"stop_reason": "end_turn"},
			}}},
		}},
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-wf-team-term.sock", MaxRuntimes: 1})
	defer func() { _ = sup.broker.Stop() }()
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) { return provider, nil }
	ctx, cancel := context.WithCancel(context.Background())
	child := &childRuntime{
		id:           "rt_wf_team_term",
		workflowID:   "wf1",
		nodeID:       "start",
		activationID: "act1",
		attemptID:    "att2",
		done:         make(chan struct{}),
		promptCh:     make(chan struct{}, 1),
		eventWriter:  stableTestSink{},
		cancelFn:     cancel,
	}

	var mu sync.Mutex
	var called bool
	var gotStatus workflow.AttemptStatus
	child.onWorkflowTerminate = func(status workflow.AttemptStatus, _, _ string) {
		mu.Lock()
		called = true
		gotStatus = status
		mu.Unlock()
	}

	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
	go sup.runTeamChild(ctx, child, &teamrunner.TeamConfig{Team: []phaseconfig.Phase{{Name: "work", Prompt: "work"}}}, 60, 0, "", "", "", "", "", "")
	waitForStableDone(t, child)

	mu.Lock()
	wasCalled, status := called, gotStatus
	mu.Unlock()
	if !wasCalled {
		t.Fatal("workflow team child did not record termination on clean run")
	}
	if status != workflow.AttemptSucceeded {
		t.Fatalf("workflow team termination status = %s, want succeeded", status)
	}
}

// TestWorkflowTeamExecutorRegistered proves the team action is wired into the
// supervisor's workflow manager: a start command for a team action reaches the
// team executor (spawn fails loading the missing team file) instead of being
// rejected as an unsupported/unregistered executor.
func TestWorkflowTeamExecutorRegistered(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-wf-team-reg.sock", MaxRuntimes: 1, WorkflowRoot: filepath.Join(t.TempDir(), "wfroot")})
	mgr := sup.workflowManager()
	const teamTemplate = `{
  "schema_version": 1,
  "template_id": "team-reg",
  "template_version": "1",
  "entry_nodes": ["start"],
  "nodes": [{"id": "start", "action": {"type": "team", "team_file": "missing.json"}}],
  "terminal_outcomes": ["done"]
}`
	if _, err := mgr.WorkflowCreate([]byte(teamTemplate)); err != nil {
		t.Fatalf("WorkflowCreate: %v", err)
	}
	inst, err := mgr.WorkflowInstantiate([]byte(`{"template_id": "team-reg", "template_version": "1"}`))
	if err != nil {
		t.Fatalf("WorkflowInstantiate: %v", err)
	}
	wfID, _ := inst.(map[string]any)["workflow_id"].(string)
	if wfID == "" {
		t.Fatalf("instantiate result missing workflow_id: %#v", inst)
	}
	insp, err := mgr.WorkflowInspect(wfID)
	if err != nil {
		t.Fatalf("WorkflowInspect: %v", err)
	}
	acts, ok := insp.(map[string]any)["activations"].([]workflow.Activation)
	if !ok || len(acts) == 0 {
		t.Fatalf("inspect activations = %#v, want one activation", insp.(map[string]any)["activations"])
	}
	actID := string(acts[0].ID)

	mustMarshal := func(v map[string]any) []byte {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		return data
	}
	claim, err := mgr.WorkflowCommand(wfID, mustMarshal(map[string]any{
		"op": "claim", "node_id": "start", "activation_id": actID, "actor": "alice",
	}))
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	cm := claim.(map[string]any)
	_, err = mgr.WorkflowCommand(wfID, mustMarshal(map[string]any{
		"op": "start", "node_id": "start", "activation_id": actID,
		"lease_id": cm["lease_id"], "owner_token": cm["owner_token"],
	}))
	if err == nil {
		t.Fatal("start succeeded, want the team executor's missing-team-file spawn error")
	}
	if strings.Contains(err.Error(), "unsupported") || strings.Contains(err.Error(), "not registered") {
		t.Fatalf("team executor not registered: %v", err)
	}
	if !strings.Contains(err.Error(), "load team config") {
		t.Fatalf("start error = %v, want team executor spawn (load team config) error", err)
	}
}

// TestWorkflowMarkerEvidenceParity locks the Stage-8 "all three record the same
// attempt contract" requirement at the marker-evidence seam: run records no
// marker, and loop/team record the action-declared constant MarkerKind, with an
// empty label (the parsed terminal directive stays action-local and never
// becomes a kernel command).
func TestWorkflowMarkerEvidenceParity(t *testing.T) {
	t.Parallel()
	cases := map[workflow.ActionKind]struct{ kind, label string }{
		workflow.ActionRun:  {"", ""},
		workflow.ActionLoop: {"loop", ""},
		workflow.ActionTeam: {"team", ""},
	}
	for action, want := range cases {
		kind, label := workflowMarkerForKind(action)
		if kind != want.kind || label != want.label {
			t.Errorf("workflowMarkerForKind(%s) = (%q,%q), want (%q,%q)", action, kind, label, want.kind, want.label)
		}
	}
}

// A start that completes after shutdownManagedHTTPServers must not insert its
// server into the map — the process would outlive the supervisor. The
// shutdown-started guard tears the just-started server down instead.
func TestShutdownDuringInFlightStartDoesNotOrphanServer(t *testing.T) {
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-http-shutdown-race.sock",
		MaxRuntimes:   2,
	})

	started := make(chan *exec.Cmd, 1)
	gate := make(chan struct{})
	var healthServer *http.Server
	var fakeOnce sync.Once

	withFakeExec(t, func(name string, arg ...string) *exec.Cmd {
		fakeOnce.Do(func() { started <- exec.Command("sleep", "30") })
		// Block until the test has run shutdownManagedHTTPServers, then serve
		// the health endpoint so startHTTPServer returns promptly.
		<-gate
		for i, a := range arg {
			if a == "--port" && i+1 < len(arg) {
				mux := http.NewServeMux()
				mux.HandleFunc("/global/health", func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusOK)
				})
				healthServer = &http.Server{Addr: "127.0.0.1:" + arg[i+1], Handler: mux}
				go func() { _ = healthServer.ListenAndServe() }()
				break
			}
		}
		return exec.Command("sleep", "30")
	})
	t.Cleanup(func() {
		if healthServer != nil {
			_ = healthServer.Close()
		}
	})

	dir := t.TempDir()

	// getOrCreateHTTPServer releases the mutex while the start runs, so the
	// shutdown below observes an in-flight start.
	startDone := make(chan error, 1)
	go func() {
		_, err := sup.getOrCreateHTTPServer(dir)
		startDone <- err
	}()

	<-started
	sup.shutdownManagedHTTPServers()
	close(gate)

	var err error
	select {
	case err = <-startDone:
	case <-time.After(5 * time.Second):
		t.Fatal("getOrCreateHTTPServer never returned after shutdown")
	}
	if err == nil {
		t.Fatal("getOrCreateHTTPServer should fail once shutdown has begun")
	}

	sup.httpServerMu.Lock()
	ready, starting, shutdownStarted := len(sup.httpServers), len(sup.httpStarting), sup.httpShutdownStarted
	sup.httpServerMu.Unlock()
	if ready != 0 || starting != 0 || !shutdownStarted {
		t.Fatalf("after raced shutdown: ready=%d starting=%d shutdownStarted=%v, want empty maps and flag set", ready, starting, shutdownStarted)
	}
}

// A call that enters getOrCreateHTTPServer after shutdown has begun must not
// start a new server: the loop-entry shutdown check returns immediately
// instead of spawning a process the completion guard would only tear down
// after the full start duration.
func TestGetOrCreateHTTPServerReturnsErrorOnceShutdownStarted(t *testing.T) {
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-http-shutdown-entry.sock",
		MaxRuntimes:   2,
	})

	execCalled := false
	withFakeExec(t, func(name string, arg ...string) *exec.Cmd {
		execCalled = true
		return exec.Command("sleep", "30")
	})

	sup.httpServerMu.Lock()
	sup.httpShutdownStarted = true
	sup.httpServerMu.Unlock()

	_, err := sup.getOrCreateHTTPServer("/tmp/after-shutdown")
	if err == nil || !strings.Contains(err.Error(), "shutting down") {
		t.Fatalf("error = %v, want the shutting-down rejection", err)
	}
	if execCalled {
		t.Fatal("startHTTPServer ran after shutdown had begun")
	}

	sup.httpServerMu.Lock()
	defer sup.httpServerMu.Unlock()
	if len(sup.httpServers) != 0 || len(sup.httpStarting) != 0 {
		t.Fatalf("maps after rejected start: ready=%d starting=%d, want empty", len(sup.httpServers), len(sup.httpStarting))
	}
}

type seqCaptureSink struct {
	mu     sync.Mutex
	events []events.Event
}

func (s *seqCaptureSink) Write(ev events.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
	return nil
}

func (s *seqCaptureSink) Close() error { return nil }

// Regression: a runtime's event seq must stay monotonic across turns. Each
// turn used to build a fresh EventMetadata whose counter restarted at zero,
// so turn N+1's events looked like replays of turn N's to subscribers that
// dedup by (runtime_id, seq) — silently dropping every follow-up turn's
// session.end.
func TestRunChildEventSeqMonotonicAcrossTurns(t *testing.T) {
	t.Parallel()
	provider := &stableScriptedProvider{
		attempt: 0,
		scripts: []stableScriptedAttempt{
			{
				sessionID: "ses_0",
				events: []stableScriptedEvent{
					{event: events.Event{Event: "agent.status", SessionID: "ses_0", Fields: map[string]any{"phase": "working"}}},
					{event: events.Event{Event: "session.end", SessionID: "ses_0", Fields: map[string]any{"stop_reason": "end_turn"}}},
				},
			},
			{
				sessionID: "ses_1",
				events: []stableScriptedEvent{
					{event: events.Event{Event: "agent.status", SessionID: "ses_1", Fields: map[string]any{"phase": "working"}}},
					{event: events.Event{Event: "session.end", SessionID: "ses_1", Fields: map[string]any{"stop_reason": "end_turn"}}},
				},
			},
		},
	}
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-seq-monotonic.sock", MaxRuntimes: 1})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sink := &seqCaptureSink{}
	child := &childRuntime{
		id:          "rt_seq_monotonic",
		provider:    provider,
		session:     runtime.Session{SessionID: "ses_0"},
		eventWriter: sink,
		done:        make(chan struct{}),
		promptCh:    make(chan struct{}, 1),
		cancelFn:    cancel,
	}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: directAttemptClass})
	go sup.runChild(ctx, child, "first", 0, 0)

	waitForStableChild(t, child, func(active bool, completed bool, phase, phaseLabel string) bool {
		return !active && !completed && phase == "done"
	})
	if err := sup.RuntimePrompt(child.id, "follow up", ""); err != nil {
		t.Fatalf("RuntimePrompt: %v", err)
	}
	// The child still reports done from the first turn until the follow-up
	// starts, so wait for the second turn's session.end itself.
	deadline := time.Now().Add(5 * time.Second)
	for {
		sink.mu.Lock()
		ends := 0
		for _, ev := range sink.events {
			if ev.Event == "session.end" {
				ends++
			}
		}
		sink.mu.Unlock()
		if ends >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("captured %d session.end events after the follow-up, want 2", ends)
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	waitForStableDone(t, child)

	ends := 0
	var seqs []int64
	var runEnds int
	sink.mu.Lock()
	for _, ev := range sink.events {
		if ev.Event == "session.end" {
			ends++
			if kind, _ := ev.Fields["end_kind"].(string); kind == "run" {
				runEnds++
			}
			if seq, ok := events.Int64(ev.Fields["seq"]); ok {
				seqs = append(seqs, seq)
			}
		}
	}
	sink.mu.Unlock()
	// The cancel ends the parked runtime through the idle-end path, which
	// publishes the run's own terminal session.end (cancelled) to the same
	// sink, tagged end_kind=run so it is distinguishable from the two turns'
	// session ends.
	if ends != 3 || runEnds != 1 {
		t.Fatalf("captured %d session.end events (%d tagged as a run end), want 3 and one", ends, runEnds)
	}
	if len(seqs) != 3 || seqs[1] <= seqs[0] || seqs[2] <= seqs[1] {
		t.Fatalf("session.end seqs across turns = %v, want strictly increasing", seqs)
	}
}

// turnEndProvider emits agent.status + session.end per turn, robust to extra
// Start/Resume calls from the control-spawn path (unlike the attempt-indexed
// stableScriptedProvider).
type turnEndProvider struct {
	mu       sync.Mutex
	counter  int
	channels map[string]chan events.Event
}

func (p *turnEndProvider) open() (runtime.Session, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.counter++
	sessionID := fmt.Sprintf("ses_turn%d", p.counter)
	ch := make(chan events.Event, 2)
	ch <- events.Event{Event: "agent.status", SessionID: sessionID, Fields: map[string]any{"phase": "working"}}
	ch <- events.Event{Event: "session.end", SessionID: sessionID, Fields: map[string]any{"stop_reason": "end_turn"}}
	close(ch)
	if p.channels == nil {
		p.channels = make(map[string]chan events.Event)
	}
	p.channels[sessionID] = ch
	return runtime.Session{SessionID: sessionID}, nil
}

func (p *turnEndProvider) Start(context.Context, runtime.StartOptions) (runtime.Session, error) {
	return p.open()
}

func (p *turnEndProvider) Resume(context.Context, string) (runtime.Session, error) {
	return p.open()
}

func (p *turnEndProvider) Prompt(context.Context, string, string) error { return nil }

func (p *turnEndProvider) Events(_ context.Context, sessionID string) (<-chan events.Event, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ch := p.channels[sessionID]
	if ch == nil {
		return nil, fmt.Errorf("no event channel for %s", sessionID)
	}
	return ch, nil
}

func (p *turnEndProvider) Cancel(context.Context, string) error { return nil }

func (p *turnEndProvider) AnswerPermission(context.Context, string, string, runtime.PermissionResponse) error {
	return nil
}

func (p *turnEndProvider) Capabilities(context.Context) (runtime.Capabilities, error) {
	return runtime.Capabilities{}, nil
}

// waitControlSessionEnd reads the client event stream until count session.end
// events for runtimeID have been delivered, returning their seqs. It simulates
// a real subscriber: the max seq of every event seen for a runtime (any event
// type, matching the server's per-runtime dedup key) is tracked, and
// session.end events whose seq is at or below that max are treated as dropped.
// Fails the test if the stream stalls before count is reached.
func waitControlSessionEnd(t *testing.T, eventCh <-chan client.Event, runtimeID string, count int) []int64 {
	t.Helper()
	var seqs []int64
	var seen []string
	seenMax := make(map[string]int64)
	deadline := time.After(30 * time.Second)
	for len(seqs) < count {
		select {
		case ev, ok := <-eventCh:
			if !ok {
				t.Fatalf("event stream closed after %d/%d session.end events", len(seqs), count)
			}
			seen = append(seen, fmt.Sprintf("%s[rt=%s seq=%v]", ev.Event, ev.RuntimeID, ev.Raw["seq"]))
			if seq, hasSeq := events.Int64(ev.Raw["seq"]); hasSeq && ev.RuntimeID != "" {
				if ev.Event == "session.end" && ev.RuntimeID == runtimeID && seq > seenMax[ev.RuntimeID] {
					seqs = append(seqs, seq)
				}
				if seq > seenMax[ev.RuntimeID] {
					seenMax[ev.RuntimeID] = seq
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for session.end %d/%d (got seqs %v, events seen: %v)", len(seqs), count, seqs, seen)
		}
	}
	return seqs
}

// runControlTurnsTest starts a supervisor with a control server, subscribes a
// client, spawns a runtime, and collects one session.end seq per turn across
// turns turns. After each turn except the last it calls betweenTurn (if set)
// before prompting the next turn. Returns the delivered session.end seqs.
func runControlTurnsTest(t *testing.T, turns int, betweenTurn func(turn int, sup *Supervisor, c *client.Client, runtimeID string)) []int64 {
	t.Helper()
	// A short socket path keeps the control socket under the unix socket path
	// limit; the test temporary directory is longer than it.
	socketPath := newStableSocketPath(t, "ctrl-turns")

	provider := &turnEndProvider{}

	sup := newTestSupervisor(t, Config{ControlSocket: socketPath, MaxRuntimes: 10})
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		return provider, nil
	}
	if err := sup.control.Start(socketPath); err != nil {
		t.Fatalf("start control server: %v", err)
	}
	defer sup.control.Stop()

	c, err := client.Dial(socketPath)
	if err != nil {
		t.Fatalf("dial control socket: %v", err)
	}
	defer c.Close()
	attachOwnerForTest(t, c, socketPath)

	// Subscribe before spawning so no turn's events are missed.
	if err := c.Call("subscribe", nil, nil); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	eventCh := c.Events()

	spawnResult, err := c.Spawn(map[string]any{"prompt": "turn 0", "dir": ".", "backend": "poo"})
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	runtimeID, _ := spawnResult["runtime_id"].(string)
	if runtimeID == "" {
		t.Fatalf("spawn result missing runtime_id: %v", spawnResult)
	}

	var seqs []int64
	for turn := 0; turn < turns; turn++ {
		turnSeqs := waitControlSessionEnd(t, eventCh, runtimeID, 1)
		seqs = append(seqs, turnSeqs...)
		if turn < turns-1 {
			if betweenTurn != nil {
				betweenTurn(turn, sup, c, runtimeID)
			}
			if err := c.Prompt(runtimeID, fmt.Sprintf("follow up %d", turn+1)); err != nil {
				t.Fatalf("prompt turn %d: %v", turn+1, err)
			}
		}
	}
	return seqs
}

// Integration: a control-stream subscriber must receive every turn's
// session.end when a runtime is prompted more than once. Before the
// cross-turn seq fix, turn N+1's events carried seqs at or below turn N's and
// the subscriber dedup silently dropped the whole turn, including session.end.
func TestControlSubscribeDeliversSessionEndAcrossTurns(t *testing.T) {
	t.Parallel()
	seqs := runControlTurnsTest(t, 3, nil)

	if len(seqs) != 3 {
		t.Fatalf("delivered %d session.end events, want 3", len(seqs))
	}
	for i := 1; i < len(seqs); i++ {
		if seqs[i] <= seqs[i-1] {
			t.Fatalf("session.end seqs across turns = %v, want strictly increasing", seqs)
		}
	}
}

// Regression for the seq-authority unification: supervisor-level events that
// bypass the runtime writer (avenor.error, child.question, synthetic
// session.end) are stamped by the control server's canonical event state.
// Before unification, those stamps never advanced the runtime's own counter,
// so a control-stamped event published between turns made turn N+1's events
// carry seqs at or below the subscriber's seen-max — silently dropping the
// whole turn. With one shared counter, every turn delivers.
func TestControlStampedEventsBetweenTurnsKeepSeqMonotonic(t *testing.T) {
	t.Parallel()
	seqs := runControlTurnsTest(t, 2, func(turn int, sup *Supervisor, c *client.Client, runtimeID string) {
		// Simulate the supervisor's control-stamped emissions (error,
		// child.question, synthetic session.end) landing between turns.
		for i := 0; i < 3; i++ {
			sup.control.PublishEvent(events.Event{
				Event: "avenor.error",
				Fields: map[string]any{
					"runtime_id": runtimeID,
					"message":    fmt.Sprintf("boom %d", i),
					"source":     "error",
				},
			})
		}
	})

	if len(seqs) != 2 {
		t.Fatalf("delivered %d session.end events, want 2", len(seqs))
	}
	if seqs[1] <= seqs[0] {
		t.Fatalf("session.end seqs across turns = %v, want strictly increasing", seqs)
	}
}

// TestSubscribeRuntimeOnlyReceivesSessionEnd pins issue #262: a client that
// calls only SubscribeRuntime — never an explicit subscribe — must still be
// registered with the control server's subscriber set and receive session.end
// for the runtime it prompts. Before the client-side auto-subscribe, this
// scenario hung waiting for events that were never delivered.
func TestSubscribeRuntimeOnlyReceivesSessionEnd(t *testing.T) {
	t.Parallel()
	socketPath := newStableSocketPath(t, "subscribe-runtime")

	provider := &turnEndProvider{}

	sup := newTestSupervisor(t, Config{ControlSocket: socketPath, MaxRuntimes: 10})
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		return provider, nil
	}
	if err := sup.control.Start(socketPath); err != nil {
		t.Fatalf("start control server: %v", err)
	}
	defer sup.control.Stop()

	c, err := client.Dial(socketPath)
	if err != nil {
		t.Fatalf("dial control socket: %v", err)
	}
	defer c.Close()
	attachOwnerForTest(t, c, socketPath)

	spawnResult, err := c.Spawn(map[string]any{"prompt": "turn 0", "dir": ".", "backend": "poo"})
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	runtimeID, _ := spawnResult["runtime_id"].(string)
	if runtimeID == "" {
		t.Fatalf("spawn result missing runtime_id: %v", spawnResult)
	}

	// Turn 0's session.end may fire before the subscription exists, so
	// subscribe (with no explicit subscribe call) and then prompt a follow-up
	// turn whose session.end must arrive on the runtime-filtered channel.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	eventCh := c.SubscribeRuntime(ctx, runtimeID)

	if err := c.Prompt(runtimeID, "follow up"); err != nil {
		t.Fatalf("prompt: %v", err)
	}

	for {
		select {
		case ev, ok := <-eventCh:
			if !ok {
				t.Fatal("event channel closed before session.end was delivered")
			}
			if ev.Event == "session.end" && ev.RuntimeID == runtimeID {
				return
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("timed out waiting for session.end for runtime %s", runtimeID)
		}
	}
}

// TestStartHTTPServerScrubsTheParentCredential pins the agent-host boundary:
// opencode serve must not inherit the supervisor's environment whole, or it
// carries the parent-link credential into a process that only serves the
// workspace.
func TestStartHTTPServerScrubsTheParentCredential(t *testing.T) {
	sup := newTestSupervisor(t, Config{
		ControlSocket: "/tmp/test-http-server-scrub.sock",
		MaxRuntimes:   2,
	})

	t.Setenv(token.EnvBrokerParentToken, "parent-secret")
	var capturedCmd *exec.Cmd
	withFakeExec(t, func(name string, arg ...string) *exec.Cmd {
		cmd := exec.Command("false")
		capturedCmd = cmd
		return cmd
	})

	// The fake exec fails to start; the assertion below is on the captured
	// command's environment, not on a successful serve.
	_, _ = sup.getOrCreateHTTPServer("/tmp/scrub-test-dir")
	if capturedCmd == nil {
		t.Fatal("httpExecCommand was not called")
	}
	for _, entry := range capturedCmd.Env {
		if strings.HasPrefix(entry, token.EnvBrokerParentToken+"=") {
			t.Fatalf("cmd.Env carries the parent-link credential: %q", entry)
		}
	}
	if len(capturedCmd.Env) == 0 {
		t.Fatal("cmd.Env is empty: the scrub dropped the whole environment")
	}
}

// TestRecordWorkflowTerminationCarriesStopReason pins the wiring between the
// child's terminal state and the workflow attempt fact: the stop reason comes
// from the child's observed session.end (falling back to the exit-code map),
// and the bounded error excerpt comes from the child's last error event, so an
// auth_rejected turn reaches the workflow events and inspect output.
func TestRecordWorkflowTerminationCarriesStopReason(t *testing.T) {
	s := &Supervisor{}
	child := &childRuntime{workflowID: "wf-1"}
	type termination struct {
		status     workflow.AttemptStatus
		stopReason string
		errorText  string
	}
	var got []termination
	child.onWorkflowTerminate = func(status workflow.AttemptStatus, stopReason, errorText string) {
		got = append(got, termination{status, stopReason, errorText})
	}

	// A provider-auth failure: exit code 8, the observed session.end reason,
	// and the bounded error text captured from the error event path.
	child.mu.Lock()
	child.exitCode = 8
	child.lastStopReason = "auth_rejected"
	child.lastErrorText = "turn failed for session 01a1f083: Your authentication token has expired. Please try refreshing it."
	child.mu.Unlock()
	s.recordWorkflowTermination(child, false, context.Background())
	if len(got) != 1 {
		t.Fatalf("terminations = %d, want 1", len(got))
	}
	if got[0].status != workflow.AttemptFailed {
		t.Fatalf("status = %s, want failed", got[0].status)
	}
	if got[0].stopReason != "auth_rejected" {
		t.Fatalf("stop reason = %q, want auth_rejected", got[0].stopReason)
	}
	if !strings.Contains(got[0].errorText, "authentication token has expired") {
		t.Fatalf("error text = %q, want the provider's auth failure text", got[0].errorText)
	}

	// With no observed session.end, the exit-code map names the reason: a
	// quota-exhausted exit (6) records quota_exhausted.
	got = nil
	child.mu.Lock()
	child.exitCode = 6
	child.lastStopReason = ""
	child.mu.Unlock()
	s.recordWorkflowTermination(child, false, context.Background())
	if len(got) != 1 || got[0].stopReason != runtime.QuotaExhaustedStopReason {
		t.Fatalf("stop reason from exit code = %+v, want %q", got, runtime.QuotaExhaustedStopReason)
	}
}

// TestFanoutCaptureAttemptsProviderErrorText drives the real capture path the
// feature depends on: an avenor.error event with the prompt source written
// through the fanout writer must land bounded on child.lastErrorText, and a
// cli-sourced diagnostic must not overwrite it.
func TestFanoutCaptureAttemptsProviderErrorText(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: "/tmp/test-fanout-error.sock", MaxRuntimes: 1})
	child := &childRuntime{id: "rt_err_capture", done: make(chan struct{}), promptCh: make(chan struct{}, 1)}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execRunning, attempts: 1, class: directAttemptClass})
	finishUnrunChildAtCleanup(t, sup, child)

	writer := &runtimeFanoutWriter{base: stableTestSink{}, runtimeID: child.id, child: child, supervisor: sup}
	if err := writer.Write(events.Event{Event: "avenor.error", Fields: map[string]any{
		"source": "prompt", "message": "prompt: turn failed for session 01a1f083: Your authentication token has expired. Please try refreshing it.",
	}}); err != nil {
		t.Fatalf("write prompt error: %v", err)
	}
	child.mu.Lock()
	got := child.lastErrorText
	child.mu.Unlock()
	if !strings.Contains(got, "authentication token has expired") {
		t.Fatalf("lastErrorText = %q, want the provider's auth failure text", got)
	}

	// A cli-sourced error on the same path must not replace the provider
	// excerpt the attempt records.
	if err := writer.Write(events.Event{Event: "avenor.error", Fields: map[string]any{
		"source": "permission", "message": "permission answer timed out",
	}}); err != nil {
		t.Fatalf("write cli error: %v", err)
	}
	child.mu.Lock()
	got = child.lastErrorText
	child.mu.Unlock()
	if !strings.Contains(got, "authentication token has expired") {
		t.Fatalf("lastErrorText after cli error = %q, want the provider text kept", got)
	}
}
