package looprunner

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/phaseconfig"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

func TestRunResumeFromPreviousUsesImmediatePriorPhase(t *testing.T) {
	cfg := &LoopConfig{
		MaxIterations: 2,
		Loop: []phaseconfig.Phase{
			{Name: "review", Prompt: "review"},
			{Name: "verify", Prompt: "verify", ResumeFromPrevious: true},
		},
	}

	var verifyPrevSessions []string
	result, err := Run(context.Background(), RunOptions{
		WorkDir:   t.TempDir(),
		RunID:     "run_1",
		EventSink: discardEventWriter{},
		Config:    cfg,
		PhaseAttempt: func(ctx context.Context, phase phaseconfig.Phase, attemptNum int, iteration int, prevSessionID string) (PhaseAttemptResult, error) {
			if phase.Name == "verify" {
				verifyPrevSessions = append(verifyPrevSessions, prevSessionID)
			}
			return PhaseAttemptResult{
				ExitCode:  0,
				SessionID: fmt.Sprintf("%s-session-%d", phase.Name, iteration),
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if result.ExitCode != 0 {
		t.Fatalf("ExitCode = %d, want 0", result.ExitCode)
	}
	want := []string{"review-session-1", "review-session-2"}
	if len(verifyPrevSessions) != len(want) {
		t.Fatalf("verify prev sessions = %#v, want %#v", verifyPrevSessions, want)
	}
	for i := range want {
		if verifyPrevSessions[i] != want[i] {
			t.Fatalf("verify prev sessions = %#v, want %#v", verifyPrevSessions, want)
		}
	}
}

func TestRunPreResumeFromPreviousThreadsSessionID(t *testing.T) {
	cfg := &LoopConfig{
		MaxIterations: 1,
		Pre: []phaseconfig.Phase{
			{Name: "review", Prompt: "review"},
			{Name: "orient", Prompt: "orient", ResumeFromPrevious: true},
		},
	}

	prevSessions := map[string]string{}
	_, err := Run(context.Background(), RunOptions{
		WorkDir:   t.TempDir(),
		RunID:     "run_1",
		EventSink: discardEventWriter{},
		Config:    cfg,
		PhaseAttempt: func(ctx context.Context, phase phaseconfig.Phase, attemptNum int, iteration int, prevSessionID string) (PhaseAttemptResult, error) {
			prevSessions[phase.Name] = prevSessionID
			return PhaseAttemptResult{ExitCode: 0, SessionID: phase.Name + "-session"}, nil
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if prevSessions["review"] != "" {
		t.Fatalf("review prevSessionID = %q, want empty", prevSessions["review"])
	}
	if prevSessions["orient"] != "review-session" {
		t.Fatalf("orient prevSessionID = %q, want %q", prevSessions["orient"], "review-session")
	}
}

func TestRunPostPhasesRunAfterLoop(t *testing.T) {
	cfg := &LoopConfig{
		MaxIterations: 2,
		Loop:          []phaseconfig.Phase{{Name: "work", Prompt: "work"}},
		Post:          []phaseconfig.Phase{{Name: "report", Prompt: "report"}},
	}

	var order []string
	_, err := Run(context.Background(), RunOptions{
		WorkDir:   t.TempDir(),
		RunID:     "run_1",
		EventSink: discardEventWriter{},
		Config:    cfg,
		PhaseAttempt: func(ctx context.Context, phase phaseconfig.Phase, attemptNum int, iteration int, prevSessionID string) (PhaseAttemptResult, error) {
			order = append(order, fmt.Sprintf("%s-%d", phase.Name, iteration))
			return PhaseAttemptResult{ExitCode: 0, SessionID: phase.Name + "-session"}, nil
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := []string{"work-1", "work-2", "report-0"}
	if len(order) != len(want) {
		t.Fatalf("phase order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("phase order = %v, want %v", order, want)
		}
	}
}

func TestRunPostPhasesRunAfterExitMarker(t *testing.T) {
	cfg := &LoopConfig{
		MaxIterations: 10,
		Loop:          []phaseconfig.Phase{{Name: "work", Prompt: "work"}},
		Post:          []phaseconfig.Phase{{Name: "report", Prompt: "report"}},
	}

	var order []string
	_, err := Run(context.Background(), RunOptions{
		WorkDir:   t.TempDir(),
		RunID:     "run_1",
		EventSink: discardEventWriter{},
		Config:    cfg,
		PhaseAttempt: func(ctx context.Context, phase phaseconfig.Phase, attemptNum int, iteration int, prevSessionID string) (PhaseAttemptResult, error) {
			order = append(order, fmt.Sprintf("%s-%d", phase.Name, iteration))
			r := PhaseAttemptResult{ExitCode: 0, SessionID: phase.Name + "-session"}
			if phase.Name == "work" {
				r.LoopDirective = "exit"
			}
			return r, nil
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := []string{"work-1", "report-0"}
	if len(order) != len(want) {
		t.Fatalf("phase order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("phase order = %v, want %v", order, want)
		}
	}
}

func TestRunPostPhasesSkippedOnAbort(t *testing.T) {
	cfg := &LoopConfig{
		MaxIterations: 10,
		Loop:          []phaseconfig.Phase{{Name: "work", Prompt: "work"}},
		Post:          []phaseconfig.Phase{{Name: "report", Prompt: "report"}},
	}

	var phases []string
	_, err := Run(context.Background(), RunOptions{
		WorkDir:   t.TempDir(),
		RunID:     "run_1",
		EventSink: discardEventWriter{},
		Config:    cfg,
		PhaseAttempt: func(ctx context.Context, phase phaseconfig.Phase, attemptNum int, iteration int, prevSessionID string) (PhaseAttemptResult, error) {
			phases = append(phases, phase.Name)
			return PhaseAttemptResult{ExitCode: 5, LoopDirective: "abort", SessionID: phase.Name + "-session"}, nil
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	for _, p := range phases {
		if p == "report" {
			t.Fatal("post phase ran after abort, expected it to be skipped")
		}
	}
}

func TestRunPostPhaseResumeFromPreviousThreadsSessionID(t *testing.T) {
	cfg := &LoopConfig{
		MaxIterations: 1,
		Loop:          []phaseconfig.Phase{{Name: "work", Prompt: "work"}},
		Post: []phaseconfig.Phase{
			{Name: "summarize", Prompt: "summarize"},
			{Name: "notify", Prompt: "notify", ResumeFromPrevious: true},
		},
	}

	prevSessions := map[string]string{}
	_, err := Run(context.Background(), RunOptions{
		WorkDir:   t.TempDir(),
		RunID:     "run_1",
		EventSink: discardEventWriter{},
		Config:    cfg,
		PhaseAttempt: func(ctx context.Context, phase phaseconfig.Phase, attemptNum int, iteration int, prevSessionID string) (PhaseAttemptResult, error) {
			prevSessions[phase.Name] = prevSessionID
			return PhaseAttemptResult{ExitCode: 0, SessionID: phase.Name + "-session"}, nil
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if prevSessions["summarize"] != "" {
		t.Fatalf("summarize prevSessionID = %q, want empty", prevSessions["summarize"])
	}
	if prevSessions["notify"] != "summarize-session" {
		t.Fatalf("notify prevSessionID = %q, want %q", prevSessions["notify"], "summarize-session")
	}
}

func TestRunPostPhasesEmitCorrectKind(t *testing.T) {
	cfg := &LoopConfig{
		MaxIterations: 1,
		Loop:          []phaseconfig.Phase{{Name: "work", Prompt: "work"}},
		Post:          []phaseconfig.Phase{{Name: "report", Prompt: "report"}},
	}

	sink := &recordingEventWriter{}
	_, err := Run(context.Background(), RunOptions{
		WorkDir:   t.TempDir(),
		RunID:     "run_1",
		EventSink: sink,
		Config:    cfg,
		PhaseAttempt: func(ctx context.Context, phase phaseconfig.Phase, attemptNum int, iteration int, prevSessionID string) (PhaseAttemptResult, error) {
			return PhaseAttemptResult{ExitCode: 0, SessionID: phase.Name + "-session"}, nil
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	kinds := map[string]string{}
	runKinds := map[string]string{}
	for _, ev := range sink.events {
		if ev.Event != "avenor.phase.start" && ev.Event != "avenor.phase.end" {
			continue
		}
		phase := ev.Fields["phase"].(string)
		runKinds[ev.Event+"|"+phase], _ = ev.Fields["run_kind"].(string)
		if ev.Event == "avenor.phase.start" {
			kinds[phase] = ev.Fields["kind"].(string)
		}
	}
	if kinds["work"] != "loop" {
		t.Fatalf("work kind = %q, want loop", kinds["work"])
	}
	if kinds["report"] != "post" {
		t.Fatalf("report kind = %q, want post", kinds["report"])
	}
	for _, phase := range []string{"work", "report"} {
		for _, name := range []string{"avenor.phase.start", "avenor.phase.end"} {
			if got := runKinds[name+"|"+phase]; got != "loop" {
				t.Fatalf("%s %s run_kind = %q, want loop", name, phase, got)
			}
		}
	}
	sessionIDs := map[string]string{}
	for _, ev := range sink.events {
		if ev.Event == "avenor.phase.end" {
			sessionIDs[ev.Fields["phase"].(string)], _ = ev.Fields["session_id"].(string)
		}
	}
	if sessionIDs["work"] != "work-session" {
		t.Fatalf("work phase.end session_id = %q, want work-session", sessionIDs["work"])
	}
	if sessionIDs["report"] != "report-session" {
		t.Fatalf("report phase.end session_id = %q, want report-session", sessionIDs["report"])
	}
}

func TestRunPhaseWithRetryOnlyRetriesTransientFailure(t *testing.T) {
	attempts := 0
	result, err := runPhaseWithRetry(context.Background(), func(ctx context.Context) (PhaseAttemptResult, error) {
		attempts++
		return PhaseAttemptResult{ExitCode: 5, SessionID: "ses_blocked"}, nil
	}, 3)
	if err != nil {
		t.Fatalf("runPhaseWithRetry() error = %v", err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
	if result.ExitCode != 5 || result.SessionID != "ses_blocked" {
		t.Fatalf("result = %+v, want blocked result", result)
	}
}

func TestRunSessionIDConflictIsFatalWithRetriesEnabled(t *testing.T) {
	attempts := 0
	result, err := Run(context.Background(), RunOptions{
		WorkDir:    t.TempDir(),
		RunID:      "run_conflict",
		EventSink:  &recordingEventWriter{},
		Config:     &LoopConfig{Pre: []phaseconfig.Phase{{Name: "conflict", Prompt: "conflict"}}, MaxIterations: 1},
		MaxRetries: 3,
		PhaseAttempt: func(context.Context, phaseconfig.Phase, int, int, string) (PhaseAttemptResult, error) {
			attempts++
			if attempts > 1 {
				return PhaseAttemptResult{ExitCode: 0, SessionID: "provisional-retry", StopReason: "end_turn"}, nil
			}
			return PhaseAttemptResult{ExitCode: 1, SessionID: "provisional", StopReason: runtime.SessionIDConflictStopReason}, nil
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want one fatal attempt", attempts)
	}
	if result.ExitCode != 1 || result.StopReason != runtime.SessionIDConflictStopReason || result.SessionID != "provisional" {
		t.Fatalf("result = %+v, want fatal session ID conflict", result)
	}
}

func TestRunEmitsRetryEventBeforeRetry(t *testing.T) {
	oldRetryAfter := phaseRetryAfter
	var waited []time.Duration
	phaseRetryAfter = func(delay time.Duration) <-chan time.Time {
		waited = append(waited, delay)
		ch := make(chan time.Time, 1)
		ch <- time.Now()
		return ch
	}
	t.Cleanup(func() { phaseRetryAfter = oldRetryAfter })

	sink := &recordingEventWriter{}
	attempts := 0
	result, err := Run(context.Background(), RunOptions{
		WorkDir:    t.TempDir(),
		RunID:      "run_1",
		EventSink:  sink,
		Config:     &LoopConfig{Pre: []phaseconfig.Phase{{Name: "build", Prompt: "build"}}, MaxIterations: 1},
		MaxRetries: 1,
		PhaseAttempt: func(ctx context.Context, phase phaseconfig.Phase, attemptNum int, iteration int, prevSessionID string) (PhaseAttemptResult, error) {
			attempts++
			if attempts == 1 {
				// The provider's hint sizes the wait between attempts.
				return PhaseAttemptResult{ExitCode: 7, SessionID: "ses_1", StopReason: runtime.RateLimitedStopReason, RetryAfter: 25}, nil
			}
			return PhaseAttemptResult{ExitCode: 0, SessionID: "ses_2"}, nil
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if result.ExitCode != 0 {
		t.Fatalf("ExitCode = %d, want 0", result.ExitCode)
	}
	retries := 0
	for _, ev := range sink.events {
		if ev.Event == "avenor.retry" {
			retries++
			if ev.Fields["attempt"] != 1 {
				t.Fatalf("retry attempt = %v, want 1", ev.Fields["attempt"])
			}
		}
	}
	if retries != 1 {
		t.Fatalf("retry events = %d, want 1; events=%+v", retries, sink.events)
	}
	if len(waited) != 1 || waited[0] != 25*time.Second {
		t.Fatalf("retry waits = %v, want the provider's 25s hint", waited)
	}
}

func TestRunPhaseEndPreservesExplicitStopReason(t *testing.T) {
	sink := &recordingEventWriter{}
	result, err := Run(context.Background(), RunOptions{
		WorkDir:   t.TempDir(),
		RunID:     "run_1",
		EventSink: sink,
		Config:    &LoopConfig{Pre: []phaseconfig.Phase{{Name: "build", Prompt: "build"}}, MaxIterations: 1},
		PhaseAttempt: func(ctx context.Context, phase phaseconfig.Phase, attemptNum int, iteration int, prevSessionID string) (PhaseAttemptResult, error) {
			return PhaseAttemptResult{
				ExitCode:   124,
				SessionID:  "ses_1",
				StopReason: "progress_timeout",
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if result.StopReason != "progress_timeout" {
		t.Fatalf("RunResult StopReason = %q, want progress_timeout", result.StopReason)
	}

	var got any
	for _, ev := range sink.events {
		if ev.Event == "avenor.phase.end" {
			got = ev.Fields["stop_reason"]
			break
		}
	}
	if got != "progress_timeout" {
		t.Fatalf("phase.end stop_reason = %v, want progress_timeout; events=%+v", got, sink.events)
	}
}

func TestRunNestedAbortPropagatesDirectiveAndReason(t *testing.T) {
	cfg := &LoopConfig{
		MaxIterations: 1,
		Loop:          []phaseconfig.Phase{{Name: "nested", TeamFile: "team.json"}},
	}

	result, err := Run(context.Background(), RunOptions{
		WorkDir:   t.TempDir(),
		RunID:     "run_1",
		EventSink: discardEventWriter{},
		Config:    cfg,
		ConfigDir: "/tmp/configs",
		PhaseAttempt: func(ctx context.Context, phase phaseconfig.Phase, attemptNum int, iteration int, prevSessionID string) (PhaseAttemptResult, error) {
			t.Fatal("PhaseAttempt should not run for nested phase")
			return PhaseAttemptResult{}, nil
		},
		NestedRun: func(ctx context.Context, configPath string, runType string) (NestedResult, error) {
			if configPath != filepath.Join("/tmp/configs", "team.json") {
				t.Fatalf("configPath = %q, want %q", configPath, filepath.Join("/tmp/configs", "team.json"))
			}
			if runType != "team" {
				t.Fatalf("runType = %q, want team", runType)
			}
			return NestedResult{ExitCode: 5, StopReason: "blocked", SessionID: "child-s", Reason: "blocked downstream"}, nil
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if result.ExitCode != 5 || result.StopReason != "blocked" || result.Reason != "blocked downstream" || result.SessionID != "child-s" {
		t.Fatalf("result = %+v, want blocked child result", result)
	}
}

func TestRunNestedPhaseRequiresNestedRun(t *testing.T) {
	cfg := &LoopConfig{
		MaxIterations: 1,
		Loop:          []phaseconfig.Phase{{Name: "nested", LoopFile: "child.json"}},
	}

	_, err := Run(context.Background(), RunOptions{
		WorkDir:   t.TempDir(),
		RunID:     "run_1",
		EventSink: discardEventWriter{},
		Config:    cfg,
	})
	if err == nil || err.Error() != `loop config: phase "nested" has loop_file or team_file but NestedRun is not configured` {
		t.Fatalf("err = %v, want NestedRun configuration error", err)
	}
}

type discardEventWriter struct{}

func (discardEventWriter) Write(events.Event) error { return nil }

type recordingEventWriter struct {
	events []events.Event
}

func (w *recordingEventWriter) Write(ev events.Event) error {
	w.events = append(w.events, ev)
	return nil
}

func TestEnrichFromBroker(t *testing.T) {
	b := broker.New("test-token")
	_, _ = b.CreateRun("test-run", "")
	_ = b.Ingest("test-run", "done", json.RawMessage(`{"ok":true}`))
	_ = b.Ingest("test-run", "failed", json.RawMessage(`{"ok":false}`))

	t.Run("nil broker", func(t *testing.T) {
		opts := RunOptions{Broker: nil}
		result := &PhaseAttemptResult{BrokerRunID: "test-run", StopReason: ""}
		enrichFromBroker(opts, result)
		if result.StopReason != "" {
			t.Errorf("expected empty StopReason with nil broker, got %q", result.StopReason)
		}
	})

	t.Run("empty brokerRunID", func(t *testing.T) {
		opts := RunOptions{Broker: b}
		result := &PhaseAttemptResult{BrokerRunID: "", StopReason: ""}
		enrichFromBroker(opts, result)
		if result.StopReason != "" {
			t.Errorf("expected empty StopReason with empty BrokerRunID, got %q", result.StopReason)
		}
	})

	t.Run("unknown run", func(t *testing.T) {
		opts := RunOptions{Broker: b}
		result := &PhaseAttemptResult{BrokerRunID: "nonexistent", StopReason: ""}
		enrichFromBroker(opts, result)
		if result.StopReason != "" {
			t.Errorf("expected empty StopReason for unknown run, got %q", result.StopReason)
		}
	})

	t.Run("has stop reason already", func(t *testing.T) {
		opts := RunOptions{Broker: b}
		result := &PhaseAttemptResult{BrokerRunID: "test-run", StopReason: "cancelled"}
		enrichFromBroker(opts, result)
		if result.StopReason != "cancelled" {
			t.Errorf("expected StopReason preserved, got %q", result.StopReason)
		}
	})

	t.Run("empty finishes", func(t *testing.T) {
		b2 := broker.New("test")
		_, _ = b2.CreateRun("empty-run", "")
		opts := RunOptions{Broker: b2}
		result := &PhaseAttemptResult{BrokerRunID: "empty-run", StopReason: ""}
		enrichFromBroker(opts, result)
		if result.StopReason != "" {
			t.Errorf("expected empty StopReason with no finishes, got %q", result.StopReason)
		}
	})

	t.Run("finish with empty status", func(t *testing.T) {
		b3 := broker.New("test")
		_, _ = b3.CreateRun("empty-status-run", "")
		// Add a Finish with empty Status directly (defensive-zero-branch).
		run := b3.GetRun("empty-status-run")
		run.Mu.Lock()
		run.Finishes = append(run.Finishes, broker.Finish{RunID: "empty-status-run", Status: ""})
		run.Mu.Unlock()
		opts := RunOptions{Broker: b3}
		result := &PhaseAttemptResult{BrokerRunID: "empty-status-run", StopReason: ""}
		enrichFromBroker(opts, result)
		if result.StopReason != "" {
			t.Errorf("expected empty StopReason when finish status is empty, got %q", result.StopReason)
		}
	})

	t.Run("supplements from last finish", func(t *testing.T) {
		opts := RunOptions{Broker: b}
		result := &PhaseAttemptResult{BrokerRunID: "test-run", StopReason: ""}
		enrichFromBroker(opts, result)
		if result.StopReason != "failed" {
			t.Errorf("expected StopReason 'failed' from last finish, got %q", result.StopReason)
		}
	})
}

// TestLoopIncompleteOutputNamesTheLastAttemptsResult covers the nudge
// exhaustion mirror: the first attempt settles with no finish result, the
// nudge settles with one, and the required file stays missing. The phase ends
// incomplete_output on the nudge's session, so the published result must be
// the nudge's, not the first attempt's empty one.
func TestLoopIncompleteOutputNamesTheLastAttemptsResult(t *testing.T) {
	dir := t.TempDir()
	cfg := &LoopConfig{
		MaxIterations: 1,
		Loop: []phaseconfig.Phase{{
			Name:   "review",
			Prompt: "review",
			Requires: phaseconfig.PhaseRequirements{
				Files: []string{"REVIEW_CODE.md"},
			},
			OnIncomplete: phaseconfig.PhaseOnIncomplete{MaxNudges: 1},
		}},
	}

	sink := &recordingEventWriter{}
	attempts := 0
	result, err := Run(context.Background(), RunOptions{
		WorkDir:   dir,
		RunID:     "test-run",
		EventSink: sink,
		Config:    cfg,
		PhaseAttempt: func(ctx context.Context, phase phaseconfig.Phase, attemptNum int, iteration int, prevSessionID string) (PhaseAttemptResult, error) {
			attempts++
			if attempts == 1 {
				return PhaseAttemptResult{ExitCode: 0, StopReason: "end_turn", SessionID: "first"}, nil
			}
			return PhaseAttemptResult{ExitCode: 0, StopReason: "end_turn", SessionID: "nudge",
				LoopDirective: "exit", LoopLabel: "nudge done", Result: []byte(`{"reported":1}`)}, nil
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if result.StopReason != "incomplete_output" {
		t.Fatalf("StopReason = %q, want incomplete_output", result.StopReason)
	}
	if result.SessionID != "nudge" {
		t.Fatalf("SessionID = %q, want the last attempt's session", result.SessionID)
	}

	var phaseEnd *events.Event
	for i := range sink.events {
		if sink.events[i].Event == "avenor.phase.end" {
			phaseEnd = &sink.events[i]
		}
	}
	if phaseEnd == nil {
		t.Fatal("expected an avenor.phase.end event")
	}
	if got, _ := phaseEnd.Fields["result"].(json.RawMessage); string(got) != `{"reported":1}` {
		t.Errorf("phase.end result = %s, want the last attempt's finish result", got)
	}
}
