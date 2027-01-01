package escalationbridge

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"testing"
	"time"
)

func TestWaitForDecisionAnswered(t *testing.T) {
	dir := t.TempDir()
	gate := mergeAuthGate()
	decisionPath := filepath.Join(dir, "decision-act_1-merge-authorization.json")
	writeTemplate(t, decisionPath, `{"decision":"satisfy","actor":"a","reason":"r"}`)
	ctl := &fakeControl{inspectFn: func(context.Context, string) (map[string]any, error) {
		t.Fatal("inspect should not run once the decision file is present")
		return nil, nil
	}}
	result, err := WaitForDecision(context.Background(), ctl, dir, "wf_1", "act_1", gate, WaitOptions{
		GateTimeout: 5 * time.Second,
		Poll:        time.Millisecond,
		Sleep:       func(context.Context, time.Duration) error { return nil },
	})
	if err != nil {
		t.Fatalf("WaitForDecision: %v", err)
	}
	if result.Reason != "answered" || result.Decision["decision"] != "satisfy" {
		t.Fatalf("result = %+v", result)
	}
	if result.DecisionFile != decisionPath {
		t.Fatalf("decision file = %q, want %q", result.DecisionFile, decisionPath)
	}
	if _, err := os.Stat(decisionPath); err != nil {
		t.Fatalf("decision file should remain in place: %v", err)
	}
}

func TestWaitForDecisionAnsweredAfterLaterPoll(t *testing.T) {
	dir := t.TempDir()
	gate := mergeAuthGate()
	decisionPath := filepath.Join(dir, "decision-act_1-merge-authorization.json")
	inspected := 0
	ctl := &fakeControl{inspectFn: func(context.Context, string) (map[string]any, error) {
		inspected++
		writeTemplate(t, decisionPath, `{"decision":"satisfy","actor":"a","reason":"r"}`)
		return parkedDetail(), nil
	}}
	result, err := WaitForDecision(context.Background(), ctl, dir, "wf_1", "act_1", gate, WaitOptions{
		GateTimeout: 5 * time.Second,
		Poll:        time.Millisecond,
		Sleep:       func(context.Context, time.Duration) error { return nil },
	})
	if err != nil {
		t.Fatalf("WaitForDecision: %v", err)
	}
	if result.Reason != "answered" || result.Decision["decision"] != "satisfy" {
		t.Fatalf("result = %+v", result)
	}
	if inspected != 1 {
		t.Fatalf("inspect calls = %d, want 1", inspected)
	}
}

func TestWaitForDecisionStateReasons(t *testing.T) {
	dir := t.TempDir()
	gate := mergeAuthGate()
	tests := []struct {
		name        string
		detail      map[string]any
		want        string
		wantLogPart string
	}{
		{"terminal", terminalDetail("completed", "merged"), "terminal", ""},
		{
			"unparked",
			map[string]any{
				"activations": []any{map[string]any{
					"activation_id": "act_1", "node_id": "merge-auth", "status": "satisfied",
				}},
				"gates":    nil,
				"instance": map[string]any{"status": "active"},
			},
			"unparked",
			"no longer parked",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs []string
			ctl := &fakeControl{inspectFn: func(context.Context, string) (map[string]any, error) {
				return tc.detail, nil
			}}
			result, err := WaitForDecision(context.Background(), ctl, dir, "wf_1", "act_1", gate, WaitOptions{
				GateTimeout: 5 * time.Second,
				Poll:        time.Millisecond,
				Sleep:       func(context.Context, time.Duration) error { return nil },
				Log:         func(message string) { logs = append(logs, message) },
			})
			if err != nil {
				t.Fatalf("WaitForDecision: %v", err)
			}
			if result.Reason != tc.want {
				t.Fatalf("reason = %q, want %q", result.Reason, tc.want)
			}
			if result.Decision != nil || result.DecisionFile != "" {
				t.Fatalf("result = %+v, want no decision", result)
			}
			if tc.wantLogPart != "" && !strings.Contains(strings.Join(logs, "\n"), tc.wantLogPart) {
				t.Fatalf("logs = %v, want %q", logs, tc.wantLogPart)
			}
		})
	}
}

func TestWaitForDecisionTimeout(t *testing.T) {
	dir := t.TempDir()
	gate := mergeAuthGate()
	times := []time.Time{
		time.Unix(0, 0),
		time.Unix(0, 0),
		time.Unix(100, 0),
	}
	index := 0
	now := func() time.Time {
		if index < len(times) {
			value := times[index]
			index++
			return value
		}
		return times[len(times)-1]
	}
	var sleeps []time.Duration
	ctl := &fakeControl{inspectFn: func(context.Context, string) (map[string]any, error) {
		return parkedDetail(), nil
	}}
	result, err := WaitForDecision(context.Background(), ctl, dir, "wf_1", "act_1", gate, WaitOptions{
		GateTimeout: 5 * time.Second,
		Poll:        10 * time.Millisecond,
		Now:         now,
		Sleep: func(_ context.Context, duration time.Duration) error {
			sleeps = append(sleeps, duration)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("WaitForDecision: %v", err)
	}
	if result.Reason != "timeout" {
		t.Fatalf("reason = %q, want timeout", result.Reason)
	}
	if len(sleeps) == 0 || sleeps[0] != 10*time.Millisecond {
		t.Fatalf("sleeps = %v, want first poll 10ms", sleeps)
	}
}

func TestWaitForDecisionMalformedMovesAsideAfterTwoPolls(t *testing.T) {
	dir := t.TempDir()
	gate := mergeAuthGate()
	decisionPath := filepath.Join(dir, "decision-act_1-merge-authorization.json")
	writeTemplate(t, decisionPath, `{"decision":`)
	ctl := &fakeControl{inspectFn: func(context.Context, string) (map[string]any, error) {
		return parkedDetail(), nil
	}}
	var sleeps int
	result, err := WaitForDecision(context.Background(), ctl, dir, "wf_1", "act_1", gate, WaitOptions{
		GateTimeout: 5 * time.Second,
		Poll:        time.Second,
		Sleep: func(context.Context, time.Duration) error {
			sleeps++
			return nil
		},
	})
	if err != nil {
		t.Fatalf("WaitForDecision: %v", err)
	}
	if result.Decision != nil {
		t.Fatalf("decision = %#v, want nil", result.Decision)
	}
	if !strings.HasPrefix(result.Reason, "invalid decision file") {
		t.Fatalf("reason = %q", result.Reason)
	}
	if sleeps != 1 {
		t.Fatalf("sleeps = %d, want 1 (one poll between the two reads)", sleeps)
	}
	rejected, err := filepath.Glob(filepath.Join(dir, "rejected", "*.json"))
	if err != nil || len(rejected) != 1 {
		t.Fatalf("rejected = %v (err %v), want 1 file", rejected, err)
	}
	if _, err := os.Stat(decisionPath); !os.IsNotExist(err) {
		t.Fatalf("malformed decision file still in place: %v", err)
	}
	if strings.Contains(result.Reason, "act_1-merge-authorization-") == false {
		t.Fatalf("reason should name rejected file: %q", result.Reason)
	}
}

func TestWaitForDecisionClampsPollToGateDeadlineForMalformedRecheck(t *testing.T) {
	dir := t.TempDir()
	gate := mergeAuthGate()
	decisionPath := filepath.Join(dir, "decision-act_1-merge-authorization.json")
	writeTemplate(t, decisionPath, `{"decision":`)
	ctl := &fakeControl{inspectFn: func(context.Context, string) (map[string]any, error) {
		return parkedDetail(), nil
	}}
	clock := &fakeClock{now: time.Unix(0, 0)}
	var sleeps []time.Duration
	result, err := WaitForDecision(context.Background(), ctl, dir, "wf_1", "act_1", gate, WaitOptions{
		GateTimeout: time.Second,
		Poll:        2 * time.Second,
		Now:         clock.Now,
		Sleep: func(ctx context.Context, duration time.Duration) error {
			sleeps = append(sleeps, duration)
			return clock.Sleep(ctx, duration)
		},
	})
	if err != nil {
		t.Fatalf("WaitForDecision: %v", err)
	}
	if len(sleeps) != 1 || sleeps[0] != time.Second {
		t.Fatalf("sleeps = %v, want one clamped 1s poll", sleeps)
	}
	if result.Decision != nil {
		t.Fatalf("decision = %#v, want nil", result.Decision)
	}
	if !strings.HasPrefix(result.Reason, "invalid decision file") {
		t.Fatalf("reason = %q, want malformed-file rejection at the deadline", result.Reason)
	}
	rejected, err := filepath.Glob(filepath.Join(dir, "rejected", "*.json"))
	if err != nil || len(rejected) != 1 {
		t.Fatalf("rejected = %v (err %v), want 1 file", rejected, err)
	}
}

func TestWaitForDecisionPartialWriteTolerated(t *testing.T) {
	dir := t.TempDir()
	gate := mergeAuthGate()
	decisionPath := filepath.Join(dir, "decision-act_1-merge-authorization.json")
	writeTemplate(t, decisionPath, `{"decision":`)
	ctl := &fakeControl{inspectFn: func(context.Context, string) (map[string]any, error) {
		// The transport finishes writing the file between polls; the first
		// malformed read must not have parked it.
		writeTemplate(t, decisionPath, `{"decision":"satisfy","actor":"a","reason":"r"}`)
		return parkedDetail(), nil
	}}
	result, err := WaitForDecision(context.Background(), ctl, dir, "wf_1", "act_1", gate, WaitOptions{
		GateTimeout: 5 * time.Second,
		Poll:        time.Second,
		Sleep:       func(context.Context, time.Duration) error { return nil },
	})
	if err != nil {
		t.Fatalf("WaitForDecision: %v", err)
	}
	if result.Reason != "answered" || result.Decision["decision"] != "satisfy" {
		t.Fatalf("result = %+v", result)
	}
	if entries, _ := os.ReadDir(filepath.Join(dir, "rejected")); len(entries) != 0 {
		t.Fatalf("partial write was parked under rejected/: %v", entries)
	}
}

func TestWaitForDecisionNonObjectMovesAsideImmediately(t *testing.T) {
	for _, content := range []string{`null`, `[1,2]`, `"text"`, `42`} {
		t.Run(content, func(t *testing.T) {
			dir := t.TempDir()
			gate := mergeAuthGate()
			decisionPath := filepath.Join(dir, "decision-act_1-merge-authorization.json")
			writeTemplate(t, decisionPath, content)
			ctl := &fakeControl{inspectFn: func(context.Context, string) (map[string]any, error) {
				t.Fatal("inspect should not run for a non-object decision file")
				return nil, nil
			}}
			result, err := WaitForDecision(context.Background(), ctl, dir, "wf_1", "act_1", gate, WaitOptions{
				GateTimeout: 5 * time.Second,
				Poll:        time.Second,
				Sleep:       func(context.Context, time.Duration) error { return nil },
			})
			if err != nil {
				t.Fatalf("WaitForDecision: %v", err)
			}
			if !strings.Contains(result.Reason, "expected a JSON object") {
				t.Fatalf("reason = %q", result.Reason)
			}
			rejected, _ := filepath.Glob(filepath.Join(dir, "rejected", "*.json"))
			if len(rejected) != 1 {
				t.Fatalf("rejected = %v, want 1 file", rejected)
			}
		})
	}
}

func TestMoveAsideDistinctNames(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "decision.json")
	writeTemplate(t, source, "{not json")
	first, err := MoveAside(dir, "act_1", "g1", source)
	if err != nil {
		t.Fatalf("first MoveAside: %v", err)
	}
	writeTemplate(t, source, "{still not json")
	second, err := MoveAside(dir, "act_1", "g1", source)
	if err != nil {
		t.Fatalf("second MoveAside: %v", err)
	}
	if first == second {
		t.Fatalf("two parks produced the same path %s", first)
	}
	rejected, _ := filepath.Glob(filepath.Join(dir, "rejected", "*.json"))
	if len(rejected) != 2 {
		t.Fatalf("rejected = %v, want 2 files", rejected)
	}
	contents := map[string]bool{}
	for _, path := range rejected {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		contents[string(data)] = true
	}
	if !contents["{not json"] || !contents["{still not json"] {
		t.Fatalf("parked contents = %v", contents)
	}
}

func TestSubjectUnchanged(t *testing.T) {
	pinned := map[string]any{
		"type": "pull_request", "repository": "org/repo", "pull_request": 123, "revision": "abc123",
	}
	inspect := func(activation map[string]any) map[string]any {
		return map[string]any{
			"activations": []any{activation},
			"gates":       nil,
			"instance":    map[string]any{"status": "active"},
		}
	}
	withResolved := func(status string, subject map[string]any) map[string]any {
		activation := map[string]any{
			"activation_id": "act_1", "node_id": "merge-auth", "status": status,
		}
		if subject != nil {
			activation["resolved_gates"] = map[string]any{
				"g1": map[string]any{"subject": subject},
			}
		} else {
			activation["resolved_gates"] = map[string]any{
				"g1": map[string]any{"unresolved": []any{"subject.repository"}},
			}
		}
		return activation
	}

	t.Run("ok", func(t *testing.T) {
		// Different map insertion order still compares equal via stable serialization.
		expected := map[string]any{
			"revision": "abc123", "pull_request": 123, "repository": "org/repo", "type": "pull_request",
		}
		ctl := &fakeControl{inspectFn: func(context.Context, string) (map[string]any, error) {
			return inspect(withResolved("awaiting_gate", pinned)), nil
		}}
		result, err := SubjectUnchanged(context.Background(), ctl, "wf_1", "act_1", "g1", expected)
		if err != nil {
			t.Fatal(err)
		}
		if !result.OK || result.Reason != "ok" {
			t.Fatalf("result = %+v", result)
		}
	})
	t.Run("unparked", func(t *testing.T) {
		ctl := &fakeControl{inspectFn: func(context.Context, string) (map[string]any, error) {
			return inspect(withResolved("satisfied", pinned)), nil
		}}
		result, err := SubjectUnchanged(context.Background(), ctl, "wf_1", "act_1", "g1", pinned)
		if err != nil {
			t.Fatal(err)
		}
		if result.OK || result.Reason != "unparked" {
			t.Fatalf("result = %+v", result)
		}
	})
	t.Run("subject changed", func(t *testing.T) {
		changed := map[string]any{
			"type": "pull_request", "repository": "org/repo", "pull_request": 123, "revision": "deadbeef",
		}
		ctl := &fakeControl{inspectFn: func(context.Context, string) (map[string]any, error) {
			return inspect(withResolved("awaiting_gate", changed)), nil
		}}
		result, err := SubjectUnchanged(context.Background(), ctl, "wf_1", "act_1", "g1", pinned)
		if err != nil {
			t.Fatal(err)
		}
		if result.OK || result.Reason != "subject changed" {
			t.Fatalf("result = %+v", result)
		}
	})
}

func TestWaitForDecisionPropagatesCancellationFromSleep(t *testing.T) {
	dir := t.TempDir()
	gate := mergeAuthGate()
	wantErr := errors.New("sleep interrupted")
	ctl := &fakeControl{inspectFn: func(context.Context, string) (map[string]any, error) {
		return parkedDetail(), nil
	}}
	_, err := WaitForDecision(context.Background(), ctl, dir, "wf_1", "act_1", gate, WaitOptions{
		GateTimeout: 5 * time.Second,
		Poll:        time.Second,
		Sleep: func(context.Context, time.Duration) error {
			return wantErr
		},
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("WaitForDecision err = %v, want %v", err, wantErr)
	}
}
