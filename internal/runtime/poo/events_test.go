package poo

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/poo/wire/protocol"
)

// TestSettleErrorFollowsTheStopReason pins which settles are failures. The
// terminal event carries the reason either way, so Prompt only reports the ones
// a run loop cannot treat as an outcome.
func TestSettleErrorFollowsTheStopReason(t *testing.T) {
	cases := []struct {
		name   string
		reason string
		detail protocol.SettleDetail
		want   string
	}{
		{name: "end turn", reason: "end_turn"},
		{name: "truncated", reason: "output_truncated"},
		{name: "max turns", reason: "max_turns"},
		{
			name:   "rate limited",
			reason: "provider_limit",
			detail: protocol.SettleDetail{Provider: &protocol.ProviderDetail{Kind: "rate_limited"}},
		},
		{
			name:   "quota exhausted",
			reason: "provider_limit",
			detail: protocol.SettleDetail{Provider: &protocol.ProviderDetail{Kind: "usage_limit"}},
		},
		{name: "cancelled", reason: "cancelled", want: "cancelled"},
		{name: "generic failure", reason: "provider_error", detail: protocol.SettleDetail{Text: "boom"}, want: "boom"},
		{
			name:   "provider limit of another kind",
			reason: "provider_limit",
			detail: protocol.SettleDetail{Provider: &protocol.ProviderDetail{Kind: "auth_failed"}},
			want:   "auth_failed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outcome := classifySettle(tc.reason, tc.detail)
			err := settleError("ses_1", outcome)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("settleError(%s) = %v, want nil: the terminal event carries the reason", tc.reason, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("settleError(%s) = nil, want an error", tc.reason)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("settleError(%s) = %q, want it to name %q", tc.reason, err, tc.want)
			}
		})
	}
}

// TestEmptyMessageDeltaIsDropped proves a delta with no text is not published:
// an empty chunk carries nothing a consumer can read.
func TestEmptyMessageDeltaIsDropped(t *testing.T) {
	empty := translateEvent(sessionEvent{
		SessionID: "ses_1",
		Type:      "message.delta",
		Fields:    map[string]any{"text": "", "kind": "text"},
	})
	if len(empty) != 0 {
		t.Fatalf("an empty delta produced %v, want nothing", empty)
	}

	chunk := translateEvent(sessionEvent{
		SessionID: "ses_1",
		Type:      "message.delta",
		Fields:    map[string]any{"text": "hello", "kind": "thinking"},
	})
	if len(chunk) != 1 || chunk[0].Event != "agent.thought_chunk" {
		t.Fatalf("a thinking delta produced %v, want one agent.thought_chunk", chunk)
	}
}

// TestObserverDroppedIsNotPublished proves the record-only diagnostic stays out
// of the event stream rather than passing through under the shared prefix.
func TestObserverDroppedIsNotPublished(t *testing.T) {
	got := translateEvent(sessionEvent{
		SessionID: "ses_1",
		Type:      "observer.dropped",
		Fields:    map[string]any{"count": float64(3)},
	})
	if len(got) != 0 {
		t.Fatalf("observer.dropped produced %v, want nothing", got)
	}
}

// TestBackendRecordsTakeTheSharedPrefix pins the pass-through rule for the
// records avenor does not standardize. poo's permission echo takes it like the
// run's progress notes and its jobs do: no name of its own, and its fields
// intact.
func TestBackendRecordsTakeTheSharedPrefix(t *testing.T) {
	for _, name := range []string{"run.settling", "job.started", "provider.retry", "permission.asked", "permission.answered"} {
		got := translateEvent(sessionEvent{
			SessionID: "ses_1",
			Type:      name,
			Fields:    map[string]any{"ask_id": "ask_1"},
		})
		if len(got) != 1 {
			t.Fatalf("%s produced %d events, want one", name, len(got))
		}
		if want := "avenor." + name; got[0].Event != want {
			t.Fatalf("%s became %q, want %q", name, got[0].Event, want)
		}
		if got[0].Fields["ask_id"] != "ask_1" {
			t.Fatalf("%s lost its own fields: %v", name, got[0].Fields)
		}
	}
}

// TestToolResultEventMapsOutcomeToStatus pins what a consumer reads off a tool
// result: the kind, the title naming the tool, and the two-state status poo's
// own outcome reduces to.
func TestToolResultEventMapsOutcomeToStatus(t *testing.T) {
	cases := []struct {
		outcome string
		status  string
	}{
		{outcome: "ok", status: "completed"},
		{outcome: "started", status: "completed"},
		{outcome: "skipped", status: "completed"},
		{outcome: "error", status: "failed"},
		{outcome: "denied", status: "failed"},
		{outcome: "cancelled", status: "failed"},
		{outcome: "interrupted", status: "failed"},
	}

	for _, tc := range cases {
		t.Run(tc.outcome, func(t *testing.T) {
			got := translateEvent(sessionEvent{
				SessionID: "ses_1",
				Type:      "tool.result",
				Fields:    map[string]any{"tool": "shell", "outcome": tc.outcome},
			})
			if len(got) != 1 {
				t.Fatalf("outcome %q produced %d events, want one", tc.outcome, len(got))
			}
			if got[0].Event != "tool.call_update" {
				t.Fatalf("event = %q, want tool.call_update", got[0].Event)
			}
			if status, _ := got[0].Fields["status"].(string); status != tc.status {
				t.Fatalf("outcome %q became status %q, want %q", tc.outcome, status, tc.status)
			}
			if kind, _ := got[0].Fields["kind"].(string); kind != "tool" {
				t.Fatalf("kind = %q, want tool", kind)
			}
			if title, _ := got[0].Fields["title"].(string); title != "shell" {
				t.Fatalf("title = %q, want the tool name", title)
			}
		})
	}
}

// TestToolCallEventPinsTheRunningStatus pins what a consumer reads off a tool
// call before its result lands: the kind, the title naming the tool, the
// running status, and its own fields intact.
func TestToolCallEventPinsTheRunningStatus(t *testing.T) {
	got := translateEvent(sessionEvent{
		SessionID: "ses_1",
		Type:      "tool.call",
		Fields:    map[string]any{"tool": "shell", "call_id": "call_1"},
	})
	if len(got) != 1 {
		t.Fatalf("tool.call produced %d events, want one", len(got))
	}
	if got[0].Event != "tool.call" {
		t.Fatalf("event = %q, want tool.call", got[0].Event)
	}
	if kind, _ := got[0].Fields["kind"].(string); kind != "tool" {
		t.Fatalf("kind = %q, want tool", kind)
	}
	if title, _ := got[0].Fields["title"].(string); title != "shell" {
		t.Fatalf("title = %q, want the tool name", title)
	}
	if status, _ := got[0].Fields["status"].(string); status != "running" {
		t.Fatalf("status = %q, want running", status)
	}
	if got[0].Fields["call_id"] != "call_1" {
		t.Fatalf("the record lost its own fields: %v", got[0].Fields)
	}
}

// TestUsageEventPinsTheFieldMapping pins what a consumer reads off a usage
// record: avenor's own token names, the total derived from the two it counts,
// the cached read only when the backend reported one, and the identifiers of
// the request the usage belongs to.
func TestUsageEventPinsTheFieldMapping(t *testing.T) {
	cases := []struct {
		name   string
		cached int64
	}{
		{name: "no cached read", cached: 0},
		{name: "a cached read", cached: 64},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := translateEvent(sessionEvent{
				SessionID: "ses_1",
				Type:      "usage",
				Fields: map[string]any{
					"input_tokens":      120,
					"output_tokens":     30,
					"cache_read_tokens": tc.cached,
					"run_id":            "run_1",
					"turn":              3,
					"request":           "req_1",
				},
			})
			if len(got) != 1 || got[0].Event != "usage" {
				t.Fatalf("a usage event produced %v, want one usage event", got)
			}
			usage, ok := got[0].Fields["usage"].(map[string]any)
			if !ok {
				t.Fatalf("usage = %#v, want the token map", got[0].Fields["usage"])
			}
			for key, want := range map[string]int64{"input_tokens": 120, "output_tokens": 30, "total_tokens": 150} {
				if value, _ := events.Int64(usage[key]); value != want {
					t.Errorf("usage %s = %#v, want %d", key, usage[key], want)
				}
			}
			cached, present := usage["cached_read_tokens"]
			if tc.cached > 0 {
				if value, _ := events.Int64(cached); !present || value != tc.cached {
					t.Errorf("cached_read_tokens = %#v, want %d", cached, tc.cached)
				}
			} else if present {
				t.Errorf("cached_read_tokens = %#v, want it absent when nothing was cached", cached)
			}
			if got[0].Fields["run_id"] != "run_1" || got[0].Fields["request"] != "req_1" {
				t.Errorf("the request identifiers were lost: %v", got[0].Fields)
			}
			if turn, _ := events.Int64(got[0].Fields["turn"]); turn != 3 {
				t.Errorf("turn = %#v, want 3", got[0].Fields["turn"])
			}
		})
	}
}

// TestSettledEventKeepsTheUndeliveredInput proves an accepted input that never
// reached the model survives into the terminal record, because that record is
// what tells the caller what to resend.
func TestSettledEventKeepsTheUndeliveredInput(t *testing.T) {
	end := settledEvent(sessionEvent{
		SessionID: "ses_1",
		Type:      "run.settled",
		Fields: map[string]any{
			"reason": "interrupted",
			"detail": map[string]any{
				"text": "the run was interrupted",
				"undelivered_input": []any{
					map[string]any{"input_id": "in_1", "mode": "steer"},
					map[string]any{"input_id": "in_2", "mode": "queue"},
				},
			},
		},
	})
	got, ok := end.Fields["undelivered_input"].([]protocol.UndeliveredInput)
	if !ok {
		t.Fatalf("undelivered_input = %#v, want the settle detail's entries", end.Fields["undelivered_input"])
	}
	want := []protocol.UndeliveredInput{
		{InputID: "in_1", Mode: "steer"},
		{InputID: "in_2", Mode: "queue"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("undelivered_input = %#v, want %#v", got, want)
	}
}

// TestClassifySettleFinishedStaysEndTurn proves poo's `finished` settle reason
// keeps avenor's `end_turn`: the closed stop-reason set is load-bearing — team
// phase classification and downstream review pipelines accept only `end_turn`
// for a clean completion — so the validated finish is named by the stop source
// beside it, never by a new reason.
func TestClassifySettleFinishedStaysEndTurn(t *testing.T) {
	outcome := classifySettle("finished", protocol.SettleDetail{Source: stopSourceFinish})
	if outcome.StopReason != "end_turn" {
		t.Fatalf("classifySettle(finished).StopReason = %q, want %q", outcome.StopReason, "end_turn")
	}
	if outcome.ClassifiedFrom != "" {
		t.Fatalf("classifySettle(finished).ClassifiedFrom = %q, want empty: end_turn is the avenor name", outcome.ClassifiedFrom)
	}
	if outcome.StopSource != stopSourceFinish {
		t.Fatalf("classifySettle(finished).StopSource = %q, want %q", outcome.StopSource, stopSourceFinish)
	}
}

// TestClassifySettleProseStopHasNoStopSource proves a plain prose stop — and
// every other settle — carries no stop source: only the finish tool's settle
// names one, so a consumer can gate on it without false positives.
func TestClassifySettleProseStopHasNoStopSource(t *testing.T) {
	cases := []struct {
		name   string
		reason string
		source string
	}{
		{name: "prose end_turn", reason: "end_turn"},
		{name: "stop requested", reason: "stop_requested"},
		{name: "finished without the source", reason: "finished"},
		{name: "another source on end_turn", reason: "end_turn", source: "hook"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outcome := classifySettle(tc.reason, protocol.SettleDetail{Source: tc.source})
			if outcome.StopReason != "end_turn" {
				t.Fatalf("classifySettle(%s).StopReason = %q, want %q", tc.reason, outcome.StopReason, "end_turn")
			}
			if outcome.StopSource != "" {
				t.Fatalf("classifySettle(%s).StopSource = %q, want empty", tc.reason, outcome.StopSource)
			}
		})
	}
}

// TestSettleErrorTreatsFinishedAsAnOutcome pins `finished` beside the other
// non-failure settles: Prompt returns no error, because the terminal event
// carries the reason and the run loop decides there.
func TestSettleErrorTreatsFinishedAsAnOutcome(t *testing.T) {
	if err := settleError("ses_1", classifySettle("finished", protocol.SettleDetail{})); err != nil {
		t.Fatalf("settleError(finished) = %v, want nil: a validated finish is not a prompt failure", err)
	}
}

// TestSettledEventCarriesTheFinishResult proves the validated finish object
// rides the terminal record with the finish stop source: the record's stop
// reason stays the closed-set `end_turn`, and `result` plus `stop_source` are
// what tell a validated finish apart from a prose stop.
func TestSettledEventCarriesTheFinishResult(t *testing.T) {
	end := settledEvent(sessionEvent{
		SessionID: "ses_1",
		Type:      "run.settled",
		Fields: map[string]any{
			"reason": "finished",
			"detail": map[string]any{
				"source": "finish",
				"result": map[string]any{"status": "ok", "findings": float64(3)},
			},
		},
	})
	if end.Fields["stop_reason"] != "end_turn" {
		t.Fatalf("stop_reason = %#v, want %q", end.Fields["stop_reason"], "end_turn")
	}
	if end.Fields["stop_source"] != "finish" {
		t.Fatalf("stop_source = %#v, want %q", end.Fields["stop_source"], "finish")
	}
	result, ok := end.Fields["result"].(json.RawMessage)
	if !ok {
		t.Fatalf("result = %#v, want the finish call's validated object", end.Fields["result"])
	}
	var decoded map[string]any
	if err := json.Unmarshal(result, &decoded); err != nil {
		t.Fatalf("decode result %s: %v", result, err)
	}
	if decoded["status"] != "ok" || decoded["findings"] != float64(3) {
		t.Fatalf("result = %s, want the finish call's object", result)
	}
	if code, _ := end.Fields["exit_code"].(int); code != 0 {
		t.Fatalf("exit_code = %#v, want 0: a validated finish is a clean completion", end.Fields["exit_code"])
	}
}

// TestSettledEventFinishedWithoutAResultStaysClean proves a finish settle with
// no result object stays clean: poo validates the call's shape, so the payload
// is optional at the wire, and a missing one is never a failure.
func TestSettledEventFinishedWithoutAResultStaysClean(t *testing.T) {
	end := settledEvent(sessionEvent{
		SessionID: "ses_1",
		Type:      "run.settled",
		Fields:    map[string]any{"reason": "finished", "detail": map[string]any{"source": "finish"}},
	})
	if end.Fields["stop_reason"] != "end_turn" {
		t.Fatalf("stop_reason = %#v, want %q", end.Fields["stop_reason"], "end_turn")
	}
	if end.Fields["stop_source"] != "finish" {
		t.Fatalf("stop_source = %#v, want %q", end.Fields["stop_source"], "finish")
	}
	if _, ok := end.Fields["result"]; ok {
		t.Fatalf("result = %#v, want it absent when the finish call carried none", end.Fields["result"])
	}
}

// TestSettledEventProseStopHasNoFinishFields proves a prose stop's terminal
// record carries neither the stop source nor a result: a validated finish is
// the only settle that produces them.
func TestSettledEventProseStopHasNoFinishFields(t *testing.T) {
	end := settledEvent(sessionEvent{
		SessionID: "ses_1",
		Type:      "run.settled",
		Fields:    map[string]any{"reason": "end_turn", "detail": map[string]any{"text": "done"}},
	})
	if end.Fields["stop_reason"] != "end_turn" {
		t.Fatalf("stop_reason = %#v, want %q", end.Fields["stop_reason"], "end_turn")
	}
	if _, ok := end.Fields["stop_source"]; ok {
		t.Fatalf("stop_source = %#v, want it absent for a prose stop", end.Fields["stop_source"])
	}
	if _, ok := end.Fields["result"]; ok {
		t.Fatalf("result = %#v, want it absent for a prose stop", end.Fields["result"])
	}
}
