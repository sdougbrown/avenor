package runview_test

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/runview"
)

func checkGolden(t *testing.T, name string, view any) {
	t.Helper()
	want, err := os.ReadFile("testdata/" + name + ".golden.json")
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.MarshalIndent(view, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	var a, b any
	if err := json.Unmarshal(got, &a); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(want, &b); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
}

// packages/core/src/run-reducer.test.ts checks the same public snapshots.
func TestReplayGolden(t *testing.T) {
	data, err := os.ReadFile("testdata/replay.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name   string
		Limits runview.Limits
		Events []map[string]any
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			r := runview.NewReducer(&tc.Limits)
			for _, raw := range tc.Events {
				r.Apply(raw)
			}
			checkGolden(t, tc.Name, r.Snapshot())
		})
	}
}

// Go counts runes rather than UTF-16 units, so this boundary is Go-specific.
func TestReplayRuneTail(t *testing.T) {
	r := runview.NewReducer(&runview.Limits{TextChars: 4})
	r.Apply(map[string]any{"event": "agent.message_chunk", "delta": "discard🔍abc"})
	if got := r.Snapshot().AssistantText; got != "🔍abc" {
		t.Fatalf("assistant tail: %q", got)
	}
}

func TestInspectStatusOnlyGolden(t *testing.T) {
	status := map[string]any{"run_id": "public", "runtime_id": "rt", "label": "worker", "status": "done", "latest_seq": 0, "final_output": "answer"}
	checkGolden(t, "status-only", runview.BuildInspect(status, nil, nil))
}

func TestInspectPendingPermissionOverlay(t *testing.T) {
	rows := []map[string]any{{"event": "permission.request", "request_id": "replayed"}}
	details := map[string]any{"request_id": "current"}
	for _, tc := range []struct {
		name   string
		status map[string]any
		want   string
	}{
		{"supervisor", map[string]any{"pending_permission": true, "permission": details}, "current"},
		{"translated", map[string]any{"pending_permission": details}, "current"},
		{"empty", map[string]any{"pending_permission": map[string]any{}}, "replayed"},
		{"missing details", map[string]any{"pending_permission": true}, "replayed"},
		{"stale details", map[string]any{"pending_permission": false, "permission": details}, "replayed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := runview.BuildInspect(tc.status, rows, nil)
			if got.PendingPermission == nil || got.PendingPermission.RequestID != tc.want || !reflect.DeepEqual(got.PendingPermission, got.Snapshot.PendingPermission) {
				t.Fatalf("pending = %+v, snapshot = %+v, want %q", got.PendingPermission, got.Snapshot.PendingPermission, tc.want)
			}
		})
	}
}

func TestInspectTerminalPhase(t *testing.T) {
	rows := []map[string]any{{"event": "agent.status", "phase": "thinking"}}
	for _, state := range []string{"failed", "timeout", "killed", "done"} {
		status := map[string]any{"status": state}
		if got := runview.BuildInspect(status, rows, nil).Snapshot; !got.Ended || got.Phase != "thinking" {
			t.Errorf("%s: ended=%t phase=%q, want ended and replayed phase", state, got.Ended, got.Phase)
		}
		for _, phase := range []string{"stopped", ""} {
			status["phase"] = phase
			if got := runview.BuildInspect(status, rows, nil).Snapshot; !got.Ended || got.Phase != phase {
				t.Errorf("%s: ended=%t phase=%q, want ended and status phase %q", state, got.Ended, got.Phase, phase)
			}
		}
	}
}

func TestInspectTerminalPrecedence(t *testing.T) {
	full := strings.Repeat("🐎", events.MaxFinalOutputRunes)
	rows := []map[string]any{
		{"event": "agent.message_chunk", "delta": "draft"},
		{"event": "tool.call", "id": "tool"},
		{"event": "permission.request", "request_id": "pending"},
	}
	got := runview.BuildInspect(map[string]any{"status": "failed", "final_output": full}, rows, nil)
	want := strings.Repeat("🐎", 4000)
	if !got.Snapshot.Ended || got.PendingPermission != nil || len(got.LiveTools) != 0 || got.Tools[0].Live || got.FinalOutput != want || got.Snapshot.FinalOutput != want {
		t.Fatal("terminal status lost precedence over incomplete replay")
	}
	rows = append(rows, map[string]any{"event": "session.end", "final_output": full + "extra"})
	v := runview.BuildInspect(nil, rows, nil).Snapshot
	want = strings.Repeat("🐎", 3995) + "extra"
	if v.FinalOutput != want || v.Transcript[len(v.Transcript)-1].Text != want {
		t.Error("snapshot and transcript must retain the same display tail")
	}
}

func TestReducerReplayWindowAndSnapshotIsolation(t *testing.T) {
	r := runview.NewReducer(&runview.Limits{LegacyKeys: 1})
	a := map[string]any{"event": "agent.message_chunk", "text": "a"}
	if !r.Apply(a) || r.Apply(a) || r.Apply(nil) {
		t.Fatal("duplicate or malformed event accepted")
	}
	first := r.Snapshot()
	r.Apply(map[string]any{"event": "agent.message_chunk", "text": "b"})
	if !r.Apply(a) || first.Transcript[0].Text != "a" || r.Snapshot().AssistantText != "aba" {
		t.Fatal("expected bounded replay and independent snapshots")
	}
	r.Apply(map[string]any{"event": "tool.call", "id": "a", "seq": 1, "ts": 10})
	r.Apply(map[string]any{"event": "tool.call_update", "id": "a", "status": "done", "seq": 2, "ts": 20})
	r.Apply(map[string]any{"event": "tool.call", "id": "b", "seq": 3, "ts": 30})
	v := r.Snapshot()
	*v.LatestSeq, *v.LastTS = -1, -1
	*v.Transcript[1].Seq, *v.Transcript[1].TS = -1, -1
	*v.Tools[0].StartedAt, *v.Tools[0].UpdatedAt, *v.Tools[0].EndedAt = -1, -1, -1
	*v.LiveTools[0].StartedAt, *v.LiveTools[0].UpdatedAt = -1, -1
	got := r.Snapshot()
	if *got.LatestSeq != 3 || *got.LastTS != 30 || *got.Transcript[1].Seq != 1 || *got.Transcript[1].TS != 10 ||
		*got.Tools[0].StartedAt != 10 || *got.Tools[0].UpdatedAt != 20 || *got.Tools[0].EndedAt != 20 ||
		*got.LiveTools[0].StartedAt != 30 || *got.LiveTools[0].UpdatedAt != 30 {
		t.Fatal("mutating snapshot sequence or timestamps changed the reducer")
	}
}

func TestEventTextTraversalBounds(t *testing.T) {
	var nested any = "hidden"
	for range 12 {
		nested = map[string]any{"text": nested}
	}
	items := make([]any, 65)
	items[0], items[1], items[64] = "a", map[string]any{"partial": "b"}, "hidden"
	raw := map[string]any{"delta": nested, "content": items}
	if got := runview.ExtractEventText(raw); got != "ab" {
		t.Errorf("got %q, want ab", got)
	}
}
