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

// Replay goldens are public snapshots from packages/core's RunReducer,
// except display tails retain whole Unicode characters rather than UTF-16 units.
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

func TestInspectStatusOnlyGolden(t *testing.T) {
	status := map[string]any{"run_id": "public", "runtime_id": "rt", "label": "worker", "status": "done", "latest_seq": 0, "final_output": "answer"}
	checkGolden(t, "status-only", runview.BuildInspect(status, nil, nil))
}

func TestInspectTerminalPrecedence(t *testing.T) {
	full := strings.Repeat("🐎", events.MaxFinalOutputRunes)
	rows := []map[string]any{
		{"event": "agent.message_chunk", "delta": "draft"},
		{"event": "tool.call", "id": "tool"},
		{"event": "permission.request", "request_id": "pending"},
	}
	got := runview.BuildInspect(map[string]any{"status": "failed", "final_output": full}, rows, nil)
	if !got.Snapshot.Ended || got.PendingPermission != nil || len(got.LiveTools) != 0 || got.Tools[0].Live || got.FinalOutput != full || got.Snapshot.FinalOutput != full {
		t.Fatal("terminal status lost precedence over incomplete replay")
	}
	rows = append(rows, map[string]any{"event": "session.end", "final_output": full + "extra"})
	v := runview.BuildInspect(nil, rows, nil).Snapshot
	if v.FinalOutput != full || v.Transcript[len(v.Transcript)-1].Text != strings.Repeat("🐎", 3995)+"extra" {
		t.Error("protocol and display bounds must be independent")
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
