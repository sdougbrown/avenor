package stable

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/sdougbrown/avenor/internal/runtime"
)

// readEventLog decodes every event the child published.
func readEventLog(t *testing.T, path string) []map[string]any {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open event log: %v", err)
	}
	defer file.Close()
	var out []map[string]any
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 1<<20), 1<<20)
	for scanner.Scan() {
		var row map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			t.Fatalf("decode event %q: %v", scanner.Text(), err)
		}
		out = append(out, row)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("read event log: %v", err)
	}
	return out
}

// TestSpawnLoopChildPublishesTheFinishResult drives a real loop child through
// the supervisor and reads the serialized event stream: the finish result the
// session settled with must appear on avenor.phase.end, not merely be wired in
// the source.
func TestSpawnLoopChildPublishesTheFinishResult(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	configPath := filepath.Join(dir, "loop.json")
	if err := os.WriteFile(configPath, []byte(`{"max_iterations":1,"loop":[{"name":"work","prompt":"work"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	eventPath := filepath.Join(dir, "events.ndjson")

	sup := newTestSupervisor(t, Config{ControlSocket: filepath.Join(dir, "ctl.sock"), MaxRuntimes: 1})
	// The scripted provider's terminal record carries the finish result.
	provider := scriptedStage5Provider("ses_loop_finish", "end_turn")
	provider.scripts[0].events[0].event.Fields["result"] = json.RawMessage(`{"verdict":"fair"}`)
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		return provider, nil
	}
	noPark := false
	result, err := sup.spawn(SpawnParams{Dir: dir, LoopFile: configPath, OnEvent: eventPath, Park: &noPark})
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	sup.controlMu.Lock()
	child := sup.runtimes[result.RuntimeID]
	sup.controlMu.Unlock()
	waitStage5Done(t, child)

	var phaseEnd map[string]any
	for _, row := range readEventLog(t, eventPath) {
		if row["event"] == "avenor.phase.end" {
			phaseEnd = row
		}
	}
	if phaseEnd == nil {
		t.Fatal("expected an avenor.phase.end event in the child's stream")
	}
	if got, _ := phaseEnd["result"].(map[string]any); got["verdict"] != "fair" {
		t.Fatalf("phase.end result = %#v, want the session's finish object", phaseEnd["result"])
	}
}

// TestSpawnTeamChildPublishesTheFinishResults drives a real team child through
// the supervisor and reads the serialized event stream: each finishing member's
// result must appear on avenor.team.end, in member order, not merely be wired
// in the source.
func TestSpawnTeamChildPublishesTheFinishResults(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	configPath := filepath.Join(dir, "team.json")
	if err := os.WriteFile(configPath, []byte(`{"team":[{"name":"reviewer","prompt":"review"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	eventPath := filepath.Join(dir, "events.ndjson")

	sup := newTestSupervisor(t, Config{ControlSocket: filepath.Join(dir, "ctl.sock"), MaxRuntimes: 1})
	provider := scriptedStage5Provider("ses_team_finish", "end_turn")
	provider.scripts[0].events[0].event.Fields["result"] = json.RawMessage(`{"reported":2}`)
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		return provider, nil
	}
	noPark := false
	result, err := sup.spawn(SpawnParams{Dir: dir, TeamFile: configPath, OnEvent: eventPath, Park: &noPark})
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	sup.controlMu.Lock()
	child := sup.runtimes[result.RuntimeID]
	sup.controlMu.Unlock()
	waitStage5Done(t, child)

	var teamEnd map[string]any
	for _, row := range readEventLog(t, eventPath) {
		if row["event"] == "avenor.team.end" {
			teamEnd = row
		}
	}
	if teamEnd == nil {
		t.Fatal("expected an avenor.team.end event in the child's stream")
	}
	results, _ := teamEnd["results"].([]any)
	if len(results) != 1 {
		t.Fatalf("team.end results = %#v, want the finishing member's row", teamEnd["results"])
	}
	row, _ := results[0].(map[string]any)
	if row["phase"] != "reviewer" {
		t.Fatalf("results[0].phase = %#v, want reviewer", row["phase"])
	}
	if got, _ := row["result"].(map[string]any); got["reported"] != float64(2) {
		t.Fatalf("results[0].result = %#v, want the member's finish object", row["result"])
	}
}
