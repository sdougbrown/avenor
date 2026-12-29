package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/sdougbrown/avenor/client"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/runview"
)

type historyFakeClient struct {
	*fakeClient
	history client.HistoryResult
}

func (h *historyFakeClient) HistoryContext(context.Context, string, *int64, int) (client.HistoryResult, error) {
	return h.history, nil
}

func newInspectCore(t *testing.T, cl ControlClient) *Core {
	t.Helper()
	core, err := NewCore(CoreOptions{NoAutostart: true, ControlClient: cl})
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	t.Cleanup(func() { _ = core.Close() })
	return core
}

func TestCoreInspectReturnsRunviewShape(t *testing.T) {
	dir := t.TempDir()
	eventLog := filepath.Join(dir, "run.log")
	rows := []map[string]any{
		{"event": "agent.message_chunk", "runtime_id": "rt_1", "seq": 1, "ts": 1.0, "delta": "hello"},
		{"event": "tool.call", "runtime_id": "rt_1", "seq": 2, "ts": 2.0, "id": "tool-1", "title": "bash", "status": "running", "input": "echo hi"},
		{"event": "permission.request", "runtime_id": "rt_1", "seq": 3, "ts": 3.0, "request_id": "req-1", "question": "Allow?", "tool": "bash", "options": []any{map[string]any{"option_id": "allow", "label": "Allow", "kind": "allow"}}},
	}
	var lines []string
	for _, row := range rows {
		encoded, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, string(encoded))
	}
	if err := os.WriteFile(eventLog, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	fake := &fakeClient{statusResult: map[string]any{
		"runtime_id": "rt_1",
		"status":     "waiting",
		"phase":      "waiting",
		"pending_permission": map[string]any{
			"request_id": "req-1",
			"question":   "Allow?",
			"tool":       "bash",
			"options": []any{
				map[string]any{"option_id": "allow", "label": "Allow", "kind": "allow"},
			},
		},
		"final_output": "status answer",
	}}
	core := newInspectCore(t, fake)
	if err := core.registry.Store(&RunInfo{
		RunID:        "run_1",
		Label:        "worker",
		RuntimeID:    "rt_1",
		EventLogPath: eventLog,
	}); err != nil {
		t.Fatal(err)
	}

	res, err := core.ExecuteTool(context.Background(), "inspect", json.RawMessage(`{"run_id":"run_1"}`), CallContext{})
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if res.IsError {
		t.Fatalf("inspect returned tool error: %+v", res)
	}
	if _, ok := res.Structured.(runview.InspectResult); !ok {
		t.Fatalf("inspect Structured = %T, want runview.InspectResult", res.Structured)
	}
	encoded, err := json.Marshal(res.Structured)
	if err != nil {
		t.Fatalf("marshal inspect result: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatal(err)
	}
	wantKeys := map[string]bool{
		"run_id": true, "label": true, "status": true, "snapshot": true,
		"transcript": true, "tools": true, "live_tools": true,
		"permissions": true, "pending_permission": true, "final_output": true,
	}
	for key := range wantKeys {
		if _, ok := got[key]; !ok {
			t.Errorf("inspect JSON missing key %q: %s", key, encoded)
		}
	}
	for key := range got {
		if !wantKeys[key] {
			t.Errorf("inspect JSON has unexpected key %q: %s", key, encoded)
		}
	}
	if got["run_id"] != "run_1" || got["label"] != "worker" {
		t.Errorf("inspect identity = run_id %v label %v", got["run_id"], got["label"])
	}
	if got["final_output"] != "status answer" {
		t.Errorf("inspect final_output = %v, want status answer", got["final_output"])
	}
	pending, ok := got["pending_permission"].(map[string]any)
	if !ok || pending["request_id"] != "req-1" {
		t.Fatalf("pending_permission = %#v", got["pending_permission"])
	}
	snapshot, ok := got["snapshot"].(map[string]any)
	if !ok {
		t.Fatalf("snapshot = %#v", got["snapshot"])
	}
	for key := range snapshot {
		if strings.HasPrefix(key, "_") {
			t.Errorf("snapshot leaked private reducer field %q", key)
		}
	}
	transcript, _ := got["transcript"].([]any)
	foundHello := false
	for _, entry := range transcript {
		if m, ok := entry.(map[string]any); ok && m["text"] == "hello" {
			foundHello = true
		}
	}
	if !foundHello {
		t.Errorf("transcript missing event text: %#v", transcript)
	}
	tools, _ := got["tools"].([]any)
	if len(tools) == 0 {
		t.Errorf("tools = %#v, want the tool call from the event log", tools)
	}
	if res.Text == "" {
		t.Fatal("inspect Text is empty, want JSON rendering")
	}
	var textMap map[string]any
	if err := json.Unmarshal([]byte(res.Text), &textMap); err != nil {
		t.Fatalf("inspect Text is not JSON: %v", err)
	}
	if !reflect.DeepEqual(textMap, got) {
		t.Fatalf("inspect Text shape differs from Structured")
	}
}

func TestCoreInspectHistoryFallback(t *testing.T) {
	fake := &historyFakeClient{
		fakeClient: &fakeClient{statusResult: map[string]any{
			"runtime_id": "rt_hist",
			"status":     "done",
			"phase":      "done",
		}},
		history: client.HistoryResult{
			LatestSeq: 2,
			Events: []map[string]any{
				{"event": "agent.message_chunk", "runtime_id": "rt_hist", "seq": 1, "ts": 1.0, "delta": "from history"},
				{"event": "session.end", "runtime_id": "rt_hist", "seq": 2, "ts": 2.0, "final_output": "history done"},
			},
		},
	}
	core := newInspectCore(t, fake)
	if err := core.registry.Store(&RunInfo{
		RunID:     "run_hist",
		Label:     "hist",
		RuntimeID: "rt_hist",
	}); err != nil {
		t.Fatal(err)
	}
	res, err := core.ExecuteTool(context.Background(), "inspect", json.RawMessage(`{"run_id":"run_hist"}`), CallContext{})
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	encoded, _ := json.Marshal(res.Structured)
	var got map[string]any
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatal(err)
	}
	transcript, _ := got["transcript"].([]any)
	found := false
	for _, entry := range transcript {
		if m, ok := entry.(map[string]any); ok && m["text"] == "from history" {
			found = true
		}
	}
	if !found {
		t.Fatalf("history fallback transcript = %#v, want from history", transcript)
	}
	if got["final_output"] != "history done" {
		t.Fatalf("final_output = %v, want history done", got["final_output"])
	}
}

func TestCoreWorkflowCancelDefaultActorContract(t *testing.T) {
	fake := &fakeClient{workflowCancelResult: map[string]any{"status": "canceled"}}
	core := newInspectCore(t, fake)
	raw := json.RawMessage(`{"action":"cancel","workflow_id":"wf_1","reason":"why"}`)

	res, err := core.ExecuteTool(context.Background(), "workflow", raw, CallContext{})
	if err != nil {
		t.Fatalf("workflow cancel without actor: %v", err)
	}
	if !res.IsError || res.ErrorCode != "invalid_request" {
		t.Fatalf("empty DefaultCancelActor result = %+v, want invalid_request tool error", res)
	}
	if len(fake.workflowCancelCalls) != 0 {
		t.Fatalf("refused cancel reached client: %+v", fake.workflowCancelCalls)
	}

	res, err = core.ExecuteTool(context.Background(), "workflow", raw, CallContext{DefaultCancelActor: "mcp"})
	if err != nil {
		t.Fatalf("workflow cancel with mcp actor: %v", err)
	}
	if res.IsError {
		t.Fatalf("workflow cancel with mcp actor = tool error %+v", res)
	}
	if len(fake.workflowCancelCalls) != 1 || fake.workflowCancelCalls[0].actor != "mcp" {
		t.Fatalf("cancel calls = %+v, want actor mcp", fake.workflowCancelCalls)
	}
}

// concurrentCoreClient is a race-safe ControlClient for concurrent ExecuteTool
// tests. It embeds the interface so only the methods a test exercises need
// implementations.
type concurrentCoreClient struct {
	ControlClient
	mu      sync.Mutex
	spawns  map[string]map[string]any
	cancels map[string]string
}

func newConcurrentCoreClient() *concurrentCoreClient {
	return &concurrentCoreClient{
		spawns:  make(map[string]map[string]any),
		cancels: make(map[string]string),
	}
}

func (c *concurrentCoreClient) Closed() bool { return false }
func (c *concurrentCoreClient) Close() error { return nil }

func (c *concurrentCoreClient) List() ([]map[string]any, error) { return nil, nil }

func (c *concurrentCoreClient) Status(runtimeID string) (map[string]any, error) {
	return map[string]any{"runtime_id": runtimeID, "status": "running"}, nil
}

func (c *concurrentCoreClient) Spawn(params map[string]any) (map[string]any, error) {
	label, _ := params["label"].(string)
	c.mu.Lock()
	c.spawns[label] = params
	c.mu.Unlock()
	return map[string]any{"runtime_id": "rt_" + label, "session_id": "ses_" + label}, nil
}

func (c *concurrentCoreClient) SpawnMCP(params map[string]any) (map[string]any, error) {
	return c.Spawn(params)
}

func (c *concurrentCoreClient) WorkflowCancel(workflowID, actor, _ string) (map[string]any, error) {
	c.mu.Lock()
	c.cancels[workflowID] = actor
	c.mu.Unlock()
	return map[string]any{"status": "canceled"}, nil
}

func (c *concurrentCoreClient) MessagePreflightContext(context.Context) (messaging.PreflightResult, error) {
	return messaging.PreflightResult{Protocol: messaging.ProtocolVersion, Generation: "gen-test"}, nil
}

func TestCoreConcurrentExecuteToolCallContextsDoNotCrossContaminate(t *testing.T) {
	cl := newConcurrentCoreClient()
	core, err := NewCore(CoreOptions{NoAutostart: true, ControlClient: cl})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = core.Close() })

	const workers = 24
	var wg sync.WaitGroup
	errs := make(chan error, workers*3)

	for i := 0; i < workers; i++ {
		i := i
		wg.Add(4)
		go func() {
			defer wg.Done()
			label := fmt.Sprintf("worker-%d", i)
			parent := fmt.Sprintf("parent-%d", i)
			args, _ := json.Marshal(map[string]any{"dir": t.TempDir(), "label": label, "prompt": "work"})
			res, err := core.ExecuteTool(context.Background(), "spawn", args, CallContext{
				ParentRunID:          parent,
				ParentSupervisorPath: "",
			})
			if err != nil {
				errs <- fmt.Errorf("spawn %s: %w", label, err)
				return
			}
			out, _ := res.Structured.(map[string]any)
			if out["label"] != label {
				errs <- fmt.Errorf("spawn %d label = %v, want %s", i, out["label"], label)
				return
			}
			cl.mu.Lock()
			params := cl.spawns[label]
			cl.mu.Unlock()
			if got, _ := params["parent_run_id"].(string); got != parent {
				errs <- fmt.Errorf("spawn %s parent_run_id = %q, want %q", label, got, parent)
			}
		}()
		go func() {
			defer wg.Done()
			actor := fmt.Sprintf("actor-%d", i)
			wf := fmt.Sprintf("wf-%d", i)
			raw, _ := json.Marshal(map[string]any{"action": "cancel", "workflow_id": wf, "reason": "why"})
			res, err := core.ExecuteTool(context.Background(), "workflow", raw, CallContext{DefaultCancelActor: actor})
			if err != nil {
				errs <- fmt.Errorf("workflow %s: %w", wf, err)
				return
			}
			if res.IsError {
				errs <- fmt.Errorf("workflow %s refused: %+v", wf, res)
				return
			}
			cl.mu.Lock()
			got := cl.cancels[wf]
			cl.mu.Unlock()
			if got != actor {
				errs <- fmt.Errorf("workflow %s actor = %q, want %q", wf, got, actor)
			}
		}()
		go func() {
			defer wg.Done()
			// Empty DefaultCancelActor must keep rejecting even while other
			// calls supply actors concurrently.
			wf := fmt.Sprintf("wf-empty-%d", i)
			raw, _ := json.Marshal(map[string]any{"action": "cancel", "workflow_id": wf, "reason": "why"})
			res, err := core.ExecuteTool(context.Background(), "workflow", raw, CallContext{})
			if err != nil {
				errs <- fmt.Errorf("empty-actor workflow %s: %w", wf, err)
				return
			}
			if !res.IsError || res.ErrorCode != "invalid_request" {
				errs <- fmt.Errorf("empty-actor workflow %s = %+v, want invalid_request", wf, res)
				return
			}
			cl.mu.Lock()
			_, called := cl.cancels[wf]
			cl.mu.Unlock()
			if called {
				errs <- fmt.Errorf("empty-actor workflow %s reached the client", wf)
			}
		}()
		go func() {
			defer wg.Done()
			surface := messaging.Surface(fmt.Sprintf("surface-%d", i))
			ms, err := core.messageSurfaceFor(context.Background(), json.RawMessage(`{"action":"list"}`), CallContext{Surface: surface})
			if err != nil {
				errs <- fmt.Errorf("surface %s: %w", surface, err)
				return
			}
			defer ms.close()
			if got := ms.provider.Surface(); got != surface {
				errs <- fmt.Errorf("surface = %q, want %q", got, surface)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	cl.mu.Lock()
	defer cl.mu.Unlock()
	if len(cl.spawns) != workers {
		t.Fatalf("captured spawns = %d, want %d", len(cl.spawns), workers)
	}
	for i := 0; i < workers; i++ {
		label := fmt.Sprintf("worker-%d", i)
		if got, _ := cl.spawns[label]["parent_run_id"].(string); got != fmt.Sprintf("parent-%d", i) {
			t.Errorf("%s parent_run_id = %q, want parent-%d", label, got, i)
		}
	}
}

func TestCoreCloseReleasesSupervisorResources(t *testing.T) {
	fake := &fakeClient{}
	core, err := NewCore(CoreOptions{NoAutostart: true, ControlClient: fake})
	if err != nil {
		t.Fatal(err)
	}
	if err := core.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if fake.closeCalls != 1 {
		t.Fatalf("control client close calls = %d, want 1", fake.closeCalls)
	}
	if core.controlClient != nil || core.lifecycle != nil || !core.closed {
		t.Fatalf("close state = client %v lifecycle %v closed %v", core.controlClient, core.lifecycle, core.closed)
	}
	if err := core.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if fake.closeCalls != 1 {
		t.Fatalf("second Close re-closed client: calls = %d, want 1", fake.closeCalls)
	}
}
