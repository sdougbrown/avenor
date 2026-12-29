package escalationbridge

import (
	"context"
	"encoding/json"
	"os"
	"sync"
	"time"
)

type fakeControl struct {
	mu        sync.Mutex
	waitFn    func(ctx context.Context, workflowID string, timeout time.Duration) (map[string]any, error)
	inspectFn func(ctx context.Context, workflowID string) (map[string]any, error)
	commandFn func(ctx context.Context, workflowID string, command json.RawMessage) (map[string]any, error)
	calls     []string
	commands  []json.RawMessage
	closed    bool
}

func (f *fakeControl) WorkflowWaitContext(ctx context.Context, workflowID string, timeout time.Duration) (map[string]any, error) {
	f.mu.Lock()
	f.calls = append(f.calls, "workflow.wait")
	f.mu.Unlock()
	if f.waitFn != nil {
		return f.waitFn(ctx, workflowID, timeout)
	}
	return map[string]any{"terminal": true, "instance": map[string]any{"status": "completed"}}, nil
}

func (f *fakeControl) WorkflowInspectContext(ctx context.Context, workflowID string) (map[string]any, error) {
	f.mu.Lock()
	f.calls = append(f.calls, "workflow.inspect")
	f.mu.Unlock()
	if f.inspectFn != nil {
		return f.inspectFn(ctx, workflowID)
	}
	return map[string]any{}, nil
}

func (f *fakeControl) WorkflowCommandContext(ctx context.Context, workflowID string, command json.RawMessage) (map[string]any, error) {
	f.mu.Lock()
	f.calls = append(f.calls, "workflow.command")
	f.commands = append(f.commands, append(json.RawMessage(nil), command...))
	f.mu.Unlock()
	if f.commandFn != nil {
		return f.commandFn(ctx, workflowID, command)
	}
	return map[string]any{}, nil
}

func (f *fakeControl) Close() error {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	return nil
}

func (f *fakeControl) callNames() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func (f *fakeControl) recordedCommands() []json.RawMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]json.RawMessage(nil), f.commands...)
}

func (f *fakeControl) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Sleep(ctx context.Context, duration time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	c.now = c.now.Add(duration)
	c.mu.Unlock()
	return nil
}

func writeTemplate(t interface{ Fatal(...any) }, path string, content string) {
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func parkedDetail() map[string]any {
	return map[string]any{
		"instance": map[string]any{"status": "active"},
		"activations": []any{
			map[string]any{
				"activation_id":    "act_1",
				"node_id":          "merge-auth",
				"status":           "awaiting_gate",
				"selected_outcome": "authorized",
			},
		},
		"gates":   nil,
		"outputs": []any{map[string]any{"definition_id": "head_sha", "revision": 2, "value": `"abc123"`}},
	}
}

func terminalDetail(status, outcome string) map[string]any {
	detail := parkedDetail()
	detail["instance"] = map[string]any{"status": status, "terminal_outcome": outcome}
	return detail
}
