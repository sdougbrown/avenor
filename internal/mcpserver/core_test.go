package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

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

func TestServerConcurrentFirstCallSharesCore(t *testing.T) {
	s := &Server{}
	defer s.Close()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			<-start
			core := s.coreForCall()
			if core != s.Core || core.registry == nil || core.registry != s.registry {
				t.Error("call did not observe the shared core and registry")
			}
		})
	}
	close(start)
	wg.Wait()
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

// inspectRaceClient answers one status read without mutating shared state, so
// concurrent inspect calls exercise only Core and registry synchronization.
type inspectRaceClient struct {
	ControlClient
}

func (c *inspectRaceClient) Closed() bool                    { return false }
func (c *inspectRaceClient) Close() error                    { return nil }
func (c *inspectRaceClient) List() ([]map[string]any, error) { return nil, nil }
func (c *inspectRaceClient) Status(runtimeID string) (map[string]any, error) {
	return map[string]any{
		"runtime_id": runtimeID,
		"status":     "running",
		"phase":      "working",
		"label":      "shared",
		"event_path": "/nonexistent/avenor-inspect-race.log",
	}, nil
}

func TestCoreInspectConcurrentRegistryReadDoesNotMutateSharedEntry(t *testing.T) {
	core := newInspectCore(t, &inspectRaceClient{})
	if err := core.registry.Store(&RunInfo{
		RunID:     "run_shared",
		Label:     "shared",
		RuntimeID: "rt_shared",
	}); err != nil {
		t.Fatal(err)
	}

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := core.ExecuteTool(context.Background(), "inspect", json.RawMessage(`{"run_id":"run_shared"}`), CallContext{})
			if err != nil {
				errs <- fmt.Errorf("inspect: %w", err)
				return
			}
			if res.IsError {
				errs <- fmt.Errorf("inspect returned tool error: %+v", res)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	if got := core.registry.Lookup("", "run_shared"); got != nil && got.EventLogPath != "" {
		t.Fatalf("registry EventLogPath = %q, want it untouched by inspect fallback", got.EventLogPath)
	}
}

type gatedShutdownClient struct {
	ControlClient
	mu              sync.Mutex
	shuttingDown    bool
	closed          bool
	shutdownCalls   int
	closeCalls      int
	shutdownEntered chan struct{}
	shutdownRelease chan struct{}
	enteredOnce     sync.Once
}

func newGatedShutdownClient() *gatedShutdownClient {
	return &gatedShutdownClient{
		shutdownEntered: make(chan struct{}),
		shutdownRelease: make(chan struct{}),
	}
}

func (c *gatedShutdownClient) Closed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed || c.shuttingDown
}

func (c *gatedShutdownClient) Close() error {
	c.mu.Lock()
	c.closed = true
	c.closeCalls++
	c.mu.Unlock()
	return nil
}

func (c *gatedShutdownClient) Shutdown(string) error {
	c.mu.Lock()
	c.shuttingDown = true
	c.shutdownCalls++
	c.mu.Unlock()
	c.enteredOnce.Do(func() { close(c.shutdownEntered) })
	<-c.shutdownRelease
	return nil
}

type replacementLifecycleClient struct {
	ControlClient
	mu     sync.Mutex
	closed bool
}

func (c *replacementLifecycleClient) Closed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *replacementLifecycleClient) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return nil
}

func TestCoreShutdownSerializesSupervisorReplacement(t *testing.T) {
	oldClient := newGatedShutdownClient()
	core, err := NewCore(CoreOptions{ControlClient: oldClient})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = core.Close() })
	core.supervisorMu.Lock()
	core.lifecycle = &supervisorLifecycle{SocketPath: "/old.sock", Client: oldClient, Shared: true}
	core.defaultSupervisorPath = "/old.sock"
	core.supervisorMu.Unlock()

	replacement := &replacementLifecycleClient{}
	const replacementPath = "/replacement.sock"
	replacementStarted := make(chan struct{}, 1)
	origStart := startSupervisorFunc
	defer func() { startSupervisorFunc = origStart }()
	startSupervisorFunc = func(string, time.Duration, string) (*supervisorLifecycle, error) {
		select {
		case replacementStarted <- struct{}{}:
		default:
		}
		return &supervisorLifecycle{SocketPath: replacementPath, Client: replacement, Shared: true}, nil
	}

	shutdownDone := make(chan error, 1)
	go func() {
		_, err := core.ExecuteTool(context.Background(), "shutdown", json.RawMessage(`{}`), CallContext{})
		shutdownDone <- err
	}()
	select {
	case <-oldClient.shutdownEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown never entered lifecycle shutdown")
	}

	type acquireResult struct {
		cl   ControlClient
		path string
		err  error
	}
	acquireDone := make(chan acquireResult, 1)
	go func() {
		cl, cleanup, path, err := core.acquireSupervisor("", ownerAccess)
		if cleanup != nil {
			cleanup()
		}
		acquireDone <- acquireResult{cl: cl, path: path, err: err}
	}()

	select {
	case <-replacementStarted:
		// A replacement started while shutdown was still active.
	case <-time.After(50 * time.Millisecond):
		// Serialized: acquisition waits behind shutdown.
	}
	close(oldClient.shutdownRelease)

	if err := <-shutdownDone; err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	got := <-acquireDone
	if got.err != nil {
		t.Fatalf("concurrent client acquisition: %v", got.err)
	}
	if got.path != replacementPath {
		t.Fatalf("acquired supervisor path = %q, want %q", got.path, replacementPath)
	}

	core.supervisorMu.Lock()
	lifecycle := core.lifecycle
	controlClient := core.controlClient
	path := core.defaultSupervisorPath
	core.supervisorMu.Unlock()
	if lifecycle == nil || lifecycle.Client != replacement {
		t.Fatalf("lifecycle after shutdown = %v, want the replacement lifecycle preserved", lifecycle)
	}
	if controlClient != replacement {
		t.Fatalf("control client after shutdown = %v, want the replacement client preserved", controlClient)
	}
	if path != replacementPath {
		t.Fatalf("default supervisor path after shutdown = %q, want %q", path, replacementPath)
	}
}

func TestCoreSupervisorClientRejectsRegistrationAfterClose(t *testing.T) {
	sockets := stubSocketsRoot(t, shortSocketDir(t))
	socketPath := filepath.Join(sockets, "avenor-mcp-close.sock")
	_, _, _, stop := startStubSupervisorListener(t, socketPath)
	defer stop()

	origAttach := attachSupervisorClient
	defer func() { attachSupervisorClient = origAttach }()
	dialed := make(chan *client.Client, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(closeRelease)
	attachSupervisorClient = func(p string) (*client.Client, error) {
		cl, err := origAttach(p)
		if err != nil {
			return nil, err
		}
		dialed <- cl
		<-release
		return cl, nil
	}

	core, err := NewCore(CoreOptions{NoAutostart: true, ControlClient: &fakeClient{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = core.Close() })

	type result struct {
		cl   ControlClient
		path string
		err  error
	}
	resCh := make(chan result, 1)
	go func() {
		cl, path, err := core.SupervisorClient(context.Background(), socketPath)
		resCh <- result{cl: cl, path: path, err: err}
	}()

	var dialedClient *client.Client
	select {
	case dialedClient = <-dialed:
	case <-time.After(5 * time.Second):
		t.Fatal("SupervisorClient never dialed")
	}
	if err := core.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closeRelease()

	select {
	case got := <-resCh:
		if got.err == nil {
			t.Fatalf("SupervisorClient after Close = path %q, want error", got.path)
		}
		if got.cl != nil {
			t.Fatalf("SupervisorClient after Close returned client %v, want nil", got.cl)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SupervisorClient did not return after release")
	}
	if !dialedClient.Closed() {
		t.Fatal("dialed client was not closed when Close won the registration race")
	}
	core.auxMu.Lock()
	aux := len(core.auxCleanups)
	core.auxMu.Unlock()
	if aux != 0 {
		t.Fatalf("auxCleanups = %d, want 0", aux)
	}
}

func TestCoreSupervisorClientDefaultLookupsDoNotAccumulateCleanups(t *testing.T) {
	fake := &fakeClient{}
	core, err := NewCore(CoreOptions{NoAutostart: true, ControlClient: fake})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = core.Close() })

	for i := 0; i < 4; i++ {
		cl, _, err := core.SupervisorClient(context.Background(), "")
		if err != nil {
			t.Fatalf("SupervisorClient %d: %v", i, err)
		}
		if cl != fake {
			t.Fatalf("SupervisorClient %d client = %v, want shared fake client", i, cl)
		}
	}
	core.auxMu.Lock()
	aux := len(core.auxCleanups)
	core.auxMu.Unlock()
	if aux != 0 {
		t.Fatalf("auxCleanups = %d, want 0 for default supervisor lookups", aux)
	}
}

func TestCoreExecuteToolNormalizesAmbiguousNameError(t *testing.T) {
	fake := &fakeClient{listResult: []map[string]any{
		{"runtime_id": "rt_dup_a", "label": "dup", "sentinel_file": "/tmp/avenor-run-a.done"},
		{"runtime_id": "rt_dup_b", "label": "dup", "sentinel_file": "/tmp/avenor-run-b.done"},
	}}
	core := newInspectCore(t, fake)
	res, err := core.ExecuteTool(context.Background(), "status", json.RawMessage(`{"run_id":"dup"}`), CallContext{})
	if err != nil {
		t.Fatalf("ExecuteTool returned Go error for ambiguous_name: %v", err)
	}
	if !res.IsError || res.ErrorCode != "ambiguous_name" {
		t.Fatalf("result = %+v, want IsError true with code ambiguous_name", res)
	}
	if res.Text == "" {
		t.Fatal("ambiguous_name tool result has empty text")
	}
	object, ok := res.Structured.(map[string]any)
	if !ok {
		t.Fatalf("Structured = %T, want map[string]any", res.Structured)
	}
	if object["code"] != "ambiguous_name" || object["text"] != res.Text {
		t.Fatalf("Structured = %#v, want code/text matching result", object)
	}
}

type spawnWaitCancelClient struct {
	ControlClient
	mu          sync.Mutex
	statusCalls int
	cancels     []string
	waitStarted chan struct{}
	waitOnce    sync.Once
}

func newSpawnWaitCancelClient() *spawnWaitCancelClient {
	return &spawnWaitCancelClient{waitStarted: make(chan struct{})}
}

func (c *spawnWaitCancelClient) Closed() bool                    { return false }
func (c *spawnWaitCancelClient) Close() error                    { return nil }
func (c *spawnWaitCancelClient) List() ([]map[string]any, error) { return nil, nil }
func (c *spawnWaitCancelClient) Status(runtimeID string) (map[string]any, error) {
	c.mu.Lock()
	c.statusCalls++
	n := c.statusCalls
	c.mu.Unlock()
	if n >= 2 {
		c.waitOnce.Do(func() { close(c.waitStarted) })
	}
	return map[string]any{
		"runtime_id": runtimeID,
		"status":     "running",
		"phase":      "working",
	}, nil
}
func (c *spawnWaitCancelClient) Spawn(params map[string]any) (map[string]any, error) {
	label, _ := params["label"].(string)
	return map[string]any{"runtime_id": "rt_" + label, "session_id": "ses_" + label}, nil
}
func (c *spawnWaitCancelClient) SpawnMCP(params map[string]any) (map[string]any, error) {
	return c.Spawn(params)
}
func (c *spawnWaitCancelClient) Cancel(runtimeID string) error {
	c.mu.Lock()
	c.cancels = append(c.cancels, runtimeID)
	c.mu.Unlock()
	return nil
}

func TestCoreSpawnWaitCancellationLeavesRunDiscoverable(t *testing.T) {
	cl := newSpawnWaitCancelClient()
	core, err := NewCore(CoreOptions{NoAutostart: true, ControlClient: cl})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = core.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type spawnOutcome struct {
		res ToolResult
		err error
	}
	done := make(chan spawnOutcome, 1)
	go func() {
		raw, _ := json.Marshal(map[string]any{"dir": t.TempDir(), "label": "wait-cancel", "prompt": "work"})
		res, err := core.ExecuteTool(ctx, "spawn", raw, CallContext{SpawnExtra: SpawnExtra{Wait: true}})
		done <- spawnOutcome{res: res, err: err}
	}()

	select {
	case <-cl.waitStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("spawn never entered wait")
	}
	cancel()

	select {
	case got := <-done:
		if got.err == nil {
			t.Fatalf("cancelled spawn wait returned nil error, result %+v", got.res)
		}
		if !errors.Is(got.err, context.Canceled) {
			t.Fatalf("cancelled spawn wait error = %v, want context.Canceled", got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("spawn wait did not return promptly after cancellation")
	}

	cl.mu.Lock()
	cancels := append([]string(nil), cl.cancels...)
	cl.mu.Unlock()
	if len(cancels) != 0 {
		t.Fatalf("cancelled spawn wait cancelled runs %v, want none", cancels)
	}

	res, err := core.ExecuteTool(context.Background(), "status", json.RawMessage(`{"run_id":"wait-cancel"}`), CallContext{})
	if err != nil {
		t.Fatalf("status after cancelled spawn wait: %v", err)
	}
	if res.IsError {
		t.Fatalf("status after cancelled spawn wait returned tool error: %+v", res)
	}
	out, ok := res.Structured.(statusToolOutput)
	if !ok {
		t.Fatalf("status Structured = %T, want statusToolOutput", res.Structured)
	}
	if out.Label == nil || *out.Label != "wait-cancel" {
		t.Fatalf("status label = %v, want wait-cancel", out.Label)
	}
}

func TestCoreExecuteToolSurfaceIsolation(t *testing.T) {
	cl := newConcurrentCoreClient()
	core, err := NewCore(CoreOptions{NoAutostart: true, ControlClient: cl})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = core.Close() })

	sidecarText := messaging.Repair("control_reply_unsupported", nil)
	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		surface := messaging.SurfaceSidecar
		if i%2 == 1 {
			surface = messaging.SurfaceMCP
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			raw := json.RawMessage(`{"action":"control_reply","target":"msg-1"}`)
			res, err := core.ExecuteTool(context.Background(), "message", raw, CallContext{Surface: surface})
			if err != nil {
				errs <- fmt.Errorf("surface %s: %w", surface, err)
				return
			}
			if !res.IsError || res.ErrorCode != "unsupported_action" {
				errs <- fmt.Errorf("surface %s result = %+v, want unsupported_action tool error", surface, res)
				return
			}
			if surface == messaging.SurfaceSidecar {
				if res.Text != sidecarText {
					errs <- fmt.Errorf("surface %s text = %q, want %q", surface, res.Text, sidecarText)
				}
			} else if res.Text == sidecarText || !strings.Contains(res.Text, "no surface can deliver one") {
				errs <- fmt.Errorf("surface %s text = %q, want the non-sidecar permission denial", surface, res.Text)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
