package bridge

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	ctrl "github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

func TestFailedBridgeInitDoesNotPinHost(t *testing.T) {
	for _, name := range []string{"AVENOR_RUN_ID", "AVENOR_RUNTIME_ID", "AVENOR_BROKER_TOKEN"} {
		t.Setenv(name, "")
	}
	h := start(t, "")
	h.send(`{"jsonrpc":"2.0","id":1,"method":"bridge.init","params":{"protocol_version":1,"host":"opencode","central":{"broker_url":""}}}`)
	h.expect("1", -32602)
	h.send(`{"jsonrpc":"2.0","id":2,"method":"bridge.init","params":{"protocol_version":1,"host":"pi"}}`)
	got := h.expect("2", 0).Result.(map[string]any)
	if got["host"] != "pi" || got["mode"] != "host" || got["protocol_version"] != 1.0 {
		t.Fatalf("retry init result = %#v", got)
	}
}

type altStableHandler struct {
	spawns chan map[string]any
}

func (h *altStableHandler) SpawnMCP(params json.RawMessage) (any, error) {
	var p map[string]any
	_ = json.Unmarshal(params, &p)
	select {
	case h.spawns <- p:
	default:
	}
	return map[string]any{"runtime_id": "rt_alt", "session_id": "ses_alt"}, nil
}

func (h *altStableHandler) Spawn(json.RawMessage) (any, error) { return nil, nil }
func (h *altStableHandler) List() any                          { return []any{} }
func (h *altStableHandler) Shutdown(string) error              { return nil }
func (h *altStableHandler) RuntimeStatus(string) (any, error)  { return nil, nil }
func (h *altStableHandler) RuntimeWaitTurn(context.Context, string, time.Duration) (any, error) {
	return nil, nil
}
func (h *altStableHandler) RuntimeCancel(string) error              { return nil }
func (h *altStableHandler) RuntimeCancelChild(string, string) error { return nil }
func (h *altStableHandler) RuntimePromptWithMode(string, string, ctrl.PromptOptions) error {
	return nil
}
func (h *altStableHandler) RuntimePromptChild(string, string, string, ctrl.PromptOptions) error {
	return nil
}
func (h *altStableHandler) RuntimeAnswerPermission(string, string, string, string) error { return nil }
func (h *altStableHandler) RuntimeAnswerChildPermission(string, string, string, string, string) error {
	return nil
}
func (h *altStableHandler) RuntimeSendToParent(string, string) error { return nil }
func (h *altStableHandler) MessageTransport() (messaging.Transport, error) {
	return nil, nil
}
func (h *altStableHandler) Resume(messaging.Caller, messaging.ResumeRequest) (messaging.ResumeResult, error) {
	return messaging.ResumeResult{}, nil
}
func (h *altStableHandler) SessionRename(messaging.Caller, string, string) (messaging.RenameResult, error) {
	return messaging.RenameResult{}, nil
}
func (h *altStableHandler) SessionWorkingOn(messaging.Caller, string, string) (messaging.WorkingOnResult, error) {
	return messaging.WorkingOnResult{}, nil
}
func (h *altStableHandler) SessionLast(string) (broker.LastAgentMessage, bool, error) {
	return broker.LastAgentMessage{}, false, nil
}
func (h *altStableHandler) SessionLastSet(messaging.Caller, string, string, string, bool) error {
	return nil
}
func (h *altStableHandler) MessageBind(messaging.Caller, messaging.MessageBindRequest) (messaging.MessageBindResult, error) {
	return messaging.MessageBindResult{}, nil
}
func (h *altStableHandler) MessageBindLookup(messaging.Caller, messaging.MessageBindRequest) (messaging.MessageBindResult, error) {
	return messaging.MessageBindResult{}, nil
}
func (h *altStableHandler) TreeBudgetStatus() any       { return nil }
func (h *altStableHandler) WaitForCapacityMS(int) error { return nil }

func startAltSupervisor(t *testing.T) (string, *altStableHandler) {
	t.Helper()
	home, err := os.MkdirTemp("", "avbr-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })
	t.Setenv("AVENOR_HOME", home)
	sockets := filepath.Join(home, "sockets")
	if err := os.MkdirAll(sockets, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(sockets, "avenor-mcp-alt.sock")
	cap, err := ctrl.GenerateOwnerCapability()
	if err != nil {
		t.Fatal(err)
	}
	srv := ctrl.NewServer(ctrl.NewState("run_alt", "alt", 0), cap)
	handler := &altStableHandler{spawns: make(chan map[string]any, 4)}
	srv.SetStableHandler(handler)
	if err := srv.Start(path); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Stop() })
	return path, handler
}

func TestSpawnParentRouteOnMatchingAndAlternateSupervisor(t *testing.T) {
	h, c := startDSH(t, nil)
	h.call("session.bind", bindA)
	matched := h.call("tool.call", `{"tool":"spawn","session_id":"alice","args":{"prompt":"work","backend":"pi","messaging":true}}`)
	structured := matched["structured"].(map[string]any)
	if structured["parent_route"] != true {
		t.Fatalf("matching supervisor parent_route = %#v", structured["parent_route"])
	}
	if warning, ok := structured["parent_warning"]; ok {
		t.Fatalf("matching supervisor reported parent_warning: %#v", warning)
	}
	if p := <-c.spawned; p["parent_run_id"] != "alice" {
		t.Fatalf("matched spawn params = %#v", p)
	}

	altPath, alt := startAltSupervisor(t)
	args, err := json.Marshal(map[string]any{
		"tool": "spawn", "session_id": "alice",
		"args": map[string]any{"prompt": "work", "backend": "pi", "messaging": true, "supervisor_id": altPath},
	})
	if err != nil {
		t.Fatal(err)
	}
	res := h.call("tool.call", string(args))
	altStructured := res["structured"].(map[string]any)
	if altStructured["parent_route"] != false {
		t.Fatalf("alternate supervisor parent_route = %#v", altStructured["parent_route"])
	}
	if warning, _ := altStructured["parent_warning"].(string); warning == "" {
		t.Fatalf("alternate supervisor parent_warning = %#v", altStructured)
	}
	select {
	case p := <-alt.spawns:
		if _, ok := p["parent_run_id"]; ok {
			t.Fatalf("alternate supervisor received parent_run_id: %#v", p)
		}
	case <-time.After(time.Second):
		t.Fatal("alternate supervisor did not receive spawn")
	}
}

func TestBindReturnsSupervisorSocket(t *testing.T) {
	h, _ := startDSH(t, nil)
	b := h.call("session.bind", bindA)
	if b["supervisor_socket"] != "sock" {
		t.Fatalf("session.bind supervisor_socket = %#v, want sock", b["supervisor_socket"])
	}
}

func TestMatchingShutdownDropsConversationBinding(t *testing.T) {
	h, c := startDSH(t, nil)
	h.call("session.bind", bindA)
	if c.binds.Load() != 1 {
		t.Fatalf("binds = %d, want 1", c.binds.Load())
	}
	got := h.call("tool.call", `{"tool":"shutdown","args":{}}`)
	if got["is_error"] != false {
		t.Fatalf("shutdown failed: %#v", got)
	}
	h.call("session.bind", bindA)
	if c.binds.Load() != 2 {
		t.Fatalf("binds after matching shutdown = %d, want 2", c.binds.Load())
	}
}
