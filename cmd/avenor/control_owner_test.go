package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/control/controltest"
)

// gatedHandler records the owner-gated methods a control command reaches.
// Every method it does not override fails the test by panicking, so an
// unexpected call path cannot pass silently.
type gatedHandler struct {
	control.StableHandler
	calls []string
}

func (h *gatedHandler) record(method string) { h.calls = append(h.calls, method) }

func (h *gatedHandler) List() any {
	return []map[string]any{{"runtime_id": "rt_1"}}
}

func (h *gatedHandler) Spawn(json.RawMessage) (any, error) {
	h.record("spawn")
	return map[string]any{"run_id": "run_spawned"}, nil
}

func (h *gatedHandler) RuntimeCancel(string) error {
	h.record("cancel")
	return nil
}

func (h *gatedHandler) RuntimeCancelChild(string, string) error {
	h.record("cancel-child")
	return nil
}

func (h *gatedHandler) RuntimePromptWithMode(_, _ string, opts control.PromptOptions) error {
	h.record("prompt:" + string(opts.Mode))
	return nil
}

func (h *gatedHandler) RuntimePromptChild(_, _, _ string, opts control.PromptOptions) error {
	h.record("prompt-child:" + string(opts.Mode))
	return nil
}

func (h *gatedHandler) RuntimeAnswerPermission(_, _, _, _ string) error {
	h.record("answer-permission")
	return nil
}

func (h *gatedHandler) Shutdown(string) error {
	h.record("shutdown")
	return nil
}

// startOwnerControlServer starts a control server that has published its owner
// record and returns its socket path.
func startOwnerControlServer(t *testing.T, handler control.StableHandler) string {
	t.Helper()
	srv, _ := controltest.NewServer(control.NewState("run_1", "", 0))
	srv.SetStableHandler(handler)
	dir, err := os.MkdirTemp("", "ctl")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "control.sock")
	startOwnerControlServerAt(t, srv, socket)
	return socket
}

// startOwnerControlServerAt serves handler on socket, which the caller chose — a
// derived conversation socket, for example.
func startOwnerControlServerAt(t *testing.T, srv *control.ControlServer, socket string) {
	t.Helper()
	if err := srv.Start(socket); err != nil {
		t.Fatalf("start control server: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop() })
}

// TestControlReadVerbsNeedNoOwnerRecord proves the read-only verbs reach a
// live socket that never published an owner record: they dial without
// credentials, so no record is loaded or transmitted.
func TestControlReadVerbsNeedNoOwnerRecord(t *testing.T) {
	socket := startOwnerControlServer(t, &gatedHandler{})
	if err := os.Remove(control.OwnerRecordPath(socket)); err != nil {
		t.Fatalf("remove owner record: %v", err)
	}
	for _, verb := range []string{"status", "list"} {
		if code := runDeclared([]string{"control", "--socket", socket, verb}, os.Stdout, os.Stderr); code != 0 {
			t.Fatalf("control %s = %d, want 0 without an owner record", verb, code)
		}
	}
}

// TestControlCommandsAttachAsOwner proves every gated verb the control command
// reaches still works now that a bare connection carries no owner authority.
func TestControlCommandsAttachAsOwner(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"spawn", []string{"spawn", "--prompt", "work"}, "spawn"},
		{"cancel", []string{"cancel", "rt_1"}, "cancel"},
		{"prompt", []string{"prompt", "hello", "rt_1"}, "prompt:follow-up"},
		{"prompt steer", []string{"prompt", "hello", "rt_1", "--steer"}, "prompt:steer"},
		{"prompt interrupt", []string{"prompt", "hello", "rt_1", "--interrupt"}, "prompt:interrupt"},
		{"answer-permission", []string{"answer-permission", "req_1", "allow", "rt_1"}, "answer-permission"},
		{"shutdown", []string{"shutdown"}, "shutdown"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			handler := &gatedHandler{}
			socket := startOwnerControlServer(t, handler)
			args := append([]string{"--socket", socket}, tc.args...)
			if code := runDeclared(append([]string{"control"}, args...), os.Stdout, os.Stderr); code != 0 {
				t.Fatalf("control %v = %d, want 0", tc.args, code)
			}
			if len(handler.calls) != 1 || handler.calls[0] != tc.want {
				t.Fatalf("handler calls = %v, want [%s]", handler.calls, tc.want)
			}
		})
	}
}
