package bridge

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/mcpserver"
)

type control struct {
	mcpserver.ControlClient
	spawned  chan map[string]any
	waiting  chan struct{}
	statuses atomic.Int32
	calls    atomic.Int32
	closed   atomic.Bool
}

func (c *control) Closed() bool                    { c.calls.Add(1); return false }
func (c *control) Close() error                    { c.closed.Store(true); return nil }
func (c *control) Shutdown(string) error           { return nil }
func (c *control) List() ([]map[string]any, error) { c.calls.Add(1); return nil, nil }
func (c *control) Status(id string) (map[string]any, error) {
	c.calls.Add(1)
	if c.statuses.Add(1) == 2 {
		close(c.waiting)
	}
	return map[string]any{"runtime_id": id, "status": "running", "phase": "working"}, nil
}
func (c *control) SpawnMCP(p map[string]any) (map[string]any, error) {
	c.calls.Add(1)
	c.spawned <- p
	return map[string]any{"runtime_id": "rt1", "session_id": "s1"}, nil
}

type host struct {
	t    *testing.T
	in   *os.File
	out  *json.Decoder
	done chan struct{}
	cl   *control
}

func pipe(t *testing.T) (*os.File, *os.File) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close(); w.Close() })
	return r, w
}
func start(t *testing.T, flag string) *host {
	t.Helper()
	return startWithClient(t, flag, nil)
}

func startWithClient(t *testing.T, flag string, client mcpserver.ControlClient) *host {
	t.Helper()
	t.Setenv("AVENOR_HOME", t.TempDir())
	in, w := pipe(t)
	r, out := pipe(t)
	deadline := time.Now().Add(15 * time.Second)
	_ = r.SetReadDeadline(deadline)
	_ = w.SetWriteDeadline(deadline)
	cl := &control{spawned: make(chan map[string]any, 1), waiting: make(chan struct{})}
	if client == nil {
		client = cl
	}
	h := &host{t, w, json.NewDecoder(r), make(chan struct{}), cl}
	go func() {
		defer close(h.done)
		Serve(t.Context(), in, out, flag, mcpserver.CoreOptions{ControlClient: client, SupervisorSocket: "sock"})
	}()
	t.Cleanup(func() { w.Close(); h.wait() })
	return h
}
func (h *host) wait() {
	h.t.Helper()
	select {
	case <-h.done:
	case <-time.After(budget + 3*time.Second):
		h.t.Fatal("bridge did not exit")
	}
}
func (h *host) send(line string) {
	h.t.Helper()
	if _, err := fmt.Fprintln(h.in, line); err != nil {
		h.t.Fatal(err)
	}
}
func (h *host) expect(id string, code int) response {
	h.t.Helper()
	var got response
	if err := h.out.Decode(&got); err != nil {
		h.t.Fatal(err)
	}
	if string(got.ID) != id || got.JSONRPC != "2.0" || (code == 0 && got.Error != nil) || (code != 0 && (got.Error == nil || got.Error.Code != code)) {
		h.t.Fatalf("want id=%s code=%d, got %+v error=%+v", id, code, got, got.Error)
	}
	return got
}

const initLine = `{"jsonrpc":"2.0","id":1,"method":"bridge.init","params":{"protocol_version":1,"host":"pi","default_dir":"/work"}}`
const shutdownLine = `{"jsonrpc":"2.0","id":9,"method":"bridge.shutdown","params":{}}`

func TestLazyInitAndRefusals(t *testing.T) {
	clearPiEnv(t)
	h := start(t, "pi")
	h.send(`{"jsonrpc":"2.0","id":0,"method":"tool.call"}`)
	h.expect("0", -32002)
	h.send(strings.Replace(initLine, `version":1`, `version":42`, 1))
	data := h.expect("1", -32001).Error.Data.(map[string]any)
	if data["received"] != 42.0 || data["supported"] != 1.0 {
		t.Fatal(data)
	}
	h.send(strings.Replace(initLine, "pi", "opencode", 1))
	h.expect("1", -32602)
	h.send(strings.Replace(initLine, `"default_dir"`, `"supervisor_socket"`, 1))
	h.expect("1", -32602)
	h.send(initLine)
	if got := h.expect("1", 0).Result.(map[string]any); got["host"] != "pi" || got["mode"] != "host" || got["protocol_version"] != 1.0 {
		t.Fatal(got)
	}
	h.send(initLine)
	h.expect("1", -32600)
	for _, name := range []string{"message", "peers", "group", "unknown"} {
		h.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"method":"tool.call","params":{"tool":%q}}`, name))
		h.expect("2", -32601)
	}
	if n := h.cl.calls.Load(); n != 0 {
		t.Fatalf("unexpected supervisor calls: %d", n)
	}
	h.send(shutdownLine)
	if h.expect("9", 0).Result.(map[string]any)["ok"] != true {
		t.Fatal("missing shutdown ack")
	}
	h.wait()
	if !h.cl.closed.Load() {
		t.Fatal("core not closed")
	}
}
func TestFrameRecovery(t *testing.T) {
	clearPiEnv(t)
	h := start(t, "")
	h.send("{")
	h.expect("null", -32700)
	h.send(strings.Repeat(" ", maxFrameBytes) + initLine)
	h.expect("null", -32700)
	h.send(initLine)
	h.expect("1", 0)
}
func TestSpawnRejectsParentRoute(t *testing.T) {
	var call mcpserver.CallContext
	if _, err := spawnArgs(json.RawMessage(`{"parent_run_id":"parent"}`), &call); err == nil || call.ParentRunID != "" {
		t.Fatal("accepted a request-supplied parent route")
	}
}

func TestConcurrentCallsAndCancelSpawnWait(t *testing.T) {
	clearPiEnv(t)
	h := start(t, "")
	h.send(initLine)
	h.expect("1", 0)
	h.send(`{"jsonrpc":"2.0","id":"2","method":"tool.call","params":{"tool":"spawn","args":{"prompt":"work","label":"mine","wait":true,"session_id":"s1","agent_profile":"profile"}}}`)
	select {
	case <-h.cl.waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("spawn did not enter wait")
	}
	p := <-h.cl.spawned
	if p["dir"] != "/work" || p["session_id"] != "s1" || p["agent_profile"] != "profile" {
		t.Fatal(p)
	}
	h.send(`{"jsonrpc":"2.0","id":"\u0032","method":"tool.call"}`)
	h.expect(`"\u0032"`, -32600)
	status := `{"jsonrpc":"2.0","id":2,"method":"tool.call","params":{"tool":"status","args":{"run_id":"mine"}}}`
	h.send(status)
	h.expect("2", 0)
	for _, id := range []string{`2`, `"2"`, `"2"`} {
		h.send(`{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":` + id + `}}`)
	}
	h.send(status)
	result := h.expect("2", 0).Result.(map[string]any)
	if result["is_error"] != false || result["structured"].(map[string]any)["label"] != "mine" {
		t.Fatal(result)
	}
	h.send(shutdownLine)
	h.expect("9", 0)
	var extra response
	if err := h.out.Decode(&extra); err != io.EOF {
		t.Fatalf("late response %+v: %v", extra, err)
	}
}
func TestBlockedStdoutStopsBridge(t *testing.T) {
	clearPiEnv(t)
	h := start(t, "")
	h.send(initLine)
	h.expect("1", 0)
	h.send(`{"jsonrpc":"2.0","id":"` + strings.Repeat("x", 2<<20) + `","method":"unknown"}`)
	h.wait()
	if !h.cl.closed.Load() {
		t.Fatal("writer failure did not release core")
	}
}
