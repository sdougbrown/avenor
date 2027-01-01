package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/appdir"
	"github.com/sdougbrown/avenor/internal/askclaim"
	"github.com/sdougbrown/avenor/internal/childmessaging"
	"github.com/sdougbrown/avenor/internal/feed"
	"github.com/sdougbrown/avenor/internal/mcpserver"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/router"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

type bindingClient struct {
	*control
	broker            *broker.Broker
	binds, preflights atomic.Int32
	replies           atomic.Int32
	before            func(context.Context, int32) error
	endpoint          atomic.Value
}

func (c *bindingClient) MessageBindContext(ctx context.Context, r messaging.MessageBindRequest) (messaging.MessageBindResult, error) {
	if r.Host != "dsh" && r.Host != "opencode" {
		return messaging.MessageBindResult{}, errors.New("wrong host")
	}
	n := c.binds.Add(1)
	if c.before != nil {
		if err := c.before(ctx, n); err != nil {
			return messaging.MessageBindResult{}, err
		}
	}
	token, _, err := c.broker.EnsureRun(r.SessionID, r.SessionID)
	return messaging.MessageBindResult{BrokerURL: c.endpoint.Load().(string), RunID: r.SessionID, RunToken: token}, err
}
func (c *bindingClient) MessagePreflightContext(context.Context) (messaging.PreflightResult, error) {
	return messaging.PreflightResult{Generation: fmt.Sprint(c.preflights.Add(1))}, nil
}
func (c *bindingClient) MessageReplyContext(context.Context, messaging.ReplyRequest) (messaging.SendResult, error) {
	c.replies.Add(1)
	return messaging.SendResult{Outcome: messaging.OutcomePossiblyPending}, messaging.ErrGenerationMismatch
}

func (c *bindingClient) MessagePeersContext(_ context.Context, r messaging.PeersRequest) (messaging.PeersResult, error) {
	if r.Generation == "1" {
		return messaging.PeersResult{}, messaging.ErrGenerationMismatch
	}
	return messaging.PeersResult{Generation: r.Generation}, nil
}
func startDSH(t *testing.T, before func(context.Context, int32) error) (*host, *bindingClient) {
	t.Helper()
	b := broker.New("")
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Stop() })
	cl := &bindingClient{control: &control{spawned: make(chan map[string]any, 1), waiting: make(chan struct{})}, broker: b, before: before}
	cl.endpoint.Store(b.URL())
	h := startWithClient(t, "", cl)
	h.send(strings.Replace(initLine, "pi", "dsh", 1))
	h.expect("1", 0)
	return h, cl
}
func (h *host) rpc(id int, method, params string) {
	h.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":%q,"params":%s}`, id, method, params))
}
func (h *host) call(method, params string) map[string]any {
	h.t.Helper()
	h.rpc(1, method, params)
	return h.expect("1", 0).Result.(map[string]any)
}

const bindA = `{"session_id":"alice"}`

func TestSessionBindRetryAndConcurrentSpawnParent(t *testing.T) {
	h, c := startDSH(t, func(_ context.Context, n int32) error {
		if n == 1 {
			return errors.New("offline")
		}
		return nil
	})
	h.rpc(2, "session.bind", bindA)
	h.expect("2", -32603)
	for i := range 12 {
		h.rpc(i, "session.bind", bindA)
	}
	for range 12 {
		var res response
		if err := h.out.Decode(&res); err != nil || res.Error != nil {
			t.Fatalf("bind: %v %+v", err, res.Error)
		}
		got := res.Result.(map[string]any)
		if len(got) != 3 || got["run_id"] != "alice" || got["supervisor_socket"] != "sock" {
			t.Fatal("unexpected binding shape")
		}
	}
	if c.binds.Load() != 2 {
		t.Fatal(c.binds.Load())
	}
	result := h.call("tool.call", `{"tool":"spawn","session_id":"alice","args":{"prompt":"work","backend":"pi","messaging":true}}`)
	if result["structured"].(map[string]any)["runtime_id"] != "rt1" {
		t.Fatal(result)
	}
	if p := <-c.spawned; p["parent_run_id"] != "alice" {
		t.Fatal(p)
	}
}
func TestSessionUnbindFencesPendingBind(t *testing.T) {
	started := make(chan struct{})
	h, c := startDSH(t, func(ctx context.Context, n int32) error {
		if n == 1 {
			close(started)
			<-ctx.Done()
		}
		return nil
	})
	h.rpc(2, "session.bind", `{"session_id":"alice","start_inbound":true}`)
	select {
	case <-started:
	case <-time.After(budget):
		t.Fatal("owner not reached")
	}
	h.rpc(3, "session.unbind", bindA)
	for range 2 {
		var res response
		if err := h.out.Decode(&res); err != nil {
			t.Fatal(err)
		}
		if (string(res.ID) == "2") != (res.Error != nil) {
			t.Fatalf("unexpected result %+v", res)
		}
	}
	h.call("session.bind", bindA)
	if c.binds.Load() != 2 {
		t.Fatal("reused stale binding")
	}
	checkLock(t, c, false)
}
func checkLock(t *testing.T, c *bindingClient, want bool) {
	t.Helper()
	unlock, held, err := feed.AcquireLock(feed.DefaultLockDir(appdir.StateHome()), c.broker.URL(), "alice")
	if unlock != nil {
		defer unlock()
	}
	if err != nil || held != want {
		t.Fatalf("held=%t, err=%v", held, err)
	}
}
func TestSessionConcurrentInboundToggle(t *testing.T) {
	h, cl := startDSH(t, nil)
	h.call("session.bind", bindA)
	unlock, held, err := feed.AcquireLock(feed.DefaultLockDir(appdir.StateHome()), cl.broker.URL(), "alice")
	if err != nil || held {
		t.Fatal(err)
	}
	for i := 2; i < 32; i++ {
		h.rpc(i, "session.inbound", fmt.Sprintf(`{"session_id":"alice","active":%t}`, i%3 != 0))
	}
	for range 30 {
		var r response
		if err := h.out.Decode(&r); err != nil {
			t.Fatal(err)
		}
		if string(r.ID) == "" || r.Error == nil {
			var id int
			json.Unmarshal(r.ID, &id)
			if id%3 != 0 {
				t.Error("start succeeded while locked", id)
			}
		}
	}
	unlock()
	h.call("session.inbound", `{"session_id":"alice","active":true}`)
	h.call("session.inbound", `{"session_id":"alice","active":false}`)
	checkLock(t, cl, false)
}
func TestSessionInboundToggleAndShutdown(t *testing.T) {
	h, c := startDSH(t, nil)
	h.call("session.bind", bindA)
	const active = `{"session_id":"alice","active":true}`
	unlock, _, err := feed.AcquireLock(feed.DefaultLockDir(appdir.StateHome()), c.broker.URL(), "alice")
	if err != nil {
		t.Fatal(err)
	}
	h.rpc(3, "session.bind", `{"session_id":"alice","start_inbound":true}`)
	h.expect("3", -32603)
	h.rpc(2, "session.inbound", active)
	h.expect("2", -32603)
	if err := unlock(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		h.call("session.inbound", active)
	}
	checkLock(t, c, true)
	for range 2 {
		h.call("session.inbound", `{"session_id":"alice","active":false}`)
	}
	checkLock(t, c, false)
	h.call("session.inbound", active)
	h.call("session.unbind", bindA)
	checkLock(t, c, false)
	h.call("session.bind", `{"session_id":"alice","start_inbound":true}`)
	checkLock(t, c, true)
	h.send(shutdownLine)
	h.expect("9", 0)
	h.wait()
	checkLock(t, c, false)
}
func TestShutdownDrainsPoll(t *testing.T) {
	h, c := startDSH(t, nil)
	target, err := url.Parse(c.broker.URL())
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	ready, release := make(chan struct{}), make(chan struct{})
	proxy.ModifyResponse = func(res *http.Response) error {
		if res.Request.URL.Path == "/poll-control" {
			close(ready)
			select {
			case <-release:
			case <-res.Request.Context().Done():
			}
		}
		return nil
	}
	srv := httptest.NewServer(proxy)
	t.Cleanup(srv.Close)
	defer closeIfNeeded(release)
	c.endpoint.Store(srv.URL)
	h.call("session.bind", bindA)
	h.call("session.bind", `{"session_id":"bob"}`)
	h.call("tool.call", `{"tool":"message","session_id":"alice","args":{"action":"tell","target":"bob","message":"last"}}`)
	h.call("session.inbound", `{"session_id":"bob","active":true}`)
	select {
	case <-ready:
	case <-time.After(budget):
		t.Fatal("no poll response")
	}
	h.send(shutdownLine)
	h.expect("9", 0)
	close(release)
	var n notification
	if err := h.out.Decode(&n); err != nil || n.Method != "inbound.ask" {
		t.Fatalf("final notification: %v %+v", err, n)
	}
	h.wait()
}
func closeIfNeeded(ch chan struct{}) {
	select {
	case <-ch:
	default:
		close(ch)
	}
}

func TestSessionBrokerAskReply(t *testing.T) {
	h, c := startDSH(t, nil)
	target, err := url.Parse(c.broker.URL())
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	var waited atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/wait_reply" {
			waited.Store(true)
			data, err := io.ReadAll(r.Body)
			if err != nil || strings.Contains(string(data), "return_if_busy") {
				t.Errorf("nonblocking ask: %s %v", data, err)
			}
			r.Body = io.NopCloser(bytes.NewReader(data))
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	c.endpoint.Store(srv.URL)
	h.call("session.bind", bindA)
	h.call("session.bind", `{"session_id":"bob","start_inbound":true}`)
	h.rpc(2, "tool.call", `{"tool":"message","session_id":"alice","args":{"action":"ask","target":"bob","message":"ready?","return_if_busy":true,"timeout_ms":10000}}`)
	var n notification
	if err := h.out.Decode(&n); err != nil || n.Method != "inbound.ask" {
		t.Fatalf("ask: %v %+v", err, n)
	}
	p := n.Params.(map[string]any)
	if p["session_id"] != "bob" || p["from_run_id"] != "alice" || p["message"] != "ready?" || p["expects_reply"] != true || p["answerable"] != true {
		t.Fatal(p)
	}
	reply := func(id string) string {
		return fmt.Sprintf(`{"tool":"message","session_id":%q,"args":{"action":"reply","reply_to":%q,"message":"yes"}}`, id, p["message_id"])
	}
	if got := h.call("tool.call", reply("alice")); got["structured"].(map[string]any)["outcome"] != "edge-absent" {
		t.Fatal(got)
	}
	h.rpc(3, "tool.call", reply("bob"))
	for range 2 {
		var res response
		if err := h.out.Decode(&res); err != nil || res.Error != nil {
			t.Fatalf("reply %v %+v", err, res.Error)
		}
		got := res.Result.(map[string]any)
		if got["is_error"] != false || string(res.ID) == "2" && !strings.Contains(got["text"].(string), "yes") {
			t.Fatal(got)
		}
	}
	if got := h.call("tool.call", reply("bob")); got["structured"].(map[string]any)["outcome"] != "edge-absent" {
		t.Fatal(got)
	}
	if !waited.Load() {
		t.Fatal("no blocking broker wait")
	}
}

func TestSessionLateDefaultLabelAndCollision(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a repo")
	if out, err := exec.Command("git", "init", "-q", dir).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, out)
	}
	h, c := startDSH(t, nil)
	h.call("session.bind", bindA)
	for _, id := range []string{"alice", "bob"} {
		params, _ := json.Marshal(map[string]string{"session_id": id, "dir": dir})
		got := h.call("session.bind", string(params))
		want := "dsh-a-repo"
		if id == "bob" {
			want += "-bob"
		}
		if got["label"] != want {
			t.Fatal(got)
		}
	}
	if got := h.call("session.bind", `{"session_id":"alice","dir":"/other"}`); got["label"] != "dsh-a-repo" || c.binds.Load() != 2 {
		t.Fatal(got)
	}
}
func TestSessionReplyRestoresOnlyNotSent(t *testing.T) {
	var sends atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/sessions" {
			fmt.Fprint(w, `{"sessions":[],"generation":"gen-1","messaging_protocol":1}`)
			return
		}
		if sends.Add(1) == 1 {
			fmt.Fprint(w, `{"outcome":"not-sent","messaging_protocol":1}`)
		} else {
			fmt.Fprint(w, `{"outcome":"possibly-pending","messaging_protocol":1}`)
		}
	}))
	defer srv.Close()
	p, err := childmessaging.NewMessageProvider(messaging.SurfaceDSHChild, childmessaging.Options{RunID: "bob", Token: "token", BrokerURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	b := bindingState{provider: &askclaim.Provider{MessageProvider: p, Dir: t.TempDir()}}
	if err := askclaim.Record(b.provider.Dir, "question", "alice"); err != nil {
		t.Fatal(err)
	}
	for _, want := range []messaging.Outcome{messaging.OutcomeNotSent, messaging.OutcomePossiblyPending, messaging.OutcomeEdgeAbsent} {
		provider, _, _, err := b.messageProvider(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		rt, err := router.NewRouter(provider)
		if err != nil {
			t.Fatal(err)
		}
		got, err := rt.Execute(t.Context(), []byte(`{"action":"reply","reply_to":"question","message":"yes"}`))
		if err != nil || got.Outcome != want {
			t.Fatalf("want %s, got %+v (%v)", want, got, err)
		}
	}
	if sends.Load() != 2 {
		t.Fatalf("sent %d replies", sends.Load())
	}
}

func TestUnboundHostDoesNotReplayUncertainReply(t *testing.T) {
	h, c := startDSH(t, nil)
	h.rpc(99, "tool.call", `{"session_id":"unbound","tool":"message","args":{"action":"reply","reply_to":"q","message":"yes"}}`)
	h.expect("99", -32602)
	got := h.call("tool.call", `{"tool":"message","args":{"action":"reply","reply_to":"q","message":"yes"}}`)
	if c.replies.Load() != 1 || got["structured"].(map[string]any)["outcome"] != "possibly-pending" {
		t.Fatal(c.replies.Load(), got)
	}
}

func TestHostFallbackRetriesStalePeers(t *testing.T) {
	h, c := startDSH(t, nil)
	got := h.call("tool.call", `{"tool":"peers","args":{"action":"list"}}`)
	if got["is_error"] != false || c.preflights.Load() != 2 || c.binds.Load() != 0 {
		t.Fatal(got, c.preflights.Load())
	}
}

func TestShutdownToolUnbindsInFlightBind(t *testing.T) {
	t.Setenv("AVENOR_HOME", t.TempDir())
	b := broker.New("")
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Stop() })

	started := make(chan struct{})
	release := make(chan struct{})
	cl := &bindingClient{
		control: &control{spawned: make(chan map[string]any, 1), waiting: make(chan struct{})},
		broker:  b,
		before: func(_ context.Context, n int32) error {
			if n == 1 {
				close(started)
				<-release
			}
			return nil
		},
	}
	cl.endpoint.Store(b.URL())
	defer closeIfNeeded(release)

	s := &session{
		host:          "dsh",
		opts:          mcpserver.CoreOptions{ControlClient: cl, SupervisorSocket: "sock"},
		ctx:           t.Context(),
		output:        t.Context(),
		notifications: make(chan notification, 8),
	}
	if res := s.init(request{JSONRPC: "2.0", ID: json.RawMessage("1"), Method: "bridge.init", Params: json.RawMessage(`{"protocol_version":1,"host":"dsh"}`)}); res.Error != nil {
		t.Fatalf("init: %+v", res.Error)
	}

	bindRes := make(chan response, 1)
	go func() {
		bindRes <- s.handle(t.Context(), request{
			JSONRPC: "2.0", ID: json.RawMessage("2"), Method: "session.bind",
			Params: json.RawMessage(`{"session_id":"alice","start_inbound":true}`),
		})
	}()
	select {
	case <-started:
	case <-time.After(budget):
		t.Fatal("bind did not reach owner")
	}
	rawConv, ok := s.conversations.Load("alice")
	if !ok {
		t.Fatal("missing conversation")
	}
	conv := rawConv.(*conversation)

	shutdownRes := make(chan response, 1)
	go func() {
		shutdownRes <- s.handle(t.Context(), request{
			JSONRPC: "2.0", ID: json.RawMessage("3"), Method: "tool.call",
			Params: json.RawMessage(`{"tool":"shutdown","args":{}}`),
		})
	}()

	// Wait until shutdown's unbindMatching holds conv.cleanup (blocking on the
	// in-flight bind) or returns prematurely (which fails the test).
	deadline := time.Now().Add(budget)
	for {
		select {
		case res := <-shutdownRes:
			closeIfNeeded(release)
			t.Fatalf("shutdown returned before in-flight bind finished: %+v", res)
		default:
		}
		if !conv.cleanup.TryLock() {
			break
		}
		conv.cleanup.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for shutdown to enter unbindMatching")
		}
		time.Sleep(time.Millisecond)
	}
	close(release)

	var bRes, sRes response
	select {
	case bRes = <-bindRes:
	case <-time.After(budget):
		t.Fatal("timed out waiting for bind response")
	}
	select {
	case sRes = <-shutdownRes:
	case <-time.After(budget):
		t.Fatal("timed out waiting for shutdown response")
	}
	if sRes.Error != nil {
		t.Fatalf("shutdown error: %+v", sRes.Error)
	}
	if bRes.Error == nil {
		t.Fatalf("in-flight bind succeeded across supervisor shutdown: %+v", bRes.Result)
	}
	if s.bound("alice") != nil {
		t.Fatal("conversation remained bound after supervisor shutdown")
	}
	checkLock(t, cl, false)

	// Rebinding now creates a fresh generation; an unrelated supervisor unbind
	// must leave it intact.
	started2, release2 := make(chan struct{}), make(chan struct{})
	cl.before = func(_ context.Context, n int32) error {
		if n == 2 {
			close(started2)
			<-release2
		}
		return nil
	}
	defer closeIfNeeded(release2)
	bind2 := make(chan response, 1)
	go func() {
		bind2 <- s.handle(t.Context(), request{
			JSONRPC: "2.0", ID: json.RawMessage("4"), Method: "session.bind",
			Params: json.RawMessage(bindA),
		})
	}()
	select {
	case <-started2:
	case <-time.After(budget):
		t.Fatal("second bind did not reach owner")
	}
	otherDone := make(chan struct{})
	go func() {
		s.unbindSupervisor("other-sock")
		close(otherDone)
	}()
	deadline = time.Now().Add(budget)
	for {
		if !conv.cleanup.TryLock() {
			break
		}
		conv.cleanup.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for unrelated unbindSupervisor")
		}
		time.Sleep(time.Millisecond)
	}
	close(release2)
	select {
	case <-otherDone:
	case <-time.After(budget):
		t.Fatal("unrelated unbindSupervisor did not finish")
	}
	select {
	case res := <-bind2:
		if res.Error != nil {
			t.Fatalf("bind2 failed after unrelated supervisor unbind: %+v", res.Error)
		}
	case <-time.After(budget):
		t.Fatal("bind2 did not finish")
	}
	if s.bound("alice") == nil || cl.binds.Load() != 2 {
		t.Fatalf("bound=%v binds=%d, want bound with 2 binds", s.bound("alice") != nil, cl.binds.Load())
	}
}
