package bridge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/appdir"
	"github.com/sdougbrown/avenor/internal/feed"
	"github.com/sdougbrown/avenor/internal/mcpserver"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/peeridentity"
)

func clearPiEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{"AVENOR_BROKER_URL", "AVENOR_RUN_ID", "AVENOR_BROKER_TOKEN", "AVENOR_NODE_TOKEN", "AVENOR_RUNTIME_ID"} {
		t.Setenv(key, "")
	}
	t.Setenv("AVENOR_CLIENT_CONFIG", filepath.Join(t.TempDir(), "client.json"))
}

func TestPiInitPrecedence(t *testing.T) {
	clearPiEnv(t)
	if err := os.WriteFile(os.Getenv("AVENOR_CLIENT_CONFIG"), []byte(`{"schema":"avenor.client.v1","broker_url":"http://localhost:8800","node_token":"secret"}`), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, url, id, token, runtime, extra, want string }{
		{"discover", "", "", "", "", "", "secret"},
		{"host full", "http://localhost:8801", "id", "token", "", `,"mode":"host"`, "secret"},
		{"host partial", "", "id", "", "", `,"mode":"host"`, "secret"},
		{"host subagent", "", "", "", "", `,"mode":"host","subagent_env":{}`, "error"},
		{"central beats env", "http://localhost:8801", "", "", "", `,"central":{"broker_url":"http://localhost:8802","node_token":"paired"}`, "paired"},
		{"loopback", "http://127.0.0.1:8800", "", "", "", "", "secret"},
		{"other origin", "http://localhost:8801", "", "", "", "", ""},
		{"runtime", "", "", "", "rt", "", "none"},
		{"disabled", "", "", "", "", `,"disable_top_level":true`, "none"},
		{"explicit", "", "", "", "rt", `,"top_level_broker_url":"http://localhost:9999","top_level_node_token":"explicit"`, "explicit"},
		{"partial id", "", "id", "", "", "", "error"},
		{"partial token", "http://localhost:8800", "", "token", "", "", "error"},
		{"missing url", "", "id", "token", "", "", "error"},
		{"missing trio", "", "", "", "", `,"mode":"child"`, "error"},
		{"invalid mode", "", "", "", "", `,"mode":"unknown"`, "error"},
		{"invalid endpoint", "", "", "", "", `,"top_level_broker_url":"bad"`, "error"},
		{"child", "http://localhost:8800", "id", "token", "rt", `,"mode":"auto"`, "child"},
		{"explicit child", "", "", "", "", `,"subagent_env":{"broker_url":"http://localhost:8800","run_id":"id","broker_token":"token"}`, "child"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("AVENOR_BROKER_URL", tc.url)
			t.Setenv("AVENOR_RUN_ID", tc.id)
			t.Setenv("AVENOR_BROKER_TOKEN", tc.token)
			t.Setenv("AVENOR_RUNTIME_ID", tc.runtime)
			s := &session{}
			res := s.init(request{Params: json.RawMessage(`{"protocol_version":1,"host":"pi"` + tc.extra + `}`)})
			if res.Error != nil {
				if tc.want != "error" || s.host != "" || s.mode != "" || s.core != nil || s.central != nil {
					t.Fatalf("init: %+v", res.Error)
				}
				return
			}
			defer s.core.Close()
			got := "none"
			if s.central != nil {
				got = s.central.NodeToken
				if tc.want == "paired" && s.central.BrokerURL != "http://localhost:8802" {
					t.Error(s.central.BrokerURL)
				}
			}
			if s.mode == "child" && s.central == nil && s.child.RunID == "id" {
				got = "child"
			}
			if got != tc.want {
				t.Fatalf("got %q want %q", got, tc.want)
			}
		})
	}
}

func TestPiNativeSwitchRetiresCentralWithoutSupervisor(t *testing.T) {
	clearPiEnv(t)
	retired := make(chan string, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		switch r.URL.Path {
		case "/register":
			json.NewEncoder(w).Encode(body)
		case "/retire":
			retired <- body["run_id"].(string)
		}
	}))
	t.Cleanup(srv.Close)
	h := start(t, "pi")
	h.call("bridge.init", fmt.Sprintf(`{"host":"pi","protocol_version":1,"top_level_broker_url":%q}`, srv.URL))
	bind := func(native string) any {
		return h.call("session.bind", fmt.Sprintf(`{"session_id":"pi","native_session_id":%q}`, native))["run_id"]
	}
	first := bind("a")
	if bind("a") != first || bind("b") == first || len(retired) != 1 || <-retired != first {
		t.Fatal("wrong identity lifetime")
	}
	if _, ok := peeridentity.Read("pi", "a"); ok {
		t.Fatal("old identity persisted")
	}
	if h.cl.calls.Load() != 0 {
		t.Fatal("central binding touched supervisor")
	}
}

type piControl struct {
	*control
	url  string
	rows chan []messaging.InboundMessage
}

func (c *piControl) MessageBindContext(context.Context, messaging.MessageBindRequest) (messaging.MessageBindResult, error) {
	return messaging.MessageBindResult{BrokerURL: c.url, RunID: "owner", RunToken: "token", Generation: "gen"}, nil
}
func (c *piControl) MessageReceiveContext(ctx context.Context, req messaging.ReceiveRequest) (messaging.ReceiveResult, error) {
	if req.Generation != "gen" {
		return messaging.ReceiveResult{}, fmt.Errorf("wrong generation")
	}
	select {
	case <-ctx.Done():
		return messaging.ReceiveResult{}, ctx.Err()
	case rows, ok := <-c.rows:
		if !ok {
			return messaging.ReceiveResult{}, fmt.Errorf("disconnected")
		}
		return messaging.ReceiveResult{Messages: rows}, nil
	}
}
func (c *piControl) List() ([]map[string]any, error) {
	return []map[string]any{{"run_id": "active"}, {"runtime_id": "idle", "status": "idle"}, {"run_id": "finished", "status": "done"}}, nil
}

func TestPiSupervisorInboxClaimsAndLifecycle(t *testing.T) {
	clearPiEnv(t)
	var replies atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/sessions" {
			fmt.Fprint(w, `{"sessions":[],"generation":"gen","messaging_protocol":1}`)
			return
		}
		if r.URL.Path == "/poll" {
			t.Error("owner polled over HTTP")
		}
		replies.Add(1)
		fmt.Fprint(w, `{"outcome":"delivered","messaging_protocol":1}`)
	}))
	t.Cleanup(srv.Close)
	c := &piControl{control: &control{}, url: srv.URL, rows: make(chan []messaging.InboundMessage, 1)}
	h := startWithClient(t, "pi", c)
	h.call("bridge.init", `{"protocol_version":1,"host":"pi"}`)
	h.call("session.bind", `{"session_id":"pi","start_inbound":true}`)
	c.rows <- []messaging.InboundMessage{{FromRunID: "other", Payload: json.RawMessage(`{"id":"question","message":"ready?","expects_reply":true}`)}, {FromRunID: "other", Payload: json.RawMessage(`{"id":"done","message":"[avenor lifecycle: done] run \"a\" (rt_1)\nanswer"}`)}}
	if n := h.notification("inbound.ask"); n["answerable"] != true || n["expects_reply"] != true {
		t.Fatal(n)
	}
	if n := h.notification("lifecycle.notice"); n["message_id"] != "done" {
		t.Fatal(n)
	}
	for _, id := range []string{"missing", "question", "question"} {
		h.call("tool.call", fmt.Sprintf(`{"session_id":"pi","tool":"message","args":{"action":"reply","reply_to":%q,"message":"yes"}}`, id))
	}
	if replies.Load() != 1 {
		t.Fatalf("sent %d replies", replies.Load())
	}
}

func TestPiChildRefusalNotice(t *testing.T) {
	clearPiEnv(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(403) }))
	t.Cleanup(srv.Close)
	h := start(t, "pi")
	h.call("bridge.init", fmt.Sprintf(`{"host":"pi","protocol_version":1,"subagent_env":{"broker_url":%q,"run_id":"kid","broker_token":"token"}}`, srv.URL))
	h.call("session.bind", `{"session_id":"pi","start_inbound":true}`)
	n := h.notification("bridge.notice")
	if n["scope"] != "child" || n["terminal"] != true || strings.Contains(n["message"].(string), "supervisor") {
		t.Fatal(n)
	}
}

func piOwner(t *testing.T, url string) (*generation, *conversation, *piControl) {
	t.Helper()
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	cl := &piControl{control: &control{}, url: url, rows: make(chan []messaging.InboundMessage, 1)}
	core, err := mcpserver.NewCore(mcpserver.CoreOptions{ControlClient: cl})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { core.Close() })
	s := &session{ctx: t.Context(), host: "pi", core: core}
	s.call.Surface = messaging.SurfacePiHost
	g := &generation{s: s, id: "pi", native: "a", ctx: t.Context()}
	c := &conversation{state: bound, current: g}
	s.conversations.Store(g.id, c)
	return g, c, cl
}

func TestPiOwnerReconnect(t *testing.T) {
	g, _, first := piOwner(t, "http://localhost:8801")
	if err := g.attachOwner(t.Context()); err != nil {
		t.Fatal(err)
	}
	b := g.owner.Load()
	defer b.provider.Close()
	close(first.rows)
	if _, err := b.receive(t.Context(), messaging.ReceiveRequest{}); err == nil {
		t.Fatal("expected disconnect")
	}
	next, _, cl := piOwner(t, first.url)
	g.s.core = next.s.core
	cl.rows <- []messaging.InboundMessage{{Payload: json.RawMessage(`{"id":"ask","expects_reply":true}`)}}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	res, err := b.receive(ctx, messaging.ReceiveRequest{})
	if err != nil || len(res.Messages) != 1 {
		t.Fatal(res, err)
	}
}

func TestPiDetachedOwner(t *testing.T) {
	g, c, _ := piOwner(t, "http://localhost:8801")
	c.current = nil
	if g.attachOwner(t.Context()) == nil {
		t.Fatal("attached detached session")
	}
}

func TestPiInactiveTurnRetry(t *testing.T) {
	g, _, _ := piOwner(t, "http://localhost:8801")
	r := request{Method: "session.last_turn", Params: []byte(`{"session_id":"pi","sequence":1}`)}
	for range 2 {
		if result := g.s.publish(t.Context(), r).Result.(map[string]any); result["ok"] != false {
			t.Fatal(result)
		}
	}
}

func TestPiInboundDrain(t *testing.T) {
	c := &conversation{}
	c.stopInbound = func() {
		if !c.mu.TryLock() {
			t.Fatal("conversation locked during drain")
		}
		c.mu.Unlock()
	}
	c.stopInboundWorker()
}

func TestPiOwnerAfterRefusal(t *testing.T) {
	g, c, _ := piOwner(t, "http://localhost:8801")
	done := make(chan struct{})
	close(done)
	c.inboundDone = done
	c.stopInbound = func() {}
	if err := g.attachOwner(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer g.owner.Load().provider.Close()
	defer c.stopInboundWorker()
	c.mu.Lock()
	err := c.startInbound(g.s, g.id)
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
}

func TestPiOwnerListenRetry(t *testing.T) {
	g, c, cl := piOwner(t, "http://localhost:8801")
	c.stopInbound = func() {}
	defer c.stopInboundWorker()
	unlock, held, err := feed.AcquireLock(feed.DefaultLockDir(appdir.StateHome()), cl.url, "owner")
	if err != nil || held {
		t.Fatal(err, held)
	}
	if g.attachOwner(t.Context()) == nil || g.owner.Load() != nil {
		t.Error("failed attach retained owner")
	}
	unlock()
	if err := g.attachOwner(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer g.owner.Load().provider.Close()
	release, held, err := feed.AcquireLock(feed.DefaultLockDir(appdir.StateHome()), cl.url, "owner")
	if release != nil {
		release()
	}
	if !held || err != nil {
		t.Fatal("retry not listening", err)
	}
}

func TestPiHeartbeatSessionIDs(t *testing.T) {
	ids := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		ids <- body["session_id"].(string)
		fmt.Fprint(w, `{}`)
	}))
	defer srv.Close()
	g, _, _ := piOwner(t, srv.URL)
	if err := g.attachOwner(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer g.owner.Load().provider.Close()
	central, err := g.s.newBinding(messaging.MessageBindResult{RunID: "remote", RunToken: "token", BrokerURL: srv.URL}, "")
	if err != nil {
		t.Fatal(err)
	}
	defer central.provider.Close()
	g.central = central
	for _, native := range []string{"a", "b"} {
		g.native = native
		for b, want := range map[*bindingState]string{central: native, g.owner.Load(): "pi"} {
			if err := g.write(t.Context(), b, "session.activity", publication{Status: "idle"}); err != nil {
				t.Fatal(err)
			}
			if got := <-ids; got != want {
				t.Errorf("got %s want %s", got, want)
			}
		}
	}
}

func TestPiChildUsesBrokerWithoutSupervisor(t *testing.T) {
	clearPiEnv(t)
	ready := make(chan struct{})
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/sessions":
			fmt.Fprint(w, `{"sessions":[],"generation":"gen","messaging_protocol":1}`)
		case "/poll-control":
			if polls.Add(1) == 1 {
				<-ready
				fmt.Fprint(w, `[{"from_run_id":"other","payload":{"id":"tell","message":"hello"}}]`)
				return
			}
			<-t.Context().Done()
		default:
			t.Errorf("unexpected %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(srv.Close)
	t.Setenv("AVENOR_BROKER_URL", srv.URL)
	t.Setenv("AVENOR_RUN_ID", "child")
	t.Setenv("AVENOR_BROKER_TOKEN", "token")
	h := start(t, "pi")
	if got := h.call("bridge.init", `{"host":"pi","protocol_version":1}`); got["mode"] != "child" {
		t.Fatal(got)
	}
	h.call("session.bind", `{"session_id":"pi","start_inbound":true}`)
	close(ready)
	if got := h.notification("inbound.ask"); got["message"] != "hello" {
		t.Fatal(got)
	}
	h.call("session.last_turn", `{"session_id":"pi","sequence":1,"final_output":"ignored"}`)
	h.rpc(2, "tool.call", `{"tool":"spawn","session_id":"pi"}`)
	h.expect("2", -32602)
	if h.cl.calls.Load() != 0 {
		t.Fatal("used supervisor")
	}
}

func TestPiLastTurnRetriesAndFencesOldSequence(t *testing.T) {
	clearPiEnv(t)
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		switch r.URL.Path {
		case "/register":
			json.NewEncoder(w).Encode(body)
		case "/retire":
			return
		default:
			n := attempts.Add(1)
			if body["sequence"] != float64(2) {
				t.Error(body)
			}
			if n <= 2 {
				w.WriteHeader(503)
			}
		}
	}))
	t.Cleanup(srv.Close)
	h := start(t, "pi")
	h.call("bridge.init", fmt.Sprintf(`{"host":"pi","protocol_version":1,"top_level_broker_url":%q}`, srv.URL))
	h.call("session.bind", bindA)
	for i := 1; i <= 3; i++ {
		h.rpc(i, "session.last_turn", `{"session_id":"alice","sequence":2,"stop_reason":"stop","final_output":"new"}`)
		if i == 1 {
			h.notification("bridge.notice")
		}
		if got := h.expect(fmt.Sprint(i), 0).Result.(map[string]any); got["ok"] != (i == 3) {
			t.Fatal(got)
		}
	}
	h.call("session.last_turn", `{"session_id":"alice","sequence":1,"stop_reason":"stop","final_output":"old"}`)
	if attempts.Load() != 3 {
		t.Fatal(attempts.Load())
	}
}

func TestPiNestedCounts(t *testing.T) {
	clearPiEnv(t)
	h := startWithClient(t, "pi", &piControl{control: &control{}})
	h.call("bridge.init", `{"protocol_version":1,"host":"pi"}`)
	counts := h.call("supervisor.nested_counts", `{}`)["counts"].(map[string]any)
	if len(counts) != 2 || counts["active"] != float64(0) || counts["idle"] != float64(0) {
		t.Fatal(counts)
	}
}
