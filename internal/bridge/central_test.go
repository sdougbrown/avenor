package bridge

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/sdougbrown/avenor/internal/appdir"
	"github.com/sdougbrown/avenor/internal/feed"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/peeridentity"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

func topLevel(t *testing.T, url string) *host {
	t.Helper()
	for _, name := range []string{"AVENOR_RUN_ID", "AVENOR_RUNTIME_ID", "AVENOR_BROKER_TOKEN"} {
		t.Setenv(name, "")
	}
	h := start(t, "opencode")
	h.call("bridge.init", fmt.Sprintf(`{"host":"opencode","protocol_version":1,"central":{"broker_url":%q}}`, url))
	return h
}

func bindCentralOnly(h *host, params string) map[string]any {
	h.t.Helper()
	h.rpc(1, "session.bind", params)
	if n := h.notification("bridge.notice"); n["scope"] != "local" || n["terminal"] != false || n["code"] != "bind_failed" {
		h.t.Fatal(n)
	}
	return h.expect("1", 0).Result.(map[string]any)
}

func TestCentralRetryPublishRetire(t *testing.T) {
	data, err := os.ReadFile("testdata/publication.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract map[string]map[string]any
	if err := json.Unmarshal(data, &contract); err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	requests := make(chan map[string]any, 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		if r.URL.Path != "/register" && r.URL.Path != "/retire" {
			delete(body, "run_id")
			delete(body, "token")
		}
		requests <- body
		switch r.URL.Path {
		case "/register":
			if attempts.Add(1) == 1 {
				w.WriteHeader(503)
				return
			}
			json.NewEncoder(w).Encode(body)
		case "/session_name":
			w.WriteHeader(400)
			json.NewEncoder(w).Encode(contract["refusal"])
		case "/retire":
			w.WriteHeader(503)
		}
	}))
	t.Cleanup(srv.Close)
	h := topLevel(t, srv.URL)
	h.call("session.harness_name", `{"session_id":"alice","title":"unbound"}`)
	if attempts.Load() != 0 {
		t.Fatal("title triggered binding")
	}
	b := bindCentralOnly(h, bindA)
	first, second := <-requests, <-requests
	if first["token"] == nil || first["token"] != second["token"] || first["run_id"] != second["run_id"] || first["node_token"] != nil || first["run_id"] != b["run_id"] {
		t.Fatal("registration did not reuse peer identity")
	}
	if _, ok := peeridentity.Read("opencode", "alice"); !ok {
		t.Fatal("no record")
	}
	h.call("session.activity", `{"session_id":"alice","status":"running","pending_permission":true}`)
	if body := <-requests; !reflect.DeepEqual(body, contract["heartbeat"]) {
		t.Fatal(body)
	}
	for _, dir := range []string{"bad\npath", strings.Repeat("é", 2049)} {
		params, _ := json.Marshal(map[string]string{"session_id": "alice", "status": "running", "dir": dir})
		h.call("session.activity", string(params))
		if body := <-requests; body["dir"] != nil || body["repo"] != nil || body["status"] != "running" {
			t.Fatal("invalid metadata sent with heartbeat")
		}
	}
	h.call("session.last_turn", fmt.Sprintf(`{"sequence":1,"stop_reason":"length","final_output":%q}`, strings.Repeat("🎲", 5000)))
	if body := <-requests; body["stop_reason"] != "max_tokens" || body["truncated"] != true || utf8.RuneCountInString(body["final_output"].(string)) != 4096 {
		t.Fatal("turn not bounded/normalized")
	}
	h.call("session.last_turn", `{"sequence":2,"final_output":"done","stop_reason":"stop"}`)
	if body := <-requests; !reflect.DeepEqual(body, contract["turn"]) {
		t.Fatal(body)
	}
	h.rpc(2, "session.harness_name", `{"title":"bad"}`)
	if notice := h.notification("bridge.notice"); notice["code"] != "invalid-name" {
		t.Fatal(notice)
	}
	if h.expect("2", 0).Result.(map[string]any)["refused"] != true {
		t.Fatal("missing refusal")
	}
	if body := <-requests; !reflect.DeepEqual(body, contract["title"]) {
		t.Fatal(body)
	}
	h.send(shutdownLine)
	h.expect("9", 0)
	if n := h.notification("bridge.notice"); n["scope"] != "central" || n["code"] != "http_503" {
		t.Fatal(n)
	}
	h.wait()
	if body := <-requests; body["run_id"] != first["run_id"] {
		t.Fatal("retired wrong identity")
	}
	if _, ok := peeridentity.Read("opencode", "alice"); ok {
		t.Fatal("record left behind")
	}
}
func TestCentralTerminalReleasesLockAndRefusesSenderSwitch(t *testing.T) {
	for _, status := range []int{401, 403, 410, 409} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			allow := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/register":
					var body map[string]any
					json.NewDecoder(r.Body).Decode(&body)
					json.NewEncoder(w).Encode(body)
				case "/sessions":
					fmt.Fprintf(w, `{"messaging_protocol":%d,"generation":"central"}`, messaging.ProtocolVersion)
				case "/poll-control":
					select {
					case <-allow:
					case <-r.Context().Done():
						return
					}
					w.WriteHeader(status)
					fmt.Fprint(w, `{"code":"peer_retired"}`)
				}
			}))
			t.Cleanup(srv.Close)
			h := topLevel(t, srv.URL)
			b := bindCentralOnly(h, `{"session_id":"alice","start_inbound":true}`)
			close(allow)
			if n := h.notification("bridge.notice"); n["terminal"] != true || n["scope"] != "central" || n["code"] != "peer_retired" {
				t.Fatal(n)
			}
			unlock, held, err := feed.AcquireLock(feed.DefaultLockDir(appdir.StateHome()), srv.URL, b["run_id"].(string))
			if held || err != nil {
				t.Fatal(held, err)
			}
			unlock()
			if got := h.call("tool.call", `{"session_id":"alice","tool":"peers","args":{"action":"list"}}`); got["is_error"] != true {
				t.Fatal(got)
			}
			if got := h.call("tool.call", `{"session_id":"alice","tool":"status","args":{}}`); got["is_error"] != false {
				t.Fatal(got)
			}
		})
	}
}
func TestLifecycleAndOrdinaryTellDeliveryFailure(t *testing.T) {
	allow := make(chan struct{})
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/register":
			var body map[string]any
			json.NewDecoder(r.Body).Decode(&body)
			json.NewEncoder(w).Encode(body)
		case "/sessions":
			fmt.Fprintf(w, `{"messaging_protocol":%d,"generation":"central"}`, messaging.ProtocolVersion)
		case "/poll-control":
			var body map[string]any
			json.NewDecoder(r.Body).Decode(&body)
			if polls.Add(1) > 1 {
				<-r.Context().Done()
				return
			}
			select {
			case <-allow:
			case <-r.Context().Done():
				return
			}
			fmt.Fprint(w, `[{"from_run_id":"other","payload":{"id":"tell","message":"hello"}},{"from_run_id":"other","payload":{"id":"done","message":"[avenor lifecycle: done] run \"a\" (rt_1)\nanswer"}}]`)
		}
	}))
	t.Cleanup(srv.Close)
	h := topLevel(t, srv.URL)
	b := bindCentralOnly(h, `{"session_id":"alice","start_inbound":true}`)
	close(allow)
	if n := h.notification("inbound.ask"); n["message"] != "hello" || n["expects_reply"] != false {
		t.Fatal(n)
	}
	n := h.notification("lifecycle.notice")
	notice := n["notice"].(map[string]any)
	if notice["child_id"] != "rt_1" || notice["body"] != "answer" || notice["status"] != "done" || n["message_id"] != "done" {
		t.Fatal(n)
	}
	h.call("inbound.delivery_failed", `{"session_id":"alice","message_id":"done","reason":"prompt rejected"}`)
	unlock, held, err := feed.AcquireLock(feed.DefaultLockDir(appdir.StateHome()), srv.URL, b["run_id"].(string))
	if held || err != nil {
		t.Fatal(held, err)
	}
	unlock()
}

func TestCentralPersistenceRollback(t *testing.T) {
	var retired atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/retire" {
			retired.Store(true)
			return
		}
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)
	h := topLevel(t, srv.URL)
	if err := os.WriteFile(os.Getenv("AVENOR_HOME")+"/peers", []byte("blocked"), 0600); err != nil {
		t.Fatal(err)
	}
	h.rpc(2, "session.bind", bindA)
	h.notification("bridge.notice")
	h.expect("2", -32603)
	if !retired.Load() {
		t.Fatal("peer left registered after persistence failure")
	}
}

func TestDualBindingUsesSingleLabelForLocalAndCentral(t *testing.T) {
	for _, name := range []string{"AVENOR_RUN_ID", "AVENOR_RUNTIME_ID", "AVENOR_BROKER_TOKEN"} {
		t.Setenv(name, "")
	}
	dir := filepath.Join(t.TempDir(), "acme")
	if out, err := exec.Command("git", "init", "-q", dir).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, out)
	}
	var sessionLists atomic.Int32
	renames := make(chan map[string]any, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/register":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			_ = json.NewEncoder(w).Encode(body)
		case "/sessions":
			sessionLists.Add(1)
			fmt.Fprintf(w, `{"messaging_protocol":%d,"generation":"central","sessions":[{"run_id":"other","label":"opencode-acme"}]}`, messaging.ProtocolVersion)
		case "/rename":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			renames <- body
			_ = json.NewEncoder(w).Encode(map[string]any{"run_id": body["run_id"], "label": body["name"]})
		}
	}))
	t.Cleanup(srv.Close)

	b := broker.New("")
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Stop() })
	cl := &bindingClient{control: &control{spawned: make(chan map[string]any, 1), waiting: make(chan struct{})}, broker: b}
	cl.endpoint.Store(b.URL())
	h := startWithClient(t, "opencode", cl)
	h.call("bridge.init", fmt.Sprintf(`{"host":"opencode","protocol_version":1,"central":{"broker_url":%q}}`, srv.URL))

	params, _ := json.Marshal(map[string]string{"session_id": "alice", "dir": dir})
	got := h.call("session.bind", string(params))
	if got["label"] != "opencode-acme" {
		t.Fatalf("local label = %#v, want opencode-acme", got["label"])
	}
	rename := <-renames
	if rename["name"] != "opencode-acme" || rename["default"] != true {
		t.Fatalf("central rename = %#v, want opencode-acme default rename", rename)
	}
	if n := sessionLists.Load(); n != 1 {
		t.Fatalf("central /sessions calls = %d, want 1 (protocol preflight only, no extra listing)", n)
	}
}

func TestStartGenerationJoinsLocalAndCentralErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprint(w, `{"code":"auth_rejected","message":"bad token"}`)
	}))
	t.Cleanup(srv.Close)
	h := topLevel(t, srv.URL)
	h.rpc(2, "session.bind", bindA)
	h.notification("bridge.notice")
	res := h.expect("2", -32603)
	msg := res.Error.Message
	if !strings.Contains(msg, "supervisor does not support conversation binding") || !strings.Contains(msg, "401") {
		t.Fatalf("joined bind error = %q, want both local and central causes", msg)
	}
}
