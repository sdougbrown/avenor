package mcpserver

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/localhttp"
	"github.com/sdougbrown/avenor/internal/messaging/router"
	"github.com/sdougbrown/avenor/internal/peeridentity"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

const testCodexSession = "01a1-test-session"

func writeCodexPeerRecord(t *testing.T, brokerURL, runID, token string) string {
	t.Helper()
	return writeHostPeerRecord(t, "codex", brokerURL, runID, token)
}

func writeHostPeerRecord(t *testing.T, host, brokerURL, runID, token string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "peers", host, testCodexSession)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	raw, err := json.Marshal(peeridentity.Record{
		Version:   1,
		SessionID: testCodexSession,
		BrokerURL: brokerURL,
		RunID:     runID,
		RunToken:  token,
		Label:     "codex-a",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	file := filepath.Join(dir, "identity.json")
	if err := os.WriteFile(file, raw, 0o600); err != nil {
		t.Fatalf("write record: %v", err)
	}
	return file
}

func TestReadCodexPeerRecordRejectsUnsafeShapes(t *testing.T) {
	good := writeCodexPeerRecord(t, "http://127.0.0.1:9", "rt_codex", "tok")
	if peer, err := readCodexPeerRecord(good); err != nil || peer.record.RunID != "rt_codex" {
		t.Fatalf("valid record: peer=%+v err=%v", peer, err)
	}

	if goruntime.GOOS != "windows" {
		if err := os.Chmod(good, 0o644); err != nil {
			t.Fatalf("chmod: %v", err)
		}
		if _, err := readCodexPeerRecord(good); err == nil {
			t.Fatal("a world-readable record was accepted")
		}
	}

	sessionMismatch := filepath.Join(t.TempDir(), "peers", "codex", "other-session")
	if err := os.MkdirAll(sessionMismatch, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	raw, _ := json.Marshal(peeridentity.Record{
		Version: 1, SessionID: testCodexSession, BrokerURL: "http://127.0.0.1:9",
		RunID: "rt", RunToken: "tok",
	})
	file := filepath.Join(sessionMismatch, "identity.json")
	if err := os.WriteFile(file, raw, 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := readCodexPeerRecord(file); err == nil {
		t.Fatal("a record naming another session was accepted")
	}
}

func TestSplitCodexPeerFile(t *testing.T) {
	raw := json.RawMessage(`{"action":"tell","target":"claude-a","message":"hi","codex_peer_file":"/tmp/x"}`)
	cleaned, binding, err := splitPeerFile(raw)
	file := binding.file
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	if file != "/tmp/x" {
		t.Fatalf("file = %q", file)
	}
	var fields map[string]any
	if err := json.Unmarshal(cleaned, &fields); err != nil {
		t.Fatalf("decode cleaned: %v", err)
	}
	if _, ok := fields["codex_peer_file"]; ok {
		t.Fatal("binding survived into the router input")
	}
	if fields["target"] != "claude-a" {
		t.Fatalf("other arguments changed: %v", fields)
	}

	if _, binding, err := splitPeerFile(json.RawMessage(`{"action":"list"}`)); err != nil || binding != (peerBinding{}) {
		t.Fatalf("absent binding: binding=%+v err=%v", binding, err)
	}
	if _, _, err := splitPeerFile(json.RawMessage(`{"action":"list","codex_peer_file":123}`)); err == nil {
		t.Fatal("a non-string binding was accepted")
	}
}

func TestSplitPeerFileNamesTheHost(t *testing.T) {
	cleaned, binding, err := splitPeerFile(json.RawMessage(`{"action":"list","claude_peer_file":"/tmp/y"}`))
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	if binding != (peerBinding{host: "claude", file: "/tmp/y"}) {
		t.Fatalf("binding = %+v", binding)
	}
	if strings.Contains(string(cleaned), "peer_file") {
		t.Fatalf("binding survived into the router input: %s", cleaned)
	}
	if _, _, err := splitPeerFile(json.RawMessage(`{"action":"list","claude_peer_file":"/a","codex_peer_file":"/b"}`)); err == nil {
		t.Fatal("a call with two bindings was accepted")
	}
	cleanedAgy, bindingAgy, err := splitPeerFile(json.RawMessage(`{"action":"tell","target":"x","message":"hi","agy_peer_file":"/tmp/z"}`))
	if err != nil {
		t.Fatalf("split agy: %v", err)
	}
	if bindingAgy != (peerBinding{host: "agy", file: "/tmp/z"}) {
		t.Fatalf("agy binding = %+v", bindingAgy)
	}
	if strings.Contains(string(cleanedAgy), "peer_file") {
		t.Fatalf("agy binding survived into the router input: %s", cleanedAgy)
	}
}

func TestGroupHookBoundPeer(t *testing.T) {
	b := broker.New("")
	b.ConfigureGroups(broker.GroupRoleStandalone, "")
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	defer b.Stop()
	const id = "agy-a001f5"
	token, _, err := b.EnsureRun(id, "alice")
	if err != nil {
		t.Fatal(err)
	}
	runner := ""
	for _, name := range []string{"node", "bun"} {
		if path, err := exec.LookPath(name); err == nil {
			runner = path
			break
		}
	}
	if runner == "" {
		t.Skip("neither node nor bun is on PATH; the agy hook fixtures need one")
	}
	home := t.TempDir()
	node := func(input any, args ...string) []byte {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), runner, args...)
		cmd.Dir = "../../marketplace/plugins/avenor/hooks/agy"
		cmd.Env = []string{"AVENOR_HOME=" + home}
		for _, entry := range os.Environ() {
			if strings.HasPrefix(entry, "AVENOR_") {
				continue
			}
			cmd.Env = append(cmd.Env, entry)
		}
		raw, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		cmd.Stdin = strings.NewReader(string(raw))
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("hook: %v %s", err, out)
		}
		return out
	}
	node(peeridentity.Record{Version: 1, SessionID: testCodexSession, BrokerURL: "http://" + b.Addr(), RunID: id, RunToken: token, Label: "alice"}, "--input-type=module", "-e", `import {writeRecord} from './common.mjs'; import {readFileSync} from 'node:fs'; writeRecord(JSON.parse(readFileSync(0,'utf8')))`)
	s := &Server{}
	for _, session := range []string{"unbound", testCodexSession} {
		args := map[string]any{"action": "join", "group": "team", "agy_peer_file": "spoof", "claude_peer_file": "spoof"}
		out := node(map[string]any{"conversationId": session, "toolCall": map[string]any{"name": "mcp__avenor__group", "args": args}}, "pre-tool-use.mjs")
		var hook struct{ Overwrite map[string]any }
		if json.Unmarshal(out, &hook) != nil || hook.Overwrite["group"] != "team" || strings.Contains(string(out), "spoof") {
			t.Fatal(string(out))
		}
		res, err := s.handleAvenorGroup(t.Context(), toolRequest(t, hook.Overwrite))
		if err != nil || res.IsError != (session == "unbound") {
			t.Fatalf("%s: %v %v", session, res, err)
		}
		if session == testCodexSession {
			hook.Overwrite["action"] = "post"
			hook.Overwrite["message"] = "hello"
			res, err = s.handleAvenorGroup(t.Context(), toolRequest(t, hook.Overwrite))
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := json.Marshal(res.StructuredContent)
			if res.IsError || !strings.Contains(string(raw), `"from_run_id":"`+id+`"`) {
				t.Fatal(string(raw))
			}
		}
	}
}

func TestGroupBoundPeer(t *testing.T) {
	b := broker.New("")
	b.ConfigureGroups(broker.GroupRoleStandalone, "")
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	defer b.Stop()
	const id = "agy-a001f5"
	token, _, err := b.EnsureRun(id, "alice")
	if err != nil {
		t.Fatal(err)
	}
	file := writeHostPeerRecord(t, "agy", "http://"+b.Addr(), id, token)
	s := &Server{}
	res, err := s.handleAvenorGroup(t.Context(), toolRequest(t, map[string]any{"action": "join", "group": "team"}))
	if err != nil || !res.IsError {
		t.Fatalf("unbound join: %v %v", res, err)
	}
	for _, tc := range []struct {
		args map[string]any
		want string
	}{
		{map[string]any{}, "groups"},
		{map[string]any{"action": "join", "summary": "one"}, "one"},
		{map[string]any{"action": "post", "message": "hello"}, id},
		{map[string]any{"action": "read"}, "hello"},
		{map[string]any{"action": "update", "summary": "two", "expected_version": 1}, "two"},
		{map[string]any{"action": "update", "summary": "three", "expected_version": 1}, "version_conflict"},
		{map[string]any{"action": "close", "reason": "done"}, "done"},
	} {
		if tc.args["action"] != nil {
			tc.args["group"] = "team"
		}
		tc.args["agy_peer_file"] = file
		res, err := s.handleAvenorGroup(t.Context(), toolRequest(t, tc.args))
		if err != nil {
			t.Fatal(err)
		}
		out, _ := json.Marshal(res.StructuredContent)
		if res.IsError || len(res.Content) == 0 || !strings.Contains(string(out), tc.want) {
			t.Fatalf("%v: %s", tc.args, out)
		}
	}
}

func TestPeerSurfaceSpeaksAsTheAgySession(t *testing.T) {
	var sentFrom string
	var listedAs string
	broker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/sessions":
			listedAs = r.Header.Get(messaging.HeaderRunID)
			_, _ = io.WriteString(w, `{"messaging_protocol":1,"generation":"g1","sessions":[`+
				`{"run_id":"agy-a001f5","label":"agy-avenor"},{"run_id":"rt_other","label":"other"}]}`)
		case "/send":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			sentFrom, _ = body["run_id"].(string)
			_, _ = io.WriteString(w, `{"outcome":"sent","message_id":"av1.test.0123456789abcdef0123456789abcdef"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer broker.Close()

	file := writeHostPeerRecord(t, "agy", broker.URL, "agy-a001f5", "tok_agy")
	s := &Server{}

	peersRes, err := s.handleAvenorPeers(context.Background(), toolRequest(t, map[string]any{
		"action": "list", "agy_peer_file": file,
	}))
	if err != nil || peersRes.IsError {
		t.Fatalf("peers list failed: err=%v res=%#v", err, peersRes)
	}
	if listedAs != "agy-a001f5" {
		t.Fatalf("peers list authenticated as %q, want agy-a001f5", listedAs)
	}

	msgRes, err := s.handleAvenorMessage(context.Background(), toolRequest(t, map[string]any{
		"action": "tell", "target": "other", "message": "hello", "agy_peer_file": file,
	}))
	if err != nil || msgRes.IsError {
		t.Fatalf("message tell failed: err=%v res=%#v", err, msgRes)
	}
	if sentFrom != "agy-a001f5" {
		t.Fatalf("message tell authenticated as %q, want agy-a001f5", sentFrom)
	}
}

func TestPeerSurfaceSpeaksAsTheClaudeSession(t *testing.T) {
	var gotRunID string
	broker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotRunID = r.Header.Get(messaging.HeaderRunID)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"messaging_protocol":1,"generation":"g1","sessions":[`+
			`{"run_id":"claude-a001f5","label":"claude-avenor"},{"run_id":"rt_other","label":"other"}]}`)
	}))
	defer broker.Close()

	file := writeHostPeerRecord(t, "claude", broker.URL, "claude-a001f5", "tok_secret")
	server := &Server{}
	raw := json.RawMessage(`{"action":"list"}`)
	surface, err := server.messageSurfaceFor(context.Background(), raw, peerBinding{host: "claude", file: file}, true)
	if err != nil {
		t.Fatalf("messageSurfaceFor: %v", err)
	}
	defer surface.cleanup()
	result, err := router.ExecutePeers(context.Background(), surface.provider, raw)
	if err != nil {
		t.Fatalf("ExecutePeers: %v", err)
	}
	if gotRunID != "claude-a001f5" {
		t.Fatalf("broker saw run %q, want the Claude session's own", gotRunID)
	}
	var self []string
	for _, peer := range result.Peers {
		if peer.Self {
			self = append(self, peer.RunID)
		}
	}
	if len(self) != 1 || self[0] != "claude-a001f5" {
		t.Fatalf("self marks = %v, want the Claude session's own run", self)
	}
}

func TestPeerBindingRefusesAnotherHostsRecord(t *testing.T) {
	file := writeHostPeerRecord(t, "codex", "http://127.0.0.1:9", "rt_codex", "tok")
	server := &Server{}
	_, err := server.messageSurfaceFor(context.Background(), json.RawMessage(`{"action":"list"}`), peerBinding{host: "claude", file: file}, true)
	if err == nil || !strings.Contains(err.Error(), "Claude peer record cannot be used") {
		t.Fatalf("a Codex record bound as a Claude one: err=%v", err)
	}
}

func TestPeerSurfaceSpeaksAsTheCodexSession(t *testing.T) {
	var gotRunID, gotToken string
	broker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/sessions" {
			t.Errorf("path = %q, want /sessions", r.URL.Path)
		}
		gotRunID = r.Header.Get(messaging.HeaderRunID)
		gotToken = r.Header.Get(messaging.HeaderRunToken)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"messaging_protocol":1,"generation":"g1","sessions":[`+
			`{"run_id":"rt_codex","label":"codex-a"},{"run_id":"rt_claude","label":"claude-b"}]}`)
	}))
	defer broker.Close()

	file := writeCodexPeerRecord(t, broker.URL, "rt_codex", "tok_secret")
	server := &Server{}
	surface, err := server.messageSurfaceFor(context.Background(), json.RawMessage(`{"action":"list"}`), peerBinding{host: "codex", file: file}, true)
	if err != nil {
		t.Fatalf("messageSurfaceFor: %v", err)
	}
	defer surface.cleanup()

	result, err := router.ExecutePeers(context.Background(), surface.provider, json.RawMessage(`{"action":"list"}`))
	if err != nil {
		t.Fatalf("ExecutePeers: %v", err)
	}
	if len(result.Peers) != 2 {
		t.Fatalf("peers = %d, want 2", len(result.Peers))
	}
	if gotRunID != "rt_codex" {
		t.Fatalf("broker saw run %q, want the Codex session's own", gotRunID)
	}
	if gotToken != "tok_secret" {
		t.Fatalf("broker saw token %q, want the Codex session's own", gotToken)
	}
}

func TestMessageSurfaceRejectsAStaleCodexRecord(t *testing.T) {
	server := &Server{}
	if _, err := server.messageSurfaceFor(context.Background(), json.RawMessage(`{"action":"list"}`), peerBinding{host: "codex", file: "/tmp/peers/codex/x/identity.json"}, true); err == nil {
		t.Fatal("a missing record was accepted")
	}
}

func TestResumeIgnoresACodexPeerBinding(t *testing.T) {
	file := writeCodexPeerRecord(t, "http://127.0.0.1:9", "rt_codex", "tok")
	server := &Server{
		registry: NewRunRegistry(),
		opts: Options{
			SupervisorSocket: filepath.Join(t.TempDir(), "missing.sock"),
			NoAutostart:      true,
		},
	}
	raw := json.RawMessage(`{"action":"resume","target":"x","message":"y"}`)
	if _, err := server.messageSurfaceFor(context.Background(), raw, peerBinding{host: "codex", file: file}, false); err == nil {
		t.Fatal("resume used the peer binding")
	} else if strings.Contains(err.Error(), "peer record") {
		t.Fatalf("resume read the peer record: %v", err)
	}
}

func TestReadCodexPeerRecordRefusesRemotePlaintext(t *testing.T) {
	if _, err := readCodexPeerRecord(writeCodexPeerRecord(t, "http://example.com:8080", "rt", "tok")); err == nil {
		t.Fatal("a remote plaintext broker URL was accepted")
	}
	if _, err := readCodexPeerRecord(writeCodexPeerRecord(t, "https://example.com", "rt", "tok")); err != nil {
		t.Fatalf("a remote https broker URL was refused: %v", err)
	}
	if _, err := readCodexPeerRecord(writeCodexPeerRecord(t, "http://127.0.0.1:8080", "rt", "tok")); err != nil {
		t.Fatalf("a loopback plaintext broker URL was refused: %v", err)
	}
}

func TestCodexReplyClaimsThePollersAskRecord(t *testing.T) {
	b := broker.New("")
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Stop() })
	codexToken, _, err := b.EnsureRun("rt_codex", "codex-a")
	if err != nil {
		t.Fatal(err)
	}
	askerToken, _, err := b.EnsureRun("rt_asker", "asker")
	if err != nil {
		t.Fatal(err)
	}
	asker, err := localhttp.New(b.Addr(), messaging.LocalCredentials{RunID: "rt_asker", Token: askerToken})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = asker.Close() })
	pre, err := asker.Preflight(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	id, err := messaging.NewMsgID(time.Now(), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := asker.Send(t.Context(), messaging.SendRequest{From: messaging.Identity{RunID: "rt_asker"}, To: messaging.Identity{RunID: "rt_codex"}, MessageID: id, Generation: pre.Generation, Body: `{"message":"question","role":"agent"}`}); err != nil {
		t.Fatal(err)
	}

	file := writeCodexPeerRecord(t, "http://"+b.Addr(), "rt_codex", codexToken)
	asks := filepath.Join(filepath.Dir(file), "asks")
	if err := os.MkdirAll(asks, 0o700); err != nil {
		t.Fatal(err)
	}
	// The record shape the poller's rememberAsk writes.
	if err := os.WriteFile(filepath.Join(asks, id+".json"), []byte(`{"message_id":"`+id+`","asker_run_id":"rt_asker"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	type waitResult struct {
		result messaging.WaitResult
		err    error
	}
	waiting := make(chan waitResult, 1)
	go func() {
		result, err := asker.Wait(t.Context(), messaging.WaitRequest{Sender: messaging.Identity{RunID: "rt_asker"}, MessageID: id, Generation: pre.Generation, Timeout: 5 * time.Second})
		waiting <- waitResult{result, err}
	}()

	raw := json.RawMessage(`{"action":"reply","reply_to":"` + id + `","message":"codex answer"}`)
	server := &Server{}
	surface, err := server.messageSurfaceFor(t.Context(), raw, peerBinding{host: "codex", file: file}, true)
	if err != nil {
		t.Fatalf("messageSurfaceFor: %v", err)
	}
	defer surface.cleanup()
	rt, err := router.NewRouter(surface.provider)
	if err != nil {
		t.Fatal(err)
	}
	result, err := rt.Execute(t.Context(), raw)
	if err != nil || result.Outcome != messaging.OutcomeReplied {
		t.Fatalf("reply = %+v, %v; want replied", result, err)
	}
	waited := <-waiting
	if waited.err != nil || waited.result.Outcome != messaging.OutcomeReplied || !strings.Contains(string(waited.result.Reply.Payload), "codex answer") {
		t.Fatalf("asker wait = %+v", waited)
	}
	if _, err := os.Stat(filepath.Join(asks, id+".claimed")); err != nil {
		t.Fatalf("the poller's record was not claimed: %v", err)
	}
}

func TestMessageDropsAClaudePeerBinding(t *testing.T) {
	claude := peerBinding{host: "claude", file: "/tmp/peers/claude/x/identity.json"}
	if got := messageBinding(claude); got != (peerBinding{}) {
		t.Fatalf("message kept a Claude binding: %+v", got)
	}
	codex := peerBinding{host: "codex", file: "/tmp/peers/codex/x/identity.json"}
	if got := messageBinding(codex); got != codex {
		t.Fatalf("message dropped a Codex binding: %+v", got)
	}
}

// TestReadCodexPeerRecordBrokerURLs pins the URL rows the Claude plugin's
// peers-binding test repeats (marketplace/plugins/avenor/test): the hook may
// write a record only for a URL this reader accepts.
func TestReadCodexPeerRecordBrokerURLs(t *testing.T) {
	rows := []struct {
		url      string
		accepted bool
	}{
		{"http://127.0.0.1:8080", true},
		{"HTTP://127.0.0.1:8080", true},
		{"http://127.255.255.254", true},
		{"http://localhost:8787", true},
		{"http://[::1]:8080", true},
		{"https://broker.example.com", true},
		{"http://Localhost:8787", false},
		{"http://LOCALHOST:8787", false},
		{"http://127.000.000.001:8080", false},
		{"http://127.0.0.256", false},
		{"http://128.0.0.1", false},
		{"http://10.0.0.5:8787", false},
		{"http://broker.example.com", false},
	}
	for _, row := range rows {
		_, err := readPeerRecord(writeHostPeerRecord(t, "claude", row.url, "claude-a", "tok"), "claude")
		if (err == nil) != row.accepted {
			t.Errorf("%s: accepted=%v err=%v", row.url, err == nil, err)
		}
	}
}

// TestHooksStripEveryPeerBinding pins the properties the plugin hooks refuse or
// replace to the ones the server reads (peerHosts): a host added to the table
// must be named in each binding source, and each command-hook PreToolUse must
// read the shared PEER_BINDINGS list.
func TestHooksStripEveryPeerBinding(t *testing.T) {
	for _, source := range []string{"hooks/register.js", "hooks/peer-common.mjs"} {
		src, err := os.ReadFile(filepath.Join("..", "..", "marketplace", "plugins", "avenor", source))
		if err != nil {
			t.Fatalf("read %s: %v", source, err)
		}
		for _, h := range peerHosts {
			if !strings.Contains(string(src), `"`+h.arg+`"`) {
				t.Errorf("%s does not name the %s binding property %q", source, h.host, h.arg)
			}
		}
	}
	for _, hook := range []string{"hooks/codex/pre-tool-use.mjs", "hooks/agy/pre-tool-use.mjs"} {
		src, err := os.ReadFile(filepath.Join("..", "..", "marketplace", "plugins", "avenor", hook))
		if err != nil {
			t.Fatalf("read %s: %v", hook, err)
		}
		if !strings.Contains(string(src), "PEER_BINDINGS") {
			t.Errorf("%s does not use shared PEER_BINDINGS", hook)
		}
	}
}

// TestPeerRecordBrokerFailureRedactsRunToken proves the peer-record refusal
// strips the peer's broker token before returning a broker error as a tool
// result, matching the bound-conversation refusal path.
func TestPeerRecordBrokerFailureRedactsRunToken(t *testing.T) {
	const secret = "tok_codex_secret_value"
	broker, brokerURL := newFakeBroker(t)
	broker.fail("/sessions", http.StatusBadRequest, `{"error":"rejected run token `+secret+`"}`)

	file := writeCodexPeerRecord(t, brokerURL, "rt_codex", secret)
	s := &Server{}
	res, err := s.handleAvenorMessage(context.Background(), toolRequest(t, map[string]any{
		"action": "tell", "target": "run_other", "message": "hi", "codex_peer_file": file,
	}))
	if err != nil {
		t.Fatalf("a peer-record broker failure returned a transport error instead of a typed refusal: %v", err)
	}
	if !res.IsError {
		t.Fatalf("a peer-record broker failure answered the call: %#v", res.StructuredContent)
	}
	object := resultObject(t, res)
	if object["code"] != "refused" {
		t.Fatalf("broker failure code = %v, want refused", object["code"])
	}
	text, _ := object["text"].(string)
	if !strings.Contains(text, "Codex peer record cannot be used") {
		t.Fatalf("broker failure text = %q, want peer-record refusal sentence", text)
	}
	if !strings.Contains(text, "[redacted]") {
		t.Fatalf("broker failure text = %q, want redacted placeholder", text)
	}
	encoded, err := json.Marshal(res.StructuredContent)
	if err != nil {
		t.Fatalf("encode structured result: %v", err)
	}
	for _, surface := range []string{text, toolText(t, res), string(encoded)} {
		if strings.Contains(surface, secret) {
			t.Fatalf("the peer run token reached a surface: %q", surface)
		}
	}
}
