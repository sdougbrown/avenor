package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/localhttp"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

// boundHandler serves the supervisor side of a configured session: the
// non-minting read a registered command makes, the feed's bind, and the three
// run verbs. It records every call so a test can tell which path a command took.
type boundHandler struct {
	control.StableHandler

	mu        sync.Mutex
	lookups   []messaging.MessageBindRequest
	binds     []messaging.MessageBindRequest
	spawned   []map[string]any
	statuses  []string
	waits     []string
	results   []string
	cancelled []string

	bound     messaging.MessageBindResult
	bindErr   error
	lookupErr error
}

func (h *boundHandler) MessageBind(_ messaging.Caller, req messaging.MessageBindRequest) (messaging.MessageBindResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.binds = append(h.binds, req)
	if h.bindErr != nil {
		return messaging.MessageBindResult{}, h.bindErr
	}
	return h.bound, nil
}

func (h *boundHandler) MessageBindLookup(_ messaging.Caller, req messaging.MessageBindRequest) (messaging.MessageBindResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lookups = append(h.lookups, req)
	if h.lookupErr != nil {
		return messaging.MessageBindResult{}, h.lookupErr
	}
	return h.bound, nil
}

func (h *boundHandler) SpawnMCP(raw json.RawMessage) (any, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var params map[string]any
	if err := json.Unmarshal(raw, &params); err != nil {
		return nil, err
	}
	h.spawned = append(h.spawned, params)
	return map[string]any{"runtime_id": "rt_child", "session_id": "ses_child"}, nil
}

func (h *boundHandler) RuntimeStatus(runtimeID string) (any, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.statuses = append(h.statuses, runtimeID)
	return map[string]any{"runtime_id": runtimeID, "status": "running", "parent_run_id": boundRunID}, nil
}

func (h *boundHandler) RuntimeCancel(runtimeID string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.cancelled = append(h.cancelled, runtimeID)
	return nil
}

func (h *boundHandler) RuntimeCancelChild(cancelToken, runtimeID string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.cancelled = append(h.cancelled, runtimeID+"/"+cancelToken)
	return nil
}

func TestBoundCancelOnlyCancelsOwnChild(t *testing.T) {
	h := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, h)
	for _, tc := range []struct {
		args []string
		ok   bool
	}{
		{boundCommandArgs("cancel", socket, "--runtime="), false},
		{boundCommandArgs("cancel", socket, "--runtime", "rt_child", "--cancel-token", "tok_child"), true},
		{[]string{"cancel", "--socket", socket, "--parent-run-id", boundRunID, "--runtime", "rt_nested", "--cancel-token", "tok_nested"}, true},
	} {
		var out, stderr bytes.Buffer
		if code := runDeclared(tc.args, &out, &stderr); (code == 0) != tc.ok {
			t.Fatalf("%v: exit %d, %s", tc.args, code, &stderr)
		}
	}
	// Ownership is enforced by the supervisor on the cancel token, not here:
	// the handler saw both children the CLI forwarded with their tokens.
	if got := strings.Join(h.cancelled, ","); got != "rt_child/tok_child,rt_nested/tok_nested" {
		t.Fatalf("cancelled %q, want only the two owned children with their tokens", got)
	}
}

func (h *boundHandler) RuntimeWaitTurn(_ context.Context, runtimeID string, _ time.Duration) (any, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.waits = append(h.waits, runtimeID)
	return map[string]any{"runtime_id": runtimeID}, nil
}

func (h *boundHandler) RuntimeResult(runtimeID string) (any, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.results = append(h.results, runtimeID)
	return map[string]any{"final_output": "done"}, nil
}

// calls reports how many times each verb reached the handler.
func (h *boundHandler) calls() (lookups, binds, spawned int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.lookups), len(h.binds), len(h.spawned)
}

// binding is the answer the configured conversation's live binding gives.
const boundRunID = "rt_bound"

func liveBinding() messaging.MessageBindResult {
	return messaging.MessageBindResult{BrokerURL: "http://127.0.0.1:1", RunID: boundRunID, RunToken: "tok_bound", Generation: "g1"}
}

// boundCommandArgs is the static part of a configured command's argv and env: the
// socket, host and session the operator fixed, never a model argument.
func boundCommandArgs(verb, socket string, extra ...string) []string {
	return append([]string{verb, "--socket", socket, "--bind-host", "poo", "--bind-session", "ses_configured"}, extra...)
}

// TestBoundSpawnNamesTheBoundConversation pins the spawn a configured session
// makes: it reads the conversation's live binding and starts the child as that
// run's child, with no parent, host or supervisor named by the caller.
func TestBoundSpawnNamesTheBoundConversation(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)

	var out, stderr bytes.Buffer
	args := boundCommandArgs("spawn", socket, "--prompt", "work", "--dir", t.TempDir(), "--agent", "worker")
	if code := runDeclared(args, &out, &stderr); code != 0 {
		t.Fatalf("spawn exit = %d, stderr = %s", code, &stderr)
	}
	lookups, binds, spawned := handler.calls()
	if lookups != 1 || binds != 0 || spawned != 1 {
		t.Fatalf("lookups/binds/spawns = %d/%d/%d, want the read then one gated spawn", lookups, binds, spawned)
	}
	if got := handler.lookups[0]; got.Host != "poo" || got.SessionID != "ses_configured" {
		t.Fatalf("lookup = %+v, want the configured conversation", got)
	}
	params := handler.spawned[0]
	if params["parent_run_id"] != boundRunID {
		t.Fatalf("spawn parent_run_id = %v, want the bound run %q", params["parent_run_id"], boundRunID)
	}
	if params["agent"] != "worker" || params["prompt"] != "work" {
		t.Fatalf("spawn params = %+v", params)
	}
	if _, named := params["run_id"]; named {
		t.Fatalf("spawn params carry a caller-chosen run id: %+v", params)
	}
	if params["backend"] != "poo" {
		t.Fatalf("spawn backend = %v, want the harness the conversation runs", params["backend"])
	}
	if !strings.Contains(out.String(), `"runtime_id": "rt_child"`) {
		t.Fatalf("spawn stdout = %s, want the supervisor's spawn result", &out)
	}
}

// TestBoundSpawnForwardsTheModelOverride pins the model a caller names: the
// bound spawn passes it through to the supervisor, which hands it to the child
// backend. It sits beside --agent because a model override can run one agent
// profile on another model.
func TestBoundSpawnForwardsTheModelOverride(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)

	var out, stderr bytes.Buffer
	args := boundCommandArgs("spawn", socket,
		"--prompt", "work", "--dir", t.TempDir(),
		"--agent", "worker", "--model", "openai-codex/gpt-6.2-sol", "--thinking", "high")
	if code := runDeclared(args, &out, &stderr); code != 0 {
		t.Fatalf("spawn exit = %d, stderr = %s", code, &stderr)
	}
	if _, _, spawned := handler.calls(); spawned != 1 {
		t.Fatalf("spawns = %d, want one gated spawn", spawned)
	}
	params := handler.spawned[0]
	if params["model"] != "openai-codex/gpt-6.2-sol" {
		t.Fatalf("spawn model = %v, want the caller's override", params["model"])
	}
	if params["thinking"] != "high" {
		t.Fatalf("spawn thinking = %v, want the caller's level", params["thinking"])
	}
	if params["agent"] != "worker" {
		t.Fatalf("spawn agent = %v, want the profile beside the model", params["agent"])
	}
}

// TestBoundSpawnRefusesAnUnknownThinkingLevel pins the validation before any
// socket traffic: a level the runtime does not know is a usage error, not a
// spawn the supervisor has to refuse.
func TestBoundSpawnRefusesAnUnknownThinkingLevel(t *testing.T) {
	var out, stderr bytes.Buffer
	args := []string{"spawn", "--socket", filepath.Join(t.TempDir(), "s.sock"), "--parent-run-id", "rt_parent",
		"--prompt", "work", "--dir", t.TempDir(), "--thinking", "ultra"}
	if code := runDeclared(args, &out, &stderr); code != 2 {
		t.Fatalf("spawn exit = %d, want usage exit 2; stderr = %s", code, &stderr)
	}
	if !strings.Contains(stderr.String(), "thinking") {
		t.Fatalf("spawn stderr = %q, want it to name the thinking level", &stderr)
	}
}

// TestBoundSpawnRefusesWithoutALiveBinding pins the closed path: a conversation
// whose feed has not bound starts no child at all, and the refusal says what to
// do about it.
func TestBoundSpawnRefusesWithoutALiveBinding(t *testing.T) {
	handler := &boundHandler{
		lookupErr: fmt.Errorf("no live conversation binding for host %q session %q on this supervisor; the conversation's inbox feed must bind it first", "poo", "ses_configured"),
	}
	socket := startOwnerControlServer(t, handler)

	var out, stderr bytes.Buffer
	if code := runDeclared(boundCommandArgs("spawn", socket, "--prompt", "work", "--dir", t.TempDir()), &out, &stderr); code != 1 {
		t.Fatalf("spawn exit = %d, stderr = %s", code, &stderr)
	}
	if _, _, spawned := handler.calls(); spawned != 0 {
		t.Fatalf("spawns = %d, want none without a live binding", spawned)
	}
	if !strings.Contains(stderr.String(), "must bind it first") {
		t.Fatalf("stderr = %s, want the missing-binding refusal", &stderr)
	}
}

// TestBoundStatusAndResultReachTheRun pins the read commands: both resolve the
// configured conversation first, and --wait turn_complete waits through the
// supervisor's own bounded wait before the status is read.
func TestBoundStatusAndResultReachTheRun(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)

	var out, stderr bytes.Buffer
	if code := runDeclared(boundCommandArgs("status", socket, "--runtime", "rt_child"), &out, &stderr); code != 0 {
		t.Fatalf("status exit = %d, stderr = %s", code, &stderr)
	}
	if len(handler.statuses) != 1 || handler.statuses[0] != "rt_child" || len(handler.waits) != 0 {
		t.Fatalf("status reads = %v waits = %v, want one status read and no wait", handler.statuses, handler.waits)
	}

	out.Reset()
	if code := runDeclared(boundCommandArgs("status", socket, "--runtime", "rt_child", "--wait", "turn_complete", "--timeout-ms", "5000"), &out, &stderr); code != 0 {
		t.Fatalf("status --wait exit = %d, stderr = %s", code, &stderr)
	}
	if len(handler.waits) != 1 || handler.waits[0] != "rt_child" {
		t.Fatalf("waits = %v, want one turn_complete wait", handler.waits)
	}

	out.Reset()
	if code := runDeclared(boundCommandArgs("result", socket, "--runtime", "rt_child"), &out, &stderr); code != 0 {
		t.Fatalf("result exit = %d, stderr = %s", code, &stderr)
	}
	if len(handler.results) != 1 || !strings.Contains(out.String(), `"final_output": "done"`) {
		t.Fatalf("result = %s, want the run's final output", &out)
	}
	if lookups, _, _ := handler.calls(); lookups != 3 {
		t.Fatalf("lookups = %d, want one per command", lookups)
	}
}

// TestBoundCommandsRefusePartialCoordinates pins the configuration rule: a
// command that names only part of the attachment refuses before it dials, because
// half the coordinates name no conversation.
func TestBoundCommandsRefusePartialCoordinates(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)
	for _, tc := range []struct {
		args []string
		want string
	}{
		// A socket alone names a supervisor, not a conversation.
		{[]string{"spawn", "--socket", socket, "--prompt", "work", "--dir", t.TempDir()}, "names a supervisor without a conversation"},
		{[]string{"status", "--socket", socket, "--runtime", "rt_child"}, "names a supervisor without a conversation"},
		// Half a conversation names no session to serve.
		{[]string{"result", "--bind-host", "poo", "--runtime", "rt_child"}, "required together"},
	} {
		var out, stderr bytes.Buffer
		if code := runDeclared(tc.args, &out, &stderr); code != 2 {
			t.Fatalf("%v exit = %d, stderr = %s, want a usage refusal", tc.args, code, &stderr)
		}
		if !strings.Contains(stderr.String(), tc.want) {
			t.Fatalf("%v stderr = %s, want %q", tc.args, &stderr, tc.want)
		}
	}
	if lookups, _, spawned := handler.calls(); lookups != 0 || spawned != 0 {
		t.Fatalf("lookups/spawns = %d/%d, want a refusal before any call", lookups, spawned)
	}
}

// TestBoundMessageResolvesCredentialsFromTheBinding pins the reply path a plain
// host session uses: configured coordinates and no credential, and the message
// still reaches the broker as the conversation's bound run.
func TestBoundMessageResolvesCredentialsFromTheBinding(t *testing.T) {
	b := broker.New("")
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Stop() })
	token, _, err := b.EnsureRun(boundRunID, "bound")
	if err != nil {
		t.Fatal(err)
	}
	const recipient = "rt_recipient"
	recipientToken, _, err := b.EnsureRun(recipient, "recipient")
	if err != nil {
		t.Fatal(err)
	}
	tr, err := localhttp.New(b.Addr(), messaging.LocalCredentials{RunID: recipient, Token: recipientToken})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	pre, err := tr.Preflight(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	// The call is configured with the attachment's coordinates alone, so no
	// broker credential is in its environment.
	for _, key := range []string{"AVENOR_BROKER_URL", "AVENOR_RUN_ID", "AVENOR_BROKER_TOKEN"} {
		t.Setenv(key, "")
	}

	handler := &boundHandler{bound: messaging.MessageBindResult{
		BrokerURL: "http://" + b.Addr(), RunID: boundRunID, RunToken: token, Generation: pre.Generation,
	}}
	socket := startOwnerControlServer(t, handler)

	var out, stderr bytes.Buffer
	if code := runDeclared(boundCommandArgs("message", socket, "--action=tell", "--target=recipient", "--message=hello"), &out, &stderr); code != 0 {
		t.Fatalf("message exit = %d, stderr = %s", code, &stderr)
	}
	lookups, binds, _ := handler.calls()
	if lookups != 1 || binds != 0 {
		t.Fatalf("lookups/binds = %d/%d, want the read and no bind", lookups, binds)
	}
	msg := receiveInbound(t, tr, pre.Generation)
	if msg.FromRunID != boundRunID || !strings.Contains(string(msg.Payload), "hello") {
		t.Fatalf("delivered message = %+v, want it from the bound run", msg)
	}
}

// TestBoundMessageKeepsTheCredentialPathWithoutCoordinates pins the legacy rule:
// a call that names no coordinates never reaches the supervisor's binding read,
// so a missing credential still fails exactly as it did.
func TestBoundMessageKeepsTheCredentialPathWithoutCoordinates(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)
	for _, key := range []string{"AVENOR_BROKER_URL", "AVENOR_RUN_ID", "AVENOR_BROKER_TOKEN", envControlSocket, envBindHost, envBindSession} {
		t.Setenv(key, "")
	}

	var out, stderr bytes.Buffer
	if code := runDeclared([]string{"message", "--action=tell", "--target=x", "--message=x"}, &out, &stderr); code != 2 {
		t.Fatalf("message exit = %d, stderr = %s, want the existing usage refusal", code, &stderr)
	}
	if !strings.Contains(stderr.String(), "--broker-url, --token and --run-id") {
		t.Fatalf("stderr = %s, want the credential usage refusal", &stderr)
	}
	if lookups, _, _ := handler.calls(); lookups != 0 {
		t.Fatalf("lookups = %d, want none without configured coordinates", lookups)
	}

	// The same missing credentials alongside configured coordinates refuse as a
	// conflict instead of quietly choosing one path.
	t.Setenv(envBindHost, "poo")
	t.Setenv(envBindSession, "ses_configured")
	if code := runDeclared([]string{"message", "--socket", socket, "--action=tell", "--target=x", "--message=x", "--broker-url=http://127.0.0.1:1", "--run-id=r", "--token=t"}, &out, &stderr); code != 2 {
		t.Fatalf("conflict exit = %d, stderr = %s", code, &stderr)
	}
	if !strings.Contains(stderr.String(), "mutually exclusive") {
		t.Fatalf("stderr = %s, want the conflict refusal", &stderr)
	}
}

// TestBoundMessagePrefersCoordinatesOverInheritedCredentials pins the rule a
// session that already holds a broker credential needs: only a credential the
// caller supplies conflicts with the coordinates. An inherited one stays put,
// and the call reaches the conversation through its binding.
func TestBoundMessagePrefersCoordinatesOverInheritedCredentials(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)
	t.Setenv("AVENOR_BROKER_URL", "http://127.0.0.1:1")
	t.Setenv("AVENOR_RUN_ID", "rt_inherited")
	t.Setenv("AVENOR_BROKER_TOKEN", "tok_inherited")
	t.Setenv(envBindHost, "poo")
	t.Setenv(envBindSession, "ses_configured")

	var out, stderr bytes.Buffer
	if code := runDeclared([]string{"message", "--socket", socket, "--action=tell", "--target=x", "--message=x"}, &out, &stderr); code == 2 {
		t.Fatalf("message exit = %d, stderr = %s, want the binding path", code, &stderr)
	}
	if lookups, _, _ := handler.calls(); lookups != 1 {
		t.Fatalf("lookups = %d, want the conversation's binding read", lookups)
	}
}

// TestBoundMessageKeepsItsCredentialPathWithOnlyASocket pins the plain caller
// this attachment must not disturb: a command that holds a supervisor socket in
// its environment but names no conversation still uses its own broker
// credentials.
func TestBoundMessageKeepsItsCredentialPathWithOnlyASocket(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)
	t.Setenv(envControlSocket, socket)
	t.Setenv(envBindHost, "")
	t.Setenv(envBindSession, "")
	t.Setenv("AVENOR_BROKER_URL", "http://127.0.0.1:9")
	t.Setenv("AVENOR_RUN_ID", "rt_plain")
	t.Setenv("AVENOR_BROKER_TOKEN", "tok_plain")

	var out, stderr bytes.Buffer
	code := runDeclared([]string{"message", "--action=tell", "--target=x", "--message=x"}, &out, &stderr)
	if code == 2 {
		t.Fatalf("message exit = %d, stderr = %s, want the credential path, not a usage refusal", code, &stderr)
	}
	if lookups, _, _ := handler.calls(); lookups != 0 {
		t.Fatalf("lookups = %d, want none: a socket alone names no conversation", lookups)
	}
}

// TestBoundStatusRefusesANonPositiveWait pins the wait bound: an explicit
// timeout of zero would otherwise mean an unbounded wait.
func TestBoundStatusRefusesANonPositiveWait(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)

	var out, stderr bytes.Buffer
	if code := runDeclared([]string{"status", "--socket", socket, "--bind-host", "poo", "--bind-session", "ses_configured", "--runtime", "rt_1", "--timeout-ms=0"}, &out, &stderr); code != 2 {
		t.Fatalf("status exit = %d, stderr = %s, want the usage refusal", code, &stderr)
	}
	if !strings.Contains(stderr.String(), "--timeout-ms must be at least 1") {
		t.Fatalf("stderr = %s, want the timeout refusal", &stderr)
	}
	if lookups, _, _ := handler.calls(); lookups != 0 {
		t.Fatalf("lookups = %d, want none before the refusal", lookups)
	}
}

// TestFeedBrokerBindsTheConfiguredConversation pins the feed's side: the feed is
// the one consumer that binds, and it binds the configured conversation on the
// configured supervisor before it serves anything.
func TestFeedBrokerBindsTheConfiguredConversation(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)
	for _, key := range []string{"AVENOR_BROKER_URL", "AVENOR_RUN_ID", "AVENOR_BROKER_TOKEN"} {
		t.Setenv(key, "")
	}

	bound, err := bindConversation(t.Context(), boundCoordinates{socket: socket, host: "poo", session: "ses_configured"})
	if err != nil {
		t.Fatalf("bind conversation: %v", err)
	}
	if bound.RunID != boundRunID || bound.RunToken != "tok_bound" {
		t.Fatalf("bind = %+v, want the supervisor's answer", bound)
	}
	lookups, binds, _ := handler.calls()
	if binds != 1 || lookups != 0 {
		t.Fatalf("lookups/binds = %d/%d, want the feed to bind and never read", lookups, binds)
	}
	if got := handler.binds[0]; got.Host != "poo" || got.SessionID != "ses_configured" {
		t.Fatalf("bind request = %+v, want the configured conversation", got)
	}
}

// TestFeedBrokerRefusesCredentialsAndCoordinatesTogether pins the one rule the
// feed shares with the read commands: a call names its attachment one way.
func TestFeedBrokerRefusesCredentialsAndCoordinatesTogether(t *testing.T) {
	socket := startOwnerControlServer(t, &boundHandler{bound: liveBinding()})
	args := []string{"feed", "broker", "--socket", socket, "--bind-host", "poo", "--bind-session", "ses_configured",
		"--broker-url=http://127.0.0.1:1", "--run-id=r", "--token=t"}
	var out, stderr bytes.Buffer
	if code := runDeclared(args, &out, &stderr); code != 2 {
		t.Fatalf("feed exit = %d, stderr = %s", code, &stderr)
	}
	if !strings.Contains(stderr.String(), "mutually exclusive") {
		t.Fatalf("stderr = %s, want the conflict refusal", &stderr)
	}
}

// TestBoundSpawnNamesTheParentRun pins the run-scoped attachment a nested child
// uses: it dials the supervisor as its owner, names the live run that spawned it
// as the child's parent, and passes the backend and delegation switches its
// registry baked into argv. It never reads a conversation binding.
func TestBoundSpawnNamesTheParentRun(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)
	for _, key := range []string{envControlSocket, envBindHost, envBindSession} {
		t.Setenv(key, "")
	}

	var out, stderr bytes.Buffer
	args := []string{"spawn", "--socket", socket, "--parent-run-id", "rt_parent",
		"--prompt", "work", "--dir", t.TempDir(), "--backend", "poo", "--delegation"}
	if code := runDeclared(args, &out, &stderr); code != 0 {
		t.Fatalf("spawn exit = %d, stderr = %s", code, &stderr)
	}
	lookups, binds, spawned := handler.calls()
	if lookups != 0 || binds != 0 || spawned != 1 {
		t.Fatalf("lookups/binds/spawns = %d/%d/%d, want no binding read and one gated spawn", lookups, binds, spawned)
	}
	params := handler.spawned[0]
	if params["parent_run_id"] != "rt_parent" {
		t.Fatalf("spawn parent_run_id = %v, want the live parent run", params["parent_run_id"])
	}
	if params["backend"] != "poo" || params["delegation"] != true || params["prompt"] != "work" {
		t.Fatalf("spawn params = %+v, want the run-scoped backend, delegation and prompt", params)
	}
	if !strings.Contains(out.String(), `"runtime_id": "rt_child"`) {
		t.Fatalf("spawn stdout = %s, want the supervisor's spawn result", &out)
	}
}

// TestBoundRunScopedIgnoresInheritedCoordinates pins why the run scope reads no
// conversation variables: a poo child inherits the AVENOR_BIND_HOST/SESSION its
// own supervisor was started with, and treating those as explicit coordinates
// would both misname its parent and collide with the baked --parent-run-id.
func TestBoundRunScopedIgnoresInheritedCoordinates(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)
	t.Setenv(envControlSocket, socket)
	t.Setenv(envBindHost, "poo")
	t.Setenv(envBindSession, "ses_configured")

	var out, stderr bytes.Buffer
	args := []string{"spawn", "--parent-run-id", "rt_parent", "--prompt", "work", "--dir", t.TempDir()}
	if code := runDeclared(args, &out, &stderr); code != 0 {
		t.Fatalf("spawn exit = %d, stderr = %s", code, &stderr)
	}
	lookups, _, spawned := handler.calls()
	if lookups != 0 || spawned != 1 {
		t.Fatalf("lookups/spawns = %d/%d, want the run scope and no binding read", lookups, spawned)
	}
	if got := handler.spawned[0]["parent_run_id"]; got != "rt_parent" {
		t.Fatalf("spawn parent_run_id = %v, want the run scope's parent", got)
	}
}

// TestBoundStatusAndResultReachTheRunScopedRuntime pins the read path: status
// and result dial their owner and query the runtime directly, with no
// conversation binding to look up.
func TestBoundStatusAndResultReachTheRunScopedRuntime(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)
	for _, key := range []string{envControlSocket, envBindHost, envBindSession} {
		t.Setenv(key, "")
	}

	var out, stderr bytes.Buffer
	args := []string{"status", "--socket", socket, "--parent-run-id", "rt_parent", "--runtime", "rt_child"}
	if code := runDeclared(args, &out, &stderr); code != 0 {
		t.Fatalf("status exit = %d, stderr = %s", code, &stderr)
	}
	if len(handler.statuses) != 1 || handler.statuses[0] != "rt_child" {
		t.Fatalf("status reads = %v, want one direct read", handler.statuses)
	}

	out.Reset()
	args = []string{"result", "--socket", socket, "--parent-run-id", "rt_parent", "--runtime", "rt_child"}
	if code := runDeclared(args, &out, &stderr); code != 0 {
		t.Fatalf("result exit = %d, stderr = %s", code, &stderr)
	}
	if len(handler.results) != 1 || !strings.Contains(out.String(), `"final_output": "done"`) {
		t.Fatalf("result = %s, want the run's final output", &out)
	}
	if lookups, _, _ := handler.calls(); lookups != 0 {
		t.Fatalf("lookups = %d, want no conversation binding read in run scope", lookups)
	}
}

// TestBoundRunScopeRefusesMixedCoordinates pins the attachment rule: the run
// scope is one way to name a parent, a bound conversation is the other, and a
// parent run needs the socket that holds it.
func TestBoundRunScopeRefusesMixedCoordinates(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"parent and conversation", []string{"spawn", "--socket", socket, "--parent-run-id", "rt_parent", "--bind-host", "poo", "--bind-session", "ses_configured", "--prompt", "work", "--dir", t.TempDir()}, "mutually exclusive"},
		{"parent without socket", []string{"status", "--parent-run-id", "rt_parent", "--runtime", "rt_child"}, "requires --socket"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(envControlSocket, "")
			var out, stderr bytes.Buffer
			if code := runDeclared(tc.args, &out, &stderr); code != 2 {
				t.Fatalf("exit = %d, stderr = %s, want a usage refusal", code, &stderr)
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("stderr = %s, want %q", &stderr, tc.want)
			}
		})
	}
	if lookups, _, spawned := handler.calls(); lookups != 0 || spawned != 0 {
		t.Fatalf("lookups/spawns = %d/%d, want a refusal before any call", lookups, spawned)
	}
}

// TestBoundSpawnForwardsDelegationTriState pins the run-scoped delegation
// switch's three states: an explicit refusal reaches the supervisor so it can
// override a delegating roster entry, and an omitted flag leaves that entry —
// and then the supervisor's default of off — in charge.
func TestBoundSpawnForwardsDelegationTriState(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		want    any
		present bool
	}{
		{"omitted", nil, nil, false},
		{"on", []string{"--delegation"}, true, true},
		{"off", []string{"--delegation=false"}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := &boundHandler{bound: liveBinding()}
			socket := startOwnerControlServer(t, handler)
			args := append([]string{"spawn", "--socket", socket, "--parent-run-id", "rt_parent",
				"--prompt", "work", "--dir", t.TempDir(), "--backend", "poo"}, tc.args...)
			var out, stderr bytes.Buffer
			if code := runDeclared(args, &out, &stderr); code != 0 {
				t.Fatalf("spawn exit = %d, stderr = %s", code, &stderr)
			}
			got, present := handler.spawned[0]["delegation"]
			if present != tc.present || got != tc.want {
				t.Fatalf("spawn delegation = %v present=%v, want %v present=%v", got, present, tc.want, tc.present)
			}
		})
	}
}

func TestBoundSpawnForwardsPlacement(t *testing.T) {
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)
	dir := t.TempDir()
	var out, stderr bytes.Buffer
	if code := runDeclared([]string{"spawn", "--socket", socket, "--parent-run-id", "rt_parent",
		"--prompt", "work", "--dir", dir, "--backend=poo", "--placement=review-ro"}, &out, &stderr); code != 0 {
		t.Fatalf("spawn exit = %d, stderr = %s", code, &stderr)
	}
	_, _, calls := handler.calls()
	if calls != 1 {
		t.Fatalf("spawn calls = %d, want 1", calls)
	}
	params := handler.spawned[0]
	if params["placement"] != "review-ro" || params["dir"] != dir || params["parent_run_id"] != "rt_parent" {
		t.Fatalf("spawn params = %v, want the placement, directory and parent", params)
	}
	if _, ok := params["launch_wrapper"]; ok {
		t.Fatalf("CLI sent raw argv: %v", params)
	}
}
