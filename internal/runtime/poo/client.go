package poo

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runtime/launcher"
	"github.com/sdougbrown/poo/wire/protocol"
)

// The shutdown graces are variables so a test can shorten them.
var (
	// exitGrace is how long the process has to exit after stdin closes.
	exitGrace = 30 * time.Second
	// killGrace is how long SIGTERM gets before SIGKILL.
	killGrace = 5 * time.Second
)

// The bounds the client enforces on the process it owns.
const (
	// closeAnswerTimeout is how long session/close may take to answer. The
	// server's own close path budgets four 5 s steps, so this is a ceiling,
	// not the expected time.
	closeAnswerTimeout = 30 * time.Second
	// readDrain bounds the wait for both output readers after the process exits.
	readDrain = 2 * time.Second
	// inspectWaitMS is one run/inspect wait. A wait that runs out is not a
	// failure: the client asks again.
	inspectWaitMS = 30000
	// heldEventLimit bounds the events buffered for a session before a
	// subscriber attaches or while a prompt submission is being acknowledged.
	heldEventLimit = 4096
	// stderrLines is how many of the child's last stderr lines are kept as the
	// exit cause.
	stderrLines = 200
)

// rpcReply is one answer to a client request: a result or a server-refused
// failure, never both.
type rpcReply struct {
	result json.RawMessage
	err    *protocol.Error
}

// client is one poo process and its line-delimited JSON-RPC connection.
type client struct {
	proc   *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser

	stdinMu sync.Mutex

	mu          sync.Mutex
	pending     map[string]chan rpcReply
	asks        map[permissionAskKey]permissionAsk
	subs        map[string][]chan events.Event
	subscribed  map[string]bool
	held        map[string][]events.Event
	holds       map[string]int
	submissions map[string][]events.Event
	observe     func(sessionEvent)

	stderr *rollingBuffer

	stdoutDone  chan struct{}
	stderrDone  chan struct{}
	readersDone chan struct{}
	forcedClose atomic.Bool
	waitDone    chan struct{}
	waitErr     error
	closeOnce   sync.Once
}

type permissionAskKey struct {
	sessionID string
	askID     string
}

// permissionAsk holds the request id an answer must reply to.
type permissionAsk struct {
	id json.RawMessage
}

// credentialEnvNames are the variables a poo child keeps for its own
// subsystems — its inbox feed and its avenor_message entry — and that a
// model-invoked tool must not read. poo removes them from a tool's child
// environment and keeps them in the session's.
var credentialEnvNames = []string{runtime.EnvBrokerURL, runtime.EnvBrokerRunID, runtime.EnvBrokerToken}

// startClient spawns the resolved binary and returns the connected client. The
// command and its args are the recorded launch identity, so the process is
// exactly the one the session owns.
func startClient(ctx context.Context, opts runtime.StartOptions, observe func(sessionEvent)) (*client, error) {
	if opts.Launch.Command == "" {
		return nil, errors.New("no poo executable was resolved for this launch")
	}
	args := LaunchArgs(opts.Launch)
	// The session's profile is the agent the launch resolved, and it belongs
	// in the process arguments: poo serve resolves the settings' own profile
	// at startup, and that resolution loads the manifest directories the
	// default profile's words select — a collision with the manifests this
	// launch adds to the environment when the operator's default directories
	// name the same entries. Naming the profile here makes the startup word
	// the session's own.
	if opts.Agent != "" {
		args = append(args, "--profile", opts.Agent)
	}
	proc := launcher.Command(ctx, opts.LaunchWrapper, opts.Launch.Command, args...)
	proc.Dir = opts.Dir
	// The child receives this launch's identity and none of the parent's.
	// Broker credentials require messaging.
	proc.Env = runtime.LaunchEnv(proc.Environ(), opts.Provenance)
	if opts.MessagingOn {
		peer := runtime.ProvisionPeer(opts)
		if peer != nil {
			paths, err := messagingManifests(peer.URL, peer.RunID, opts.ControlSocket, opts.Delegation, opts.Placements)
			if err != nil {
				return nil, &messagingFailure{reason: fmt.Sprintf("poo messaging manifests: %v", err)}
			}
			proc.Env = append(proc.Env, peer.RunEnv()...)
			proc.Env = append(proc.Env, runtime.EnvPooFeedsPath+"="+paths.feeds, runtime.EnvPooCLIRegistryPath+"="+paths.registry)
			// The trio stays in the child's environment because the feed and
			// the avenor_message entry read it. poo removes these names from
			// the environment a model-invoked tool receives, so a bash command
			// cannot read the run token.
			proc.Env = append(proc.Env, runtime.EnvPooCredentialEnv+"="+strings.Join(credentialEnvNames, string(os.PathListSeparator)))
		}
	}

	stdin, err := proc.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("poo stdin pipe: %w", err)
	}
	// The client owns these read ends, so Wait can reap without closing them.
	stdout, stdoutWrite, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("poo stdout pipe: %w", err)
	}
	stderr, stderrWrite, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		_ = stdoutWrite.Close()
		return nil, fmt.Errorf("poo stderr pipe: %w", err)
	}
	proc.Stdout, proc.Stderr = stdoutWrite, stderrWrite
	err = proc.Start()
	_ = stdoutWrite.Close()
	_ = stderrWrite.Close()
	if err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		_ = stderr.Close()
		return nil, fmt.Errorf("start poo: %w", err)
	}

	c := &client{
		proc:        proc,
		stdin:       stdin,
		stdout:      stdout,
		pending:     map[string]chan rpcReply{},
		asks:        map[permissionAskKey]permissionAsk{},
		subs:        map[string][]chan events.Event{},
		subscribed:  map[string]bool{},
		held:        map[string][]events.Event{},
		holds:       map[string]int{},
		submissions: map[string][]events.Event{},
		stderr:      newRollingBuffer(stderrLines),
		stdoutDone:  make(chan struct{}),
		stderrDone:  make(chan struct{}),
		readersDone: make(chan struct{}),
		waitDone:    make(chan struct{}),
		observe:     observe,
	}
	go c.wait(stderr)
	go c.drainStderr(stderr)
	go c.readLoop()
	return c, nil
}

func (c *client) wait(stderr io.ReadCloser) {
	defer close(c.readersDone)
	err := c.proc.Wait()
	c.mu.Lock()
	c.waitErr = err
	c.mu.Unlock()
	close(c.waitDone)

	timer := time.NewTimer(readDrain)
	defer timer.Stop()
	for stdoutDone, stderrDone := c.stdoutDone, c.stderrDone; stdoutDone != nil || stderrDone != nil; {
		select {
		case <-stdoutDone:
			stdoutDone = nil
		case <-stderrDone:
			stderrDone = nil
		case <-timer.C:
			c.forcedClose.Store(true)
			_ = c.stdout.Close()
			_ = stderr.Close()
			<-c.stdoutDone
			<-c.stderrDone
			return
		}
	}
	_ = c.stdout.Close()
}

func (c *client) pid() int {
	if c.proc != nil && c.proc.Process != nil {
		return c.proc.Process.Pid
	}
	return 0
}

// live reports whether the process has not exited yet: a client whose process
// died cannot serve its session, so the caller falls back to a fresh one.
func (c *client) live() bool {
	select {
	case <-c.waitDone:
		return false
	default:
		return true
	}
}

// initialize performs the handshake and checks the agreed protocol version.
func (c *client) initialize(ctx context.Context, versions []int) (protocol.InitializeResult, error) {
	params := protocol.InitializeParams{
		ProtocolVersions: versions,
		Client: protocol.Client{
			Name:    "avenor",
			Version: "1",
			// poo asks only a client that declared this capability, so it is
			// what makes permission/ask reach the relay.
			Capabilities: protocol.ClientCapabilities{
				PermissionAnswers: true,
			},
		},
	}
	raw, rpcErr, err := c.callOpening(ctx, protocol.MethodInitialize, params)
	if err != nil {
		return protocol.InitializeResult{}, err
	}
	if rpcErr != nil {
		return protocol.InitializeResult{}, handshakeError(rpcErr)
	}
	var result protocol.InitializeResult
	if err := json.Unmarshal(raw, &result); err != nil {
		return protocol.InitializeResult{}, fmt.Errorf("decode poo/initialize result: %w", err)
	}
	if !containsVersion(versions, result.ProtocolVersion) {
		return protocol.InitializeResult{}, fmt.Errorf("poo agreed on protocol version %d, which this client does not speak (it offered %v)", result.ProtocolVersion, versions)
	}
	return result, nil
}

// handshakeError names a refused handshake the way the operator has to read it:
// a version the binary does not speak is not an unknown method.
func handshakeError(rpcErr *protocol.Error) error {
	if dataCode(rpcErr) == protocol.DataProtocolVersionUnsupported {
		return fmt.Errorf("poo supports no protocol version this client speaks (%s): %s", protocol.DataProtocolVersionUnsupported, rpcErr.Message)
	}
	return rpcError(protocol.MethodInitialize, rpcErr)
}

func containsVersion(versions []int, want int) bool {
	for _, version := range versions {
		if version == want {
			return true
		}
	}
	return false
}

// createSession opens a logged session, or an ephemeral one when the caller
// asked for it.
func (c *client) createSession(ctx context.Context, params protocol.CreateParams) (protocol.SessionInfo, error) {
	raw, rpcErr, err := c.callOpening(ctx, protocol.MethodSessionCreate, params)
	if err != nil {
		return protocol.SessionInfo{}, err
	}
	if rpcErr != nil {
		return protocol.SessionInfo{}, &refusedError{method: protocol.MethodSessionCreate, rpc: rpcErr}
	}
	var info protocol.SessionInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		return protocol.SessionInfo{}, fmt.Errorf("decode session/create result: %w", err)
	}
	if info.SessionID == "" {
		return protocol.SessionInfo{}, errors.New("session/create returned no session id")
	}
	return info, nil
}

// loadSession opens a session the store already holds. The session id is the
// whole request: poo reads the records from the settings file's session
// directory, which is where a logged session wrote them.
func (c *client) loadSession(ctx context.Context, params protocol.LoadParams) (protocol.SessionInfo, error) {
	raw, rpcErr, err := c.callOpening(ctx, protocol.MethodSessionLoad, params)
	if err != nil {
		return protocol.SessionInfo{}, err
	}
	if rpcErr != nil {
		return protocol.SessionInfo{}, &refusedError{method: protocol.MethodSessionLoad, rpc: rpcErr}
	}
	var info protocol.SessionInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		return protocol.SessionInfo{}, fmt.Errorf("decode session/load result: %w", err)
	}
	if info.SessionID == "" {
		return protocol.SessionInfo{}, errors.New("session/load returned no session id")
	}
	return info, nil
}

func (c *client) setThinking(ctx context.Context, sessionID, level string) error {
	method := protocol.MethodSessionConfigure
	raw, rpcErr, err := c.call(ctx, method, protocol.ConfigureParams{SessionID: sessionID, Reasoning: level})
	if err == nil {
		err = rpcError(method, rpcErr)
	}
	if err != nil {
		return fmt.Errorf("poo thinking %q: %w", level, err)
	}
	var result protocol.ConfigureResult
	if err := json.Unmarshal(raw, &result); err != nil {
		return fmt.Errorf("decode poo %s result: %w", method, err)
	}
	if result.Reasoning != level {
		return fmt.Errorf("poo %s returned reasoning %q, requested %q", method, result.Reasoning, level)
	}
	return nil
}

type unansweredError struct {
	method string
	cause  string
}

func (e *unansweredError) Error() string {
	return fmt.Sprintf("poo exited before answering %s: %s", e.method, e.cause)
}

// callOpening drains the process on EOF before callers wrap its diagnostic.
// An opening call has no live session to preserve.
func (c *client) callOpening(ctx context.Context, method string, params any) (json.RawMessage, *protocol.Error, error) {
	raw, rpcErr, err := c.call(ctx, method, params)
	var unanswered *unansweredError
	if errors.As(err, &unanswered) {
		_ = c.shutdown()
		err = &unansweredError{method: method, cause: c.exitCause()}
	}
	return raw, rpcErr, err
}

// call sends one request and waits for its answer.
func (c *client) call(ctx context.Context, method string, params any) (json.RawMessage, *protocol.Error, error) {
	id := newRequestID()
	request := struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      string          `json:"id"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params,omitempty"`
	}{
		JSONRPC: "2.0",
		ID:      id,
		Method:  method,
	}
	if params != nil {
		encoded, err := json.Marshal(params)
		if err != nil {
			return nil, nil, fmt.Errorf("encode %s params: %w", method, err)
		}
		request.Params = encoded
	}
	line, err := json.Marshal(request)
	if err != nil {
		return nil, nil, fmt.Errorf("encode %s request: %w", method, err)
	}

	// A response echoes the id as JSON, so the pending table is keyed by the
	// encoded form rather than the bare string.
	key := string(mustMarshal(id))

	reply := make(chan rpcReply, 1)
	c.mu.Lock()
	if c.pending == nil {
		c.mu.Unlock()
		return nil, nil, errors.New("poo client is closed")
	}
	c.pending[key] = reply
	c.mu.Unlock()

	if err := c.writeLine(append(line, '\n')); err != nil {
		c.forget(key)
		return nil, nil, fmt.Errorf("send %s: %w", method, err)
	}

	select {
	case answer := <-reply:
		return answer.result, answer.err, nil
	case <-ctx.Done():
		c.forget(key)
		return nil, nil, ctx.Err()
	case <-c.stdoutDone:
		// The reader dispatches a final line before it reports EOF, so an
		// answer that arrived just before the exit is already queued.
		select {
		case answer := <-reply:
			return answer.result, answer.err, nil
		default:
		}
		c.forget(key)
		return nil, nil, &unansweredError{method: method, cause: c.exitCause()}
	}
}

func (c *client) forget(key string) {
	c.mu.Lock()
	delete(c.pending, key)
	c.mu.Unlock()
}

func (c *client) writeLine(line []byte) error {
	c.stdinMu.Lock()
	defer c.stdinMu.Unlock()
	_, err := c.stdin.Write(line)
	return err
}

// closeSession asks the backend to close one session. The answer is bounded:
// poo's own teardown path can spend its record budget before replying.
func (c *client) closeSession(sessionID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), closeAnswerTimeout)
	defer cancel()
	_, rpcErr, err := c.call(ctx, protocol.MethodSessionClose, protocol.CloseParams{SessionID: sessionID})
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("session/close did not answer within %s", closeAnswerTimeout)
		}
		return err
	}
	if rpcErr == nil {
		return nil
	}
	switch dataCode(rpcErr) {
	case protocol.DataSessionNotFound, protocol.DataSessionClosed:
		// Closing a session that is already gone is not a failure.
		return nil
	default:
		return fmt.Errorf("session/close: %s", describeRefusal(rpcErr))
	}
}

// shutdown closes stdin and reaps the process: exitGrace for a clean exit, then
// SIGTERM, then SIGKILL killGrace later.
func (c *client) shutdown() error {
	c.closeOnce.Do(func() {
		_ = c.stdin.Close()
		if !c.waitForExit(exitGrace) {
			if c.proc.Process != nil {
				_ = c.proc.Process.Signal(syscall.SIGTERM)
			}
			if !c.waitForExit(killGrace) {
				if c.proc.Process != nil {
					_ = c.proc.Process.Kill()
				}
				<-c.waitDone
			}
		}
		<-c.readersDone
		c.mu.Lock()
		c.pending = nil
		c.subs = nil
		c.held = nil
		c.asks = nil
		c.mu.Unlock()
	})
	return nil
}

func (c *client) waitForExit(timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-c.waitDone:
		return true
	case <-timer.C:
		return false
	}
}

// exitCause is the process's own last word: the stderr tail it printed before
// it went away, or the exit status when it printed nothing.
func (c *client) exitCause() string {
	if tail := strings.TrimSpace(c.stderr.String()); tail != "" {
		return tail
	}
	c.mu.Lock()
	err := c.waitErr
	c.mu.Unlock()
	if err != nil {
		return err.Error()
	}
	return "the process exited"
}

func (c *client) readLoop() {
	defer close(c.stdoutDone)
	scanner := bufio.NewScanner(c.stdout)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		c.dispatchLine(line)
	}
	if err := scanner.Err(); err != nil && !(c.forcedClose.Load() && errors.Is(err, os.ErrClosed)) {
		c.stderr.Append(fmt.Sprintf("read loop error: %v", err))
	}
}

// envelope is any line the server may send: a response, a notification or a
// server-initiated request. The method decides which.
type envelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *protocol.Error `json:"error,omitempty"`
}

func (c *client) dispatchLine(line []byte) {
	var msg envelope
	if err := json.Unmarshal(line, &msg); err != nil {
		c.stderr.Append(fmt.Sprintf("dropped malformed JSON line: %v", err))
		return
	}
	if msg.Method != "" {
		if hasID(msg.ID) {
			c.routeServerRequest(msg)
			return
		}
		c.routeNotification(msg)
		return
	}
	if !hasID(msg.ID) {
		c.stderr.Append("dropped a response with no id")
		return
	}
	c.mu.Lock()
	reply, ok := c.pending[string(msg.ID)]
	delete(c.pending, string(msg.ID))
	c.mu.Unlock()
	if !ok {
		return
	}
	reply <- rpcReply{result: msg.Result, err: msg.Error}
}

func hasID(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

func (c *client) routeNotification(msg envelope) {
	if msg.Method != protocol.MethodEvent {
		return
	}
	ev, err := decodeSessionEvent(msg.Params)
	if err != nil {
		c.stderr.Append(fmt.Sprintf("dropped a malformed event: %v", err))
		return
	}
	if ev.Type == "permission.answered" {
		// poo resolved the ask itself, by an answer or by its own chain
		// timeout, so a late answer has nothing left to reply to.
		c.mu.Lock()
		delete(c.asks, permissionAskKey{sessionID: ev.SessionID, askID: stringField(ev.Fields, "ask_id")})
		c.mu.Unlock()
	}
	for _, translated := range translateEvent(ev) {
		c.deliver(translated)
	}
	if c.observe != nil {
		c.observe(ev)
	}
}

// decodeSessionEvent reads the event notification's flat params object: the
// envelope fields come out, and the rest stays the event's own data.
func decodeSessionEvent(raw json.RawMessage) (sessionEvent, error) {
	var flat map[string]any
	if err := json.Unmarshal(raw, &flat); err != nil {
		return sessionEvent{}, err
	}
	ev := sessionEvent{SessionID: stringField(flat, "session_id")}
	if ev.SessionID == "" {
		return sessionEvent{}, errors.New("event has no session id")
	}
	if value, ok := events.Int64(flat["seq"]); ok {
		ev.Seq = value
	}
	ev.Type, _ = flat["type"].(string)
	delete(flat, "session_id")
	delete(flat, "seq")
	delete(flat, "type")
	delete(flat, "at")
	ev.Fields = flat
	if ev.Type == "run.settled" {
		// The finish result's digits are the terminal record's payload, and
		// the flat decode has already rounded them to float64.
		ev.SettleResult = settleResultBytes(raw)
	}
	return ev, nil
}

// routeServerRequest turns poo's permission ask into the backend's
// permission.request event and keeps the request id the answer replies to.
func (c *client) routeServerRequest(msg envelope) {
	if msg.Method != protocol.MethodPermissionAsk {
		c.stderr.Append(fmt.Sprintf("ignored unknown server request %q", msg.Method))
		return
	}
	var params protocol.AskParams
	if err := json.Unmarshal(msg.Params, &params); err != nil {
		c.stderr.Append(fmt.Sprintf("dropped a malformed permission ask: %v", err))
		return
	}
	if params.AskID == "" || params.SessionID == "" {
		c.stderr.Append("dropped a permission ask without an id or session")
		return
	}
	c.mu.Lock()
	if c.asks == nil {
		// The client has shut down: nothing can answer the ask.
		c.mu.Unlock()
		return
	}
	c.asks[permissionAskKey{sessionID: params.SessionID, askID: params.AskID}] = permissionAsk{id: append(json.RawMessage(nil), msg.ID...)}
	c.mu.Unlock()
	c.deliver(permissionRequestEvent(params))
}

// permissionRequestEvent is the backend's permission.request for one ask: the
// ask id is the request id an answer names, and the ask's summary is the
// question a resolver shows.
func permissionRequestEvent(params protocol.AskParams) events.Event {
	return events.Event{
		Event:     "permission.request",
		SessionID: params.SessionID,
		Fields: map[string]any{
			"request_id":  params.AskID,
			"kind":        "confirm",
			"question":    params.Summary,
			"description": params.Summary,
			"tool":        params.Tool,
			"options": []any{
				map[string]any{"optionId": "allow", "kind": "allow"},
				map[string]any{"optionId": "deny", "kind": "reject"},
			},
		},
	}
}

// answerPermission replies to the ask poo is waiting on, carrying the
// resolver's message so the model reads it in the decided call's result. The
// ask leaves the table before the reply is written, so a second answer for it
// is refused instead of written twice.
func (c *client) answerPermission(sessionID, requestID string, response runtime.PermissionResponse) error {
	c.mu.Lock()
	key := permissionAskKey{sessionID: sessionID, askID: requestID}
	ask, pending := c.asks[key]
	if pending {
		delete(c.asks, key)
	}
	c.mu.Unlock()
	if !pending {
		return fmt.Errorf("permission ask %q is not pending for session %q", requestID, sessionID)
	}
	decision := protocol.DecisionDeny
	if response.Allow {
		decision = protocol.DecisionAllow
	}
	// The resolver's message goes on as it is: poo applies its own bound to
	// what the model reads.
	line, err := json.Marshal(struct {
		JSONRPC string             `json:"jsonrpc"`
		ID      json.RawMessage    `json:"id"`
		Result  protocol.AskResult `json:"result"`
	}{"2.0", ask.id, protocol.AskResult{Decision: decision, Message: response.Message}})
	if err != nil {
		return err
	}
	if err := c.writeLine(append(line, '\n')); err != nil {
		return fmt.Errorf("answer permission ask %q: %w", requestID, err)
	}
	return nil
}

// deliver fans an event out to the session's subscribers. It holds events
// until the first subscriber attaches or the prompt's acceptance is recorded;
// events between subscriptions belong to an unattended run and are not replayed,
// except permission requests and their answers.
func (c *client) deliver(ev events.Event) {
	c.mu.Lock()
	if c.subs == nil {
		c.mu.Unlock()
		return
	}
	// A session's first events are emitted before the create response that
	// names it, and a subscriber attaches only after Start returns: both are
	// held here and flushed when someone is listening.
	if c.holds[ev.SessionID] > 0 || len(c.subs[ev.SessionID]) == 0 {
		if c.holds[ev.SessionID] > 0 || !c.subscribed[ev.SessionID] || ev.Event == "permission.request" || ev.Event == "avenor.permission.answered" {
			c.held[ev.SessionID] = appendBounded(c.held[ev.SessionID], ev)
		}
		c.mu.Unlock()
		return
	}
	subs := append([]chan events.Event(nil), c.subs[ev.SessionID]...)
	c.mu.Unlock()
	publish(subs, ev, c)
}

func appendBounded(buffer []events.Event, ev events.Event) []events.Event {
	if len(buffer) >= heldEventLimit {
		return append(buffer[1:], ev)
	}
	return append(buffer, ev)
}

func publish(subs []chan events.Event, ev events.Event, c *client) {
	for _, ch := range subs {
		if !trySend(ch, ev) {
			c.stderr.Append(fmt.Sprintf("dropped event %q for session %q: subscriber buffer full", ev.Event, ev.SessionID))
		}
	}
}

func trySend(ch chan events.Event, ev events.Event) (sent bool) {
	defer func() { recover() }()
	select {
	case ch <- ev:
		return true
	default:
		return false
	}
}

func (c *client) subscribe(sessionID string, ch chan events.Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.subs == nil {
		return
	}
	c.subs[sessionID] = append(c.subs[sessionID], ch)
	if c.subscribed == nil {
		c.subscribed = make(map[string]bool)
	}
	c.subscribed[sessionID] = true
	// The events held before this subscriber attached are published before the
	// lock is released: a concurrent deliver that sees the subscriber therefore
	// publishes a newer event after the held ones, never ahead of them.
	c.flushHeldLocked(sessionID)
}

// flushHeldLocked publishes everything held for a session to its subscribers.
// It runs under the client's lock and uses publish, so a drop is logged rather
// than silently swallowed. The caller does not hold pending events for the
// session; a release that does publishes those first.
func (c *client) flushHeldLocked(sessionID string) {
	held := c.held[sessionID]
	delete(c.held, sessionID)
	subs := c.subs[sessionID]
	for _, ev := range held {
		publish(subs, ev, c)
	}
}

func (c *client) unsubscribe(sessionID string, ch chan events.Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	chans := c.subs[sessionID]
	for i, sub := range chans {
		if sub != ch {
			continue
		}
		c.subs[sessionID] = append(chans[:i], chans[i+1:]...)
		return
	}
}

// pauseEvents holds a session's events until the returned release runs. It lets
// a prompt's acceptance be published ahead of anything the backend emitted
// before it answered.
func (c *client) pauseEvents(sessionID string) func(*events.Event) {
	c.mu.Lock()
	c.holds[sessionID]++
	c.mu.Unlock()

	var once sync.Once
	return func(submitted *events.Event) {
		once.Do(func() {
			c.mu.Lock()
			if submitted != nil {
				c.submissions[sessionID] = append(c.submissions[sessionID], *submitted)
			}
			c.holds[sessionID]--
			if c.holds[sessionID] > 0 {
				c.mu.Unlock()
				return
			}
			delete(c.holds, sessionID)
			submissions := c.submissions[sessionID]
			delete(c.submissions, sessionID)
			subs := c.subs[sessionID]
			if len(subs) == 0 {
				// Nobody is listening yet, so publishing would drop both
				// lists: keep the submitted events ahead of the held ones in
				// the hold buffer, where the next subscriber's flush reads
				// them in order.
				held := c.held[sessionID]
				delete(c.held, sessionID)
				c.held[sessionID] = append(submissions, held...)
				c.mu.Unlock()
				return
			}
			// Both lists are published before the lock is released, so no
			// concurrent deliver slips a newer event in front of them.
			for _, ev := range submissions {
				publish(subs, ev, c)
			}
			c.flushHeldLocked(sessionID)
			c.mu.Unlock()
		})
	}
}

func (c *client) drainStderr(r io.ReadCloser) {
	defer close(c.stderrDone)
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		c.stderr.Append(scanner.Text())
	}
	if err := scanner.Err(); err != nil && !(c.forcedClose.Load() && errors.Is(err, os.ErrClosed)) {
		c.stderr.Append(fmt.Sprintf("stderr drain error: %v", err))
	}
	_ = r.Close()
}

// refusedError is the server's refusal of one request, kept typed so a caller
// can branch on the data code while the message stays readable.
type refusedError struct {
	method string
	rpc    *protocol.Error
}

func (e *refusedError) Error() string {
	return e.method + ": " + describeRefusal(e.rpc)
}

// refusedCode returns the data code a refusal carries, or "".
func refusedCode(err error) string {
	var refused *refusedError
	if errors.As(err, &refused) {
		return dataCode(refused.rpc)
	}
	return ""
}

func stringField(fields map[string]any, key string) string {
	value, _ := fields[key].(string)
	return value
}

// dataCode returns the machine-readable code an rpc error carries.
func dataCode(rpcErr *protocol.Error) string {
	if rpcErr == nil || rpcErr.Data == nil {
		return ""
	}
	return rpcErr.Data.Code
}

func rpcError(method string, rpcErr *protocol.Error) error {
	if rpcErr == nil {
		return nil
	}
	return fmt.Errorf("%s: %s", method, describeRefusal(rpcErr))
}

// describeRefusal renders a server refusal with the code a caller branches on
// and the server's own text.
func describeRefusal(rpcErr *protocol.Error) string {
	if rpcErr == nil {
		return ""
	}
	code := dataCode(rpcErr)
	switch {
	case code != "" && rpcErr.Message != "":
		return fmt.Sprintf("%s: %s", code, rpcErr.Message)
	case code != "":
		return code
	default:
		return rpcErr.Message
	}
}

// isRefusal reports whether an rpc error carries one of the codes.
func isRefusal(rpcErr *protocol.Error, codes ...string) bool {
	code := dataCode(rpcErr)
	for _, want := range codes {
		if code == want {
			return true
		}
	}
	return false
}

// rollingBuffer keeps the child's most recent stderr lines.
type rollingBuffer struct {
	mu    sync.Mutex
	lines []string
	cap   int
}

func newRollingBuffer(capacity int) *rollingBuffer {
	return &rollingBuffer{cap: capacity}
}

func (b *rollingBuffer) Append(line string) {
	b.mu.Lock()
	b.lines = append(b.lines, line)
	if len(b.lines) > b.cap {
		b.lines = b.lines[len(b.lines)-b.cap:]
	}
	b.mu.Unlock()
}

func (b *rollingBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Join(b.lines, "\n")
}

// mustMarshal encodes a value whose shape cannot fail (a string), so a request
// id can be keyed by exactly what the server echoes.
func mustMarshal(value any) []byte {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil
	}
	return encoded
}

var requestIDCounter int64

func newRequestID() string {
	return fmt.Sprintf("avenor-%d-%d", time.Now().UnixNano(), atomic.AddInt64(&requestIDCounter, 1))
}
