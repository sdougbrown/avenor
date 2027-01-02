package acp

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
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runtime/launcher"
)

// exitCauseWait bounds how long a failed write waits for the read loop to end.
const exitCauseWait = 2 * time.Second

type ClientConfig struct {
	Bin  string
	Args []string
	// Wrapper is an opaque argv prefix placed in front of Bin when non-empty.
	// Avenor does not interpret it; the wrapper becomes the direct child and
	// owns the backend process tree.
	Wrapper              []string
	Dir                  string
	SetCmdDir            bool
	Env                  map[string]string
	AutoAnswerPermission bool
	// Provenance is the informational launch identity exported to the child.
	// Inherited identity is scrubbed from the combined environment before it
	// is added.
	Provenance *runtime.LaunchProvenance
}

type Client struct {
	cmd                  *exec.Cmd
	cancelWrapper        context.CancelFunc
	stdin                io.WriteCloser
	stdout               io.ReadCloser
	stderr               bytes.Buffer
	dir                  string
	autoAnswerPermission bool
	events               chan events.Event
	stopEvents           chan struct{}
	stopEventsOnce       sync.Once
	reqWG                sync.WaitGroup
	done                 chan struct{}
	readErr              error
	nextID               atomic.Uint64
	sendMu               sync.Mutex
	pendingMu            sync.Mutex
	pending              map[string]chan rpcEnvelope
	permissionMu         sync.Mutex
	permissions          map[string]rpcEnvelope
	// sessions tracks the sessions this client opened, so dispatch can
	// attribute session updates to the session they name.
	sessions sync.Map
	pid      int
}

func NewClient(ctx context.Context, cfg ClientConfig) (*Client, error) {
	dir := cfg.Dir
	if dir == "" {
		dir = "."
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}

	args := make([]string, len(cfg.Args))
	copy(args, cfg.Args)
	var cancelWrapper context.CancelFunc
	started := false
	if len(cfg.Wrapper) != 0 {
		ctx, cancelWrapper = context.WithCancel(ctx)
		defer func() {
			if !started {
				cancelWrapper()
			}
		}()
	}
	cmd := launcher.Command(ctx, cfg.Wrapper, cfg.Bin, args...)
	if cfg.SetCmdDir {
		cmd.Dir = absDir
	}
	cmd.Env = runtime.LaunchEnv(mergeEnviron(os.Environ(), cfg.Env), cfg.Provenance)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	var stdout io.ReadCloser
	var wrapperStdout, wrapperWriter *os.File
	if cancelWrapper == nil {
		stdout, err = cmd.StdoutPipe()
	} else {
		signalWrapper := cmd.Cancel
		cmd.Cancel = func() error {
			signalErr := signalWrapper()
			_ = stdin.Close()
			return signalErr
		}
		// Keep the read end available for a shutdown deadline if a
		// descendant keeps stdout open after the wrapper exits.
		wrapperStdout, wrapperWriter, err = os.Pipe()
		stdout, cmd.Stdout = wrapperStdout, wrapperWriter
	}
	if err != nil {
		_ = stdin.Close()
		return nil, err
	}

	client := &Client{
		cmd:                  cmd,
		cancelWrapper:        cancelWrapper,
		stdin:                stdin,
		stdout:               stdout,
		dir:                  absDir,
		events:               make(chan events.Event, 128),
		stopEvents:           make(chan struct{}),
		done:                 make(chan struct{}),
		pending:              map[string]chan rpcEnvelope{},
		permissions:          map[string]rpcEnvelope{},
		autoAnswerPermission: cfg.AutoAnswerPermission,
	}
	cmd.Stderr = &client.stderr

	err = cmd.Start()
	if wrapperWriter != nil {
		_ = wrapperWriter.Close()
	}
	if err != nil {
		_ = stdout.Close()
		return nil, err
	}
	started = true
	client.pid = cmd.Process.Pid
	if wrapperStdout == nil {
		go client.readLoop(nil)
	} else {
		stopShutdown := context.AfterFunc(ctx, func() {
			_ = wrapperStdout.SetReadDeadline(time.Now().Add(cmd.WaitDelay))
			client.closeStopEvents()
		})
		go client.readLoop(func() {
			stopShutdown()
			_ = wrapperStdout.Close()
		})
	}

	return client, nil
}

func (c *Client) PID() int {
	return c.pid
}

// ended reports whether the client's process has ended.
func (c *Client) ended() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

func (c *Client) Events() <-chan events.Event {
	return c.events
}

func (c *Client) closeStopEvents() {
	if c.stopEvents != nil {
		c.stopEventsOnce.Do(func() {
			close(c.stopEvents)
		})
	}
}

func (c *Client) Close() error {
	c.closeStopEvents()
	if c.cancelWrapper != nil {
		c.cancelWrapper()
		<-c.done
		return c.readErr
	}
	if c.stdin != nil {
		_ = c.stdin.Close()
	}
	if c.cmd != nil && c.cmd.Process != nil {
		_ = runtime.SignalTerminate(c.cmd.Process)
	}

	select {
	case <-c.done:
	case <-time.After(2 * time.Second):
		if c.cmd != nil && c.cmd.Process != nil {
			_ = c.cmd.Process.Kill()
		}
		<-c.done
	}

	return c.readErr
}

func (c *Client) Initialize(ctx context.Context) (json.RawMessage, error) {
	return c.request(ctx, "initialize", map[string]any{
		"protocolVersion": 1,
		"clientCapabilities": map[string]any{
			"fs": map[string]any{
				"readTextFile":  false,
				"writeTextFile": false,
			},
			"terminal": false,
		},
		"clientInfo": map[string]any{
			"name":    "avenor",
			"version": "0.0.1",
		},
	})
}

func (c *Client) Authenticate(ctx context.Context, methodID string) error {
	_, err := c.request(ctx, "authenticate", map[string]any{
		"methodId": methodID,
	})
	return err
}

func (c *Client) request(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := strconv.FormatUint(c.nextID.Add(1), 10)
	response := make(chan rpcEnvelope, 1)

	c.pendingMu.Lock()
	c.pending[id] = response
	c.pendingMu.Unlock()
	defer func() {
		c.pendingMu.Lock()
		delete(c.pending, id)
		c.pendingMu.Unlock()
	}()

	if err := c.write(rpcEnvelope{
		JSONRPC: "2.0",
		ID:      json.RawMessage(id),
		Method:  method,
		Params:  mustRaw(params),
	}); err != nil {
		return nil, c.exitCause(ctx, err)
	}

	select {
	case msg := <-response:
		if msg.Error != nil {
			return nil, fmt.Errorf("json-rpc %s failed: %s (%d)", method, msg.Error.Message, msg.Error.Code)
		}
		return msg.Result, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.done:
		if c.readErr != nil {
			return nil, c.readErr
		}
		return nil, errors.New("acp client exited")
	}
}

// exitCause returns the read loop's error in place of a failed write's. A write
// usually fails because the process ended or the read loop stopped it, and only
// the read loop knows why. The wait is bounded because a process can close its
// stdin and keep running.
func (c *Client) exitCause(ctx context.Context, writeErr error) error {
	select {
	case <-c.done:
		if c.readErr != nil {
			return c.readErr
		}
	case <-ctx.Done():
	case <-time.After(exitCauseWait):
	}
	return writeErr
}

func (c *Client) notify(method string, params any) error {
	return c.write(rpcEnvelope{
		JSONRPC: "2.0",
		Method:  method,
		Params:  mustRaw(params),
	})
}

func (c *Client) write(msg rpcEnvelope) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	data = append(data, '\n')

	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	_, err = c.stdin.Write(data)
	return err
}

func (c *Client) readLoop(cleanup func()) {
	defer func() {
		c.closeStopEvents()
		c.reqWG.Wait()
		if cleanup != nil {
			cleanup()
		}
		close(c.events)
		close(c.done)
	}()

	reader := bufio.NewReader(c.stdout)
	for {
		data, err := readFrame(reader)
		if err != nil {
			waitErr := c.stopAndWait()
			ended := errors.Is(err, io.EOF) || (c.cancelWrapper != nil && errors.Is(err, os.ErrDeadlineExceeded))
			if !ended {
				c.readErr = fmt.Errorf("read acp client: %w%s", err, c.stderrSuffix())
			} else if waitErr != nil {
				c.readErr = fmt.Errorf("acp client exited: %w%s", waitErr, c.stderrSuffix())
			}
			return
		}

		var msg rpcEnvelope
		if err := json.Unmarshal(data, &msg); err != nil {
			_ = c.stopAndWait()
			c.readErr = fmt.Errorf("decode acp frame: %w (stdout %q%s)", err, framePreview(data), c.stderrSuffix())
			return
		}
		c.dispatch(msg)
	}
}

func (c *Client) dispatch(msg rpcEnvelope) {
	if len(msg.ID) > 0 && msg.Method == "" {
		id := string(msg.ID)
		c.pendingMu.Lock()
		ch := c.pending[id]
		c.pendingMu.Unlock()
		if ch != nil {
			var stop <-chan struct{}
			if c.cancelWrapper != nil {
				stop = c.stopEvents
			}
			select {
			case ch <- msg:
			case <-stop:
			}
		}
		return
	}

	if len(msg.ID) > 0 && msg.Method != "" {
		c.reqWG.Add(1)
		go func() {
			defer c.reqWG.Done()
			c.handleRequest(msg)
		}()
		return
	}

	if msg.Method != "session/update" {
		return
	}

	var payload struct {
		SessionID string         `json:"sessionId"`
		Update    map[string]any `json:"update"`
	}
	if err := json.Unmarshal(msg.Params, &payload); err != nil {
		return
	}
	event, err := mapSessionUpdate(payload.SessionID, payload.Update)
	if err != nil {
		return
	}
	if event.Event == "agent.message_chunk" {
		if s, ok := c.sessions.Load(payload.SessionID); ok {
			s.(*Session).chunks.Add(1)
		}
	}
	select {
	case c.events <- event:
	case <-c.stopEvents:
	}
}

func (c *Client) handleRequest(msg rpcEnvelope) {
	switch msg.Method {
	case "session/request_permission":
		requestID := rpcIDString(msg.ID)
		if !c.autoAnswerPermission {
			c.permissionMu.Lock()
			c.permissions[requestID] = msg
			c.permissionMu.Unlock()
		}
		select {
		case c.events <- mapPermissionRequestWithID(msg.Params, requestID):
		case <-c.stopEvents:
		}
		if c.autoAnswerPermission {
			_ = c.write(rpcEnvelope{
				JSONRPC: "2.0",
				ID:      msg.ID,
				Result:  mustRaw(defaultPermissionResponse(msg.Params)),
			})
		}
	default:
		_ = c.write(rpcEnvelope{
			JSONRPC: "2.0",
			ID:      msg.ID,
			Error: &rpcError{
				Code:    -32601,
				Message: "method not implemented by avenor",
			},
		})
	}
}

func (c *Client) answerPermission(requestID string, result any) error {
	c.permissionMu.Lock()
	msg, ok := c.permissions[requestID]
	if ok {
		delete(c.permissions, requestID)
	}
	c.permissionMu.Unlock()
	if !ok {
		return fmt.Errorf("permission request %q not found", requestID)
	}

	return c.write(rpcEnvelope{
		JSONRPC: "2.0",
		ID:      msg.ID,
		Result:  mustRaw(result),
	})
}

func (c *Client) stderrSuffix() string {
	if c.stderr.Len() == 0 {
		return ""
	}
	return ": " + c.stderr.String()
}

// stopAndWait reaps the process after the stream ends or encounters a protocol error.
// The launcher owns escalation for wrappers, even if their stdout closes during cleanup.
func (c *Client) stopAndWait() error {
	if c.cancelWrapper != nil {
		c.cancelWrapper()
		// A protocol error stops parsing, but a wrapper may still write output
		// while it cleans up. The cancellation deadline bounds this drain.
		_, _ = io.Copy(io.Discard, c.stdout)
		err := c.cmd.Wait()
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}
	if c.cmd != nil && c.cmd.Process != nil {
		_ = c.cmd.Process.Kill()
	}
	return c.cmd.Wait()
}

// framePreview bounds a non-JSON frame for an error message: its first line,
// at most 200 bytes, so a runaway backend cannot flood the error.
func framePreview(data []byte) string {
	line := data
	if idx := bytes.IndexByte(line, '\n'); idx >= 0 {
		line = line[:idx]
	}
	const max = 200
	if len(line) > max {
		line = line[:max]
	}
	return string(line)
}

func readFrame(reader *bufio.Reader) ([]byte, error) {
	line, err := reader.ReadBytes('\n')
	if err != nil {
		return nil, err
	}

	trimmed := bytes.TrimSpace(line)
	if bytes.HasPrefix(trimmed, []byte("Content-Length:")) || bytes.HasPrefix(trimmed, []byte("content-length:")) {
		length, err := parseContentLength(trimmed)
		if err != nil {
			return nil, err
		}
		for {
			header, err := reader.ReadBytes('\n')
			if err != nil {
				return nil, err
			}
			if len(bytes.TrimSpace(header)) == 0 {
				break
			}
		}
		body := make([]byte, length)
		_, err = io.ReadFull(reader, body)
		return body, err
	}

	if len(trimmed) == 0 {
		return readFrame(reader)
	}
	return trimmed, nil
}

// mergeEnviron returns a copy of base with overrides applied. Keys present in
// overrides replace existing entries in base in-place (preserving their
// original order); new keys are appended. This prevents duplicate env vars
// where the caller-provided value must win (e.g. OPENCODE_CONFIG).
func mergeEnviron(base []string, overrides map[string]string) []string {
	if len(overrides) == 0 {
		return base
	}
	out := make([]string, len(base))
	copy(out, base)
	replaced := make(map[string]bool, len(overrides))
	for i, entry := range out {
		if idx := strings.IndexByte(entry, '='); idx > 0 {
			if _, ok := overrides[entry[:idx]]; ok {
				out[i] = entry[:idx] + "=" + overrides[entry[:idx]]
				replaced[entry[:idx]] = true
			}
		}
	}
	for key, value := range overrides {
		if !replaced[key] {
			out = append(out, key+"="+value)
		}
	}
	return out
}

func parseContentLength(header []byte) (int, error) {
	_, value, ok := bytes.Cut(header, []byte(":"))
	if !ok {
		return 0, errors.New("malformed Content-Length header")
	}
	length, err := strconv.Atoi(strings.TrimSpace(string(value)))
	if err != nil || length < 0 {
		return 0, fmt.Errorf("invalid Content-Length %q", value)
	}
	return length, nil
}

func mustRaw(v any) json.RawMessage {
	if v == nil {
		return nil
	}
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return data
}

func rpcIDString(id json.RawMessage) string {
	var value any
	if err := json.Unmarshal(id, &value); err != nil {
		return string(id)
	}
	switch v := value.(type) {
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	default:
		return fmt.Sprint(v)
	}
}

func defaultPermissionResponse(params json.RawMessage) map[string]any {
	var payload struct {
		Options []struct {
			OptionID string `json:"optionId"`
			Kind     string `json:"kind"`
		} `json:"options"`
	}
	_ = json.Unmarshal(params, &payload)

	selected := ""
	for _, opt := range payload.Options {
		if strings.HasPrefix(opt.Kind, "reject") {
			selected = opt.OptionID
			break
		}
	}
	if selected == "" && len(payload.Options) > 0 {
		selected = payload.Options[0].OptionID
	}

	return map[string]any{
		"outcome": map[string]any{
			"outcome":  "selected",
			"optionId": selected,
		},
	}
}
