package control

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/events"
)

// graceConn reads a control socket one line at a time, so a test can see a
// response and an event notification in the order the server wrote them.
type graceConn struct {
	t       *testing.T
	conn    net.Conn
	scanner *bufio.Scanner
}

func newGraceConn(t *testing.T, s *ControlServer) *graceConn {
	t.Helper()
	conn, err := net.Dial("unix", s.path)
	if err != nil {
		t.Fatalf("dial control socket: %v", err)
	}
	return &graceConn{t: t, conn: conn, scanner: bufio.NewScanner(conn)}
}

func (c *graceConn) request(id uint64, method, params string) {
	c.t.Helper()
	req := Request{JSONRPC: "2.0", ID: id, Method: method}
	if params != "" {
		req.Params = json.RawMessage(params)
	}
	line, err := json.Marshal(req)
	if err != nil {
		c.t.Fatalf("encode %s request: %v", method, err)
	}
	if _, err := c.conn.Write(append(line, '\n')); err != nil {
		c.t.Fatalf("write %s request: %v", method, err)
	}
}

// read returns the next line as a response or as an event notification's
// params. Exactly one of the two is non-nil.
func (c *graceConn) read() (resp *Response, event map[string]any, err error) {
	if err := c.conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return nil, nil, err
	}
	if !c.scanner.Scan() {
		if err := c.scanner.Err(); err != nil {
			return nil, nil, err
		}
		return nil, nil, io.EOF
	}
	line := append([]byte(nil), c.scanner.Bytes()...)
	var probe struct {
		Method string `json:"method"`
	}
	if err := json.Unmarshal(line, &probe); err != nil {
		return nil, nil, fmt.Errorf("decode %q: %w", line, err)
	}
	if probe.Method == "event" {
		var note Notification
		if err := json.Unmarshal(line, &note); err != nil {
			return nil, nil, fmt.Errorf("decode event %q: %w", line, err)
		}
		params, _ := note.Params.(map[string]any)
		return nil, params, nil
	}
	var response Response
	if err := json.Unmarshal(line, &response); err != nil {
		return nil, nil, fmt.Errorf("decode response %q: %w", line, err)
	}
	return &response, nil, nil
}

// awaitResponse reads past event notifications until the response to id.
func (c *graceConn) awaitResponse(id uint64) *Response {
	c.t.Helper()
	for {
		resp, _, err := c.read()
		if err != nil {
			c.t.Fatalf("read the response to request %d: %v", id, err)
		}
		if resp == nil {
			continue
		}
		if num, ok := resp.ID.(float64); ok && uint64(num) == id {
			return resp
		}
	}
}

// awaitEvent reads past responses until the named event notification.
func (c *graceConn) awaitEvent(name string) {
	c.t.Helper()
	for {
		_, event, err := c.read()
		if err != nil {
			c.t.Fatalf("read the %q event: %v", name, err)
		}
		if event == nil {
			continue
		}
		if got, _ := event["event"].(string); got == name {
			return
		}
	}
}

// startSettledSubscriber subscribes c to s's single run and settles it, so Stop
// finds a one-shot server holding one subscribed connection.
func startSettledSubscriber(t *testing.T, s *ControlServer, c *graceConn) {
	t.Helper()
	c.request(1, "subscribe", `{"runtime_id":"run_1","replay":true}`)
	if resp := c.awaitResponse(1); resp.Error != nil {
		t.Fatalf("subscribe: %+v", resp.Error)
	}
	s.PublishEvent(events.Event{Event: "session.start", SessionID: "ses_1"})
	s.PublishEvent(events.Event{Event: "session.end", SessionID: "ses_1", Fields: map[string]any{
		"stop_reason": "end_turn",
		"exit_code":   0,
	}})
}

// A client woken by the terminal event still reads the run's outcome on its
// connection. Stop answers that read instead of closing the connection the
// wake-up arrived on.
func TestSettledOneShotStopAnswersStatusOnTheSubscribedConnection(t *testing.T) {
	s, _ := NewTestServer(NewState("run_1", "demo", 0))
	if err := s.Start(testSocketPath(t)); err != nil {
		t.Fatalf("start: %v", err)
	}
	c := newGraceConn(t, s)
	defer c.conn.Close()
	startSettledSubscriber(t, s, c)

	stopped := make(chan error, 1)
	go func() { stopped <- s.Stop() }()

	c.awaitEvent("session.end")
	c.request(2, "status", `{"runtime_id":"run_1"}`)
	resp := c.awaitResponse(2)
	if resp.Error != nil {
		t.Fatalf("status after the terminal event: %+v", resp.Error)
	}
	entry, ok := resp.Result.(map[string]any)
	if !ok {
		t.Fatalf("status result = %#v, want the run entry", resp.Result)
	}
	if entry["status"] != "ended" || entry["stop_reason"] != "end_turn" {
		t.Fatalf("status after the terminal event = %#v, want ended/end_turn", entry)
	}
	if code, _ := entry["exit_code"].(float64); code != 0 {
		t.Fatalf("status exit_code = %v, want 0", entry["exit_code"])
	}

	// The client leaving is what ends the hold, so Stop returns.
	_ = c.conn.Close()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("stop: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return after the subscribed connection disconnected")
	}
}

// A subscriber that never disconnects must not hold Stop open past the grace.
func TestSettledOneShotStopHoldsAConnectionUntilTheGraceDeadline(t *testing.T) {
	s, _ := NewTestServer(NewState("run_1", "demo", 0))
	if err := s.Start(testSocketPath(t)); err != nil {
		t.Fatalf("start: %v", err)
	}
	c := newGraceConn(t, s)
	defer c.conn.Close()
	startSettledSubscriber(t, s, c)

	started := time.Now()
	stopped := make(chan error, 1)
	go func() { stopped <- s.Stop() }()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("stop: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Stop never returned while a subscriber stayed connected")
	}
	elapsed := time.Since(started)
	if elapsed < settledConnGrace/2 {
		t.Fatalf("Stop returned in %v; a settled one-shot server must hold a subscribed connection for about %v", elapsed, settledConnGrace)
	}
	if elapsed > 4*settledConnGrace {
		t.Fatalf("Stop took %v, far past the %v grace", elapsed, settledConnGrace)
	}
}

// The grace exists for subscribers. A settled server with none must stop
// without pausing, even while a client is connected.
func TestSettledOneShotStopWaitsOnlyForSubscribers(t *testing.T) {
	for _, tc := range []struct {
		name    string
		connect bool
	}{
		{name: "no connections"},
		{name: "connected without a subscription", connect: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := NewTestServer(NewState("run_1", "demo", 0))
			if err := s.Start(testSocketPath(t)); err != nil {
				t.Fatalf("start: %v", err)
			}
			if tc.connect {
				c := newGraceConn(t, s)
				defer c.conn.Close()
				// A status round trip proves the server registered the connection,
				// so Stop has a live client it must not wait on.
				c.request(1, "status", "")
				if resp := c.awaitResponse(1); resp.Error != nil {
					t.Fatalf("status: %+v", resp.Error)
				}
			}
			s.PublishEvent(events.Event{Event: "session.start", SessionID: "ses_1"})
			s.PublishEvent(events.Event{Event: "session.end", SessionID: "ses_1", Fields: map[string]any{
				"stop_reason": "end_turn",
				"exit_code":   0,
			}})

			started := time.Now()
			if err := s.Stop(); err != nil {
				t.Fatalf("stop: %v", err)
			}
			if elapsed := time.Since(started); elapsed >= settledConnGrace {
				t.Fatalf("Stop took %v on a settled server with no subscribers; only a subscribed connection earns the %v grace", elapsed, settledConnGrace)
			}
		})
	}
}
