package control

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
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
		return nil, nil, err
	}
	if probe.Method == "event" {
		var note Notification
		if err := json.Unmarshal(line, &note); err != nil {
			return nil, nil, err
		}
		params, _ := note.Params.(map[string]any)
		return nil, params, nil
	}
	var response Response
	if err := json.Unmarshal(line, &response); err != nil {
		return nil, nil, err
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

// settledGrace bounds the settled shutdown to grace for one test.
func settledGrace(t *testing.T, grace time.Duration) {
	t.Helper()
	previous := settledConnGrace
	settledConnGrace = grace
	t.Cleanup(func() { settledConnGrace = previous })
}

// holdAtGrace parks Stop where it waits out the grace and reports that entry, so
// a test acts only once the hold has begun. release lets Stop finish; the
// returned channel is closed exactly once.
func holdAtGrace(t *testing.T) (entered <-chan struct{}, release func()) {
	t.Helper()
	previous := beforeSettledHold
	enteredCh := make(chan struct{})
	releaseCh := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	beforeSettledHold = func() {
		enterOnce.Do(func() { close(enteredCh) })
		<-releaseCh
	}
	release = func() { releaseOnce.Do(func() { close(releaseCh) }) }
	t.Cleanup(func() {
		release()
		beforeSettledHold = previous
	})
	return enteredCh, release
}

// waitFor fails the test when signal does not arrive in time.
func waitFor(t *testing.T, signal <-chan struct{}, limit time.Duration, what string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(limit):
		t.Fatalf("%s did not happen within %v", what, limit)
	}
}

// stopInBackground runs Stop and reports its result. Cleanup releases any hook
// Stop is parked in and joins it, so no hook is restored while Stop can read it.
func stopInBackground(t *testing.T, s *ControlServer, release func()) <-chan error {
	t.Helper()
	stopped := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		stopped <- s.Stop()
	}()
	t.Cleanup(func() {
		release()
		<-done
	})
	return stopped
}

// deadlineClearConn reports when the server lifts this connection's write
// deadline.
type deadlineClearConn struct {
	net.Conn
	cleared chan struct{}
	once    sync.Once
}

func (c *deadlineClearConn) SetWriteDeadline(at time.Time) error {
	err := c.Conn.SetWriteDeadline(at)
	if at.IsZero() {
		c.once.Do(func() { close(c.cleared) })
	}
	return err
}

// subscribePipe subscribes a client over an unbuffered pipe, so a client that
// stops reading stalls the server's next write. wrap adapts the server's end.
func subscribePipe(t *testing.T, s *ControlServer, wrap func(net.Conn) net.Conn) *graceConn {
	t.Helper()
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	c := &connState{server: s, conn: wrap(server)}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	s.mu.Lock()
	s.conns[c] = struct{}{}
	s.mu.Unlock()
	go s.handleConn(c)
	g := &graceConn{t: t, conn: client, scanner: bufio.NewScanner(client)}
	g.request(1, "subscribe", `{"runtime_id":"run_1"}`)
	if resp := g.awaitResponse(1); resp.Error != nil {
		t.Fatalf("subscribe: %+v", resp.Error)
	}
	return g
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

// wantEndedEntry asserts one status result reports the settled run.
func wantEndedEntry(t *testing.T, resp *Response, context string) {
	t.Helper()
	if resp.Error != nil {
		t.Fatalf("%s: %+v", context, resp.Error)
	}
	entry, ok := resp.Result.(map[string]any)
	if !ok {
		t.Fatalf("%s result = %#v, want the run entry", context, resp.Result)
	}
	if entry["status"] != "ended" || entry["stop_reason"] != "end_turn" {
		t.Fatalf("%s = %#v, want ended/end_turn", context, entry)
	}
	if code, _ := entry["exit_code"].(float64); code != 0 {
		t.Fatalf("%s exit_code = %v, want 0", context, entry["exit_code"])
	}
}

// A client woken by the terminal event still reads the run's outcome on its
// connection, and Stop returns once that client leaves rather than waiting out
// the grace it was granted.
func TestSettledOneShotStopAnswersStatusOnTheSubscribedConnection(t *testing.T) {
	grace := 5 * time.Second
	settledGrace(t, grace)
	s, _ := NewTestServer(NewState("run_1", "demo", 0))
	if err := s.Start(testSocketPath(t)); err != nil {
		t.Fatalf("start: %v", err)
	}
	c := newGraceConn(t, s)
	defer c.conn.Close()
	startSettledSubscriber(t, s, c)

	entered, release := holdAtGrace(t)
	stopped := stopInBackground(t, s, release)

	c.awaitEvent("session.end")
	// The read happens while Stop is holding the connection open, not in some
	// window before Stop starts.
	waitFor(t, entered, grace, "entering the hold")
	c.request(2, "status", `{"runtime_id":"run_1"}`)
	wantEndedEntry(t, c.awaitResponse(2), "status during the grace")

	// The client leaving is what ends the hold, so a missed wakeup would show
	// up here as Stop waiting for the whole grace.
	_ = c.conn.Close()
	release()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("stop: %v", err)
		}
	case <-time.After(grace / 2):
		t.Fatalf("Stop did not return after the subscribed connection disconnected, with %v of its %v grace left", grace/2, grace)
	}
}

// A subscriber that never disconnects must not hold Stop open past the grace.
// Socket cleanup that outlasts the grace must not spend it.
func TestSettledOneShotStopHoldsAConnectionUntilTheGraceDeadline(t *testing.T) {
	grace := 200 * time.Millisecond
	settledGrace(t, grace)
	s, _ := NewTestServer(NewState("run_1", "demo", 0))
	if err := s.Start(testSocketPath(t)); err != nil {
		t.Fatalf("start: %v", err)
	}
	c := newGraceConn(t, s)
	defer c.conn.Close()
	startSettledSubscriber(t, s, c)
	c.awaitEvent("session.end")

	var started time.Time
	previous := beforeControlSocketCleanup
	t.Cleanup(func() { beforeControlSocketCleanup = previous })
	beforeControlSocketCleanup = func() {
		<-time.After(2 * grace)
		started = time.Now()
	}
	stopped := stopInBackground(t, s, func() {})
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("stop: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Stop never returned while a subscriber stayed connected")
	}
	elapsed := time.Since(started)
	if elapsed < grace/2 {
		t.Fatalf("Stop returned in %v, before the %v grace a connected subscriber is granted", elapsed, grace)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Stop took %v, far past the %v grace", elapsed, grace)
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
			grace := 2 * time.Second
			settledGrace(t, grace)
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
			if elapsed := time.Since(started); elapsed >= grace {
				t.Fatalf("Stop took %v on a settled server with no subscribers; only a subscribed connection earns the %v grace", elapsed, grace)
			}
		})
	}
}

// A subscriber that never reads its socket must not cost a healthy client its
// own read: the flush deadline comes off each connection as soon as that
// connection has drained, while the stalled one still holds the flush open.
func TestSettledStopKeepsAHealthyClientReadableBesideAStalledSubscriber(t *testing.T) {
	grace := 5 * time.Second
	settledGrace(t, grace)
	s, _ := NewTestServer(NewState("run_1", "demo", 0))
	if err := s.Start(testSocketPath(t)); err != nil {
		t.Fatalf("start: %v", err)
	}
	watched := &deadlineClearConn{cleared: make(chan struct{})}
	healthy := subscribePipe(t, s, func(conn net.Conn) net.Conn {
		watched.Conn = conn
		return watched
	})
	// This client reads its subscribe response and then nothing more.
	stalled := subscribePipe(t, s, func(conn net.Conn) net.Conn { return conn })

	s.PublishEvent(events.Event{Event: "session.start", SessionID: "ses_1"})
	s.PublishEvent(events.Event{Event: "session.end", SessionID: "ses_1", Fields: map[string]any{
		"stop_reason": "end_turn",
		"exit_code":   0,
	}})

	stopped := stopInBackground(t, s, func() { _ = stalled.conn.Close() })
	healthy.awaitEvent("session.end")
	waitFor(t, watched.cleared, grace/2, "lifting the healthy connection's write deadline")
	healthy.request(2, "status", `{"runtime_id":"run_1"}`)
	wantEndedEntry(t, healthy.awaitResponse(2), "status beside a stalled subscriber")

	_ = stalled.conn.Close()
	_ = healthy.conn.Close()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("stop: %v", err)
		}
	case <-time.After(grace / 2):
		t.Fatal("Stop did not return after both connections disconnected")
	}
}

// The grace answers reads and nothing else, and it begins only after every
// connection it does not hold is gone.
func TestSettledStopAnswersOnlyReadsWhileHolding(t *testing.T) {
	grace := 5 * time.Second
	settledGrace(t, grace)
	s, owner := NewTestServer(NewState("run_1", "demo", 0))
	if err := s.Start(testSocketPath(t)); err != nil {
		t.Fatalf("start: %v", err)
	}
	held := newGraceConn(t, s)
	defer held.conn.Close()
	auth, err := json.Marshal(OwnerAuthRequest{Version: OwnerAuthVersion, CapabilityID: owner.ID, Secret: owner.Secret})
	if err != nil {
		t.Fatalf("encode owner auth: %v", err)
	}
	held.request(2, "authenticate_owner", string(auth))
	if resp := held.awaitResponse(2); resp.Error != nil {
		t.Fatalf("authenticate_owner: %+v", resp.Error)
	}
	startSettledSubscriber(t, s, held)

	bystander := newGraceConn(t, s)
	defer bystander.conn.Close()
	bystander.request(1, "status", "")
	if resp := bystander.awaitResponse(1); resp.Error != nil {
		t.Fatalf("bystander status: %+v", resp.Error)
	}

	entered, release := holdAtGrace(t)
	stopped := stopInBackground(t, s, release)
	held.awaitEvent("session.end")
	waitFor(t, entered, grace, "entering the hold")

	// The connected client without a subscription is gone before the grace, not
	// at its end.
	if _, _, err := bystander.read(); !errors.Is(err, io.EOF) {
		t.Fatalf("unsubscribed connection read = %v, want EOF before the grace", err)
	}

	held.request(3, "prompt", `{"text":"keep going"}`)
	if resp := held.awaitResponse(3); resp.Error == nil || resp.Error.Code != CodeControlStopped {
		t.Fatalf("prompt during the grace = %#v, want code %d (%s)", resp, CodeControlStopped, ErrControlStopped)
	}
	held.request(4, "status", `{"runtime_id":"run_1"}`)
	wantEndedEntry(t, held.awaitResponse(4), "status during the grace")
	for i, method := range []string{"result", "history", "list"} {
		id := uint64(5 + i)
		held.request(id, method, `{"runtime_id":"run_1"}`)
		if resp := held.awaitResponse(id); resp.Error != nil {
			t.Fatalf("%s during the grace: %+v", method, resp.Error)
		}
	}

	_ = held.conn.Close()
	release()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("stop: %v", err)
		}
	case <-time.After(grace / 2):
		t.Fatalf("Stop did not return after the held connection disconnected, with %v of its %v grace left", grace/2, grace)
	}
}
