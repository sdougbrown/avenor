package poo

import (
	"encoding/json"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/sdougbrown/avenor/internal/events"
	avenorruntime "github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/poo/wire/protocol"
)

// newBareClient is a client with its tables in place and no process behind it:
// the parts deliver and subscribe touch do not need one.
func newBareClient() *client {
	return &client{
		pending:     map[string]chan rpcReply{},
		subs:        map[string][]chan events.Event{},
		held:        map[string][]events.Event{},
		holds:       map[string]int{},
		submissions: map[string][]events.Event{},
		stderr:      newRollingBuffer(stderrLines),
	}
}

func namedEvent(name string) events.Event {
	return events.Event{Event: name, SessionID: "ses_1"}
}

// TestSubscribeKeepsHeldEventsAheadOfNewerOnes proves the events held before a
// subscriber attached are published before any newer one. A subscriber that
// attaches while the session is still streaming sees every event in order,
// because the flush runs under the client's lock and a concurrent deliver
// therefore waits for it.
func TestSubscribeKeepsHeldEventsAheadOfNewerOnes(t *testing.T) {
	const (
		held     = 4000
		after    = 500
		total    = held + after
		attempts = 20
	)
	for attempt := 0; attempt < attempts; attempt++ {
		c := newBareClient()
		ch := make(chan events.Event, total)
		before := make(chan struct{})
		goAway := make(chan struct{})
		delivered := make(chan struct{})
		go func() {
			defer close(delivered)
			for i := 0; i < held; i++ {
				c.deliver(events.Event{Event: strconv.Itoa(i), SessionID: "ses_1"})
			}
			close(before)
			<-goAway
			for i := held; i < total; i++ {
				c.deliver(events.Event{Event: strconv.Itoa(i), SessionID: "ses_1"})
			}
		}()
		<-before

		subscribed := make(chan struct{})
		go func() {
			defer close(subscribed)
			c.subscribe("ses_1", ch)
		}()
		for {
			c.mu.Lock()
			registered := len(c.subs["ses_1"]) == 1
			c.mu.Unlock()
			if registered {
				break
			}
			runtime.Gosched()
		}
		// Let the stream run again while the flush is still publishing.
		close(goAway)
		<-subscribed
		<-delivered

		for i := 0; i < total; i++ {
			select {
			case ev := <-ch:
				if want := strconv.Itoa(i); ev.Event != want {
					t.Fatalf("attempt %d: event %d = %q, want %q: a newer event overtook a held one", attempt, i, ev.Event, want)
				}
			default:
				t.Fatalf("attempt %d: only %d of %d events arrived", attempt, i, total)
			}
		}
		if extra := len(ch); extra != 0 {
			t.Fatalf("attempt %d: %d events arrived twice", attempt, extra)
		}
	}
}

// TestSubscribeLogsHeldEventDrops proves the held flush publishes through the
// same path as a live event, so a full subscriber buffer reports the drop
// instead of losing the event silently.
func TestSubscribeLogsHeldEventDrops(t *testing.T) {
	c := newBareClient()
	ch := make(chan events.Event, 1)
	c.deliver(namedEvent("first"))
	c.deliver(namedEvent("second"))
	c.subscribe("ses_1", ch)

	if ev := <-ch; ev.Event != "first" {
		t.Fatalf("the buffered event = %q, want the held one", ev.Event)
	}
	if logged := c.stderr.String(); !strings.Contains(logged, `dropped event "second"`) {
		t.Fatalf("stderr = %q, want the dropped event named", logged)
	}
}

// TestReleaseKeepsTheSubmittedEventsAheadOfTheHeldOnes proves a release that
// ends a pause orders the submitted records before everything the backend
// emitted while the pause held the session, whether or not a subscriber has
// attached: with one attached both are published now, and without one both
// stay buffered for the subscriber that attaches next.
func TestReleaseKeepsTheSubmittedEventsAheadOfTheHeldOnes(t *testing.T) {
	cases := []struct {
		name     string
		attached bool
	}{
		{name: "no subscriber yet", attached: false},
		{name: "a subscriber attached", attached: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newBareClient()
			var ch chan events.Event
			if tc.attached {
				ch = make(chan events.Event, 2)
				c.subscribe("ses_1", ch)
			}
			release := c.pauseEvents("ses_1")
			c.deliver(namedEvent("held"))
			submitted := events.Event{Event: "agent.prompt_submitted", SessionID: "ses_1"}
			release(&submitted)
			if !tc.attached {
				ch = make(chan events.Event, 2)
				c.subscribe("ses_1", ch)
			}

			if got := len(ch); got != 2 {
				t.Fatalf("%d events arrived for the subscriber, want the submitted one and the held one", got)
			}
			if ev := <-ch; ev.Event != "agent.prompt_submitted" {
				t.Fatalf("first event = %q, want the submitted one first", ev.Event)
			}
			if ev := <-ch; ev.Event != "held" {
				t.Fatalf("second event = %q, want the held one", ev.Event)
			}
		})
	}
}

func TestParkedPermissionEventsSurviveSubscriptionGap(t *testing.T) {
	c := newBareClient()
	c.subscribed = map[string]bool{}
	first := make(chan events.Event, 4)
	c.subscribe("ses_1", first)
	c.unsubscribe("ses_1", first)
	for _, name := range []string{"agent.message", "permission.request", "avenor.permission.answered", "session.end"} {
		c.deliver(namedEvent(name))
	}
	next := make(chan events.Event, 4)
	c.subscribe("ses_1", next)
	if len(next) != 2 || (<-next).Event != "permission.request" || (<-next).Event != "avenor.permission.answered" {
		t.Fatal("parked permission events were not replayed in order")
	}
}

func TestPermissionAsksAreScopedBySession(t *testing.T) {
	for _, answered := range []bool{false, true} {
		name := "both answered by client"
		if answered {
			name = "first resolved by event"
		}
		t.Run(name, func(t *testing.T) {
			c := newBareClient()
			c.asks = map[permissionAskKey]permissionAsk{}
			out, err := os.CreateTemp(t.TempDir(), "replies")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = out.Close() })
			c.stdin = out
			for _, ask := range []struct{ session, id string }{{"session-a", "srv-1"}, {"session-b", "srv-2"}} {
				params, err := json.Marshal(protocol.AskParams{SessionID: ask.session, AskID: "a1"})
				if err != nil {
					t.Fatal(err)
				}
				id, _ := json.Marshal(ask.id)
				c.routeServerRequest(envelope{Method: protocol.MethodPermissionAsk, ID: id, Params: params})
				ch := make(chan events.Event, 1)
				c.subscribe(ask.session, ch)
				select {
				case ev := <-ch:
					if ev.Fields["request_id"] != "a1" {
						t.Fatalf("request ID = %v, want a1", ev.Fields["request_id"])
					}
				default:
					t.Fatalf("session %s received no permission request", ask.session)
				}
			}
			if answered {
				c.routeNotification(envelope{Method: protocol.MethodEvent, Params: json.RawMessage(`{"session_id":"session-a","type":"permission.answered","ask_id":"a1"}`)})
				if err := c.answerPermission("session-a", "a1", avenorruntime.PermissionResponse{Allow: true}); err == nil {
					t.Fatal("resolved ask accepted a late answer")
				}
			} else if err := c.answerPermission("session-a", "a1", avenorruntime.PermissionResponse{Allow: true}); err != nil {
				t.Fatalf("answer session A: %v", err)
			}
			if err := c.answerPermission("session-b", "a1", avenorruntime.PermissionResponse{Allow: false}); err != nil {
				t.Fatalf("answer session B: %v", err)
			}
			if _, err := out.Seek(0, 0); err != nil {
				t.Fatal(err)
			}
			decoder := json.NewDecoder(out)
			want := []struct{ id, decision string }{{"srv-1", "allow"}, {"srv-2", "deny"}}
			if answered {
				want = want[1:]
			}
			for _, w := range want {
				var reply struct {
					ID     string `json:"id"`
					Result struct {
						Decision string `json:"decision"`
					} `json:"result"`
				}
				if err := decoder.Decode(&reply); err != nil {
					t.Fatal(err)
				}
				if reply.ID != w.id || reply.Result.Decision != w.decision {
					t.Errorf("reply = %s/%s, want %s/%s", reply.ID, reply.Result.Decision, w.id, w.decision)
				}
			}
		})
	}
}

// TestHeldEventsKeepOnlyTheNewest proves the hold buffer a session queues
// through is bounded: past heldEventLimit the oldest event is dropped, so a
// session whose subscriber never attaches cannot grow the buffer without limit
// and the events it does keep stay the most recent ones.
func TestHeldEventsKeepOnlyTheNewest(t *testing.T) {
	const extra = 5
	total := heldEventLimit + extra

	c := newBareClient()
	for i := 0; i < total; i++ {
		c.deliver(events.Event{Event: strconv.Itoa(i), SessionID: "ses_1"})
	}

	ch := make(chan events.Event, heldEventLimit)
	c.subscribe("ses_1", ch)
	if len(ch) != heldEventLimit {
		t.Fatalf("%d events were delivered, want the %d limit", len(ch), heldEventLimit)
	}
	for i := extra; i < total; i++ {
		if got := (<-ch).Event; got != strconv.Itoa(i) {
			t.Fatalf("event %d = %q, want %q", i, got, strconv.Itoa(i))
		}
	}
}

// TestSettledResultKeepsWireDigitsThroughNotificationRouting proves a finish
// result reaches the serialized session.end record with its digits intact. A
// settle event's result is number-heavy — ids, counts — and an integer past
// 2^53 must not come back rounded, so the bytes the wire carried are what the
// record republishes.
func TestSettledResultKeepsWireDigitsThroughNotificationRouting(t *testing.T) {
	const params = `{"session_id":"ses_1","seq":7,"type":"run.settled","reason":"finished","detail":{"source":"finish","result":{"id":9007199254740993,"ok":true}}}`
	c := newBareClient()
	ch := make(chan events.Event, 1)
	c.subscribe("ses_1", ch)

	c.routeNotification(envelope{Method: protocol.MethodEvent, Params: json.RawMessage(params)})

	var end events.Event
	select {
	case end = <-ch:
	default:
		t.Fatal("the settle notification published no event")
	}
	if end.Event != "session.end" {
		t.Fatalf("event = %q, want session.end", end.Event)
	}
	encoded, err := json.Marshal(end)
	if err != nil {
		t.Fatalf("encode session.end: %v", err)
	}
	if !strings.Contains(string(encoded), `"result":{"id":9007199254740993,"ok":true}`) {
		t.Fatalf("session.end = %s, want the finish result's digits preserved", encoded)
	}
}

// TestSettledResultNullAndAbsentKeepTheirShape pins how a settle that carries
// no finish result reaches the terminal record: a null detail result still
// publishes `result` as null, and a detail with no result key publishes no
// result field at all.
func TestSettledResultNullAndAbsentKeepTheirShape(t *testing.T) {
	cases := []struct {
		name   string
		detail string
		want   string
	}{
		{name: "a null result", detail: `{"source":"finish","result":null}`, want: `"result":null`},
		{name: "no result key", detail: `{"source":"finish"}`, want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			params := `{"session_id":"ses_1","seq":8,"type":"run.settled","reason":"finished","detail":` + tc.detail + `}`
			c := newBareClient()
			ch := make(chan events.Event, 1)
			c.subscribe("ses_1", ch)
			c.routeNotification(envelope{Method: protocol.MethodEvent, Params: json.RawMessage(params)})

			var end events.Event
			select {
			case end = <-ch:
			default:
				t.Fatal("the settle notification published no event")
			}
			encoded, err := json.Marshal(end)
			if err != nil {
				t.Fatalf("encode session.end: %v", err)
			}
			if tc.want == "" {
				if strings.Contains(string(encoded), `"result"`) {
					t.Fatalf("session.end = %s, want no result field", encoded)
				}
				return
			}
			if !strings.Contains(string(encoded), tc.want) {
				t.Fatalf("session.end = %s, want %s", encoded, tc.want)
			}
		})
	}
}
