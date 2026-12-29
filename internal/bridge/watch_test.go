package bridge

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/client"
	"github.com/sdougbrown/avenor/internal/mcpserver"
)

type streamControl struct {
	*control
	events        chan client.Event
	subscriptions atomic.Int32
	seed          func(string) []map[string]any
}

func (c *streamControl) Events() <-chan client.Event { c.subscriptions.Add(1); return c.events }
func (c *streamControl) HistoryContext(ctx context.Context, id string, after *int64, limit int) (client.HistoryResult, error) {
	if c.subscriptions.Load() != 1 {
		return client.HistoryResult{}, fmt.Errorf("expected one subscription before history")
	}
	var seed []map[string]any
	if c.seed != nil {
		seed = c.seed(id)
	}
	return client.HistoryResult{RuntimeID: id, Events: seed}, nil
}
func event(id, kind string, seq int) client.Event {
	return client.Event{Event: kind, RuntimeID: id, Raw: map[string]any{"runtime_id": id, "event": kind, "seq": float64(seq), "final_output": "answer", "stop_reason": "end_turn"}}
}
func (h *host) notification(method string) map[string]any {
	h.t.Helper()
	var n notification
	if err := h.out.Decode(&n); err != nil || n.Method != method {
		h.t.Fatalf("want %s: %+v %v", method, n, err)
	}
	return n.Params.(map[string]any)
}
func TestWatchSeedOverlapFanoutAndDisconnect(t *testing.T) {
	cl := &streamControl{control: &control{}, events: make(chan client.Event)}
	cl.seed = func(id string) []map[string]any {
		if id != "rt1" {
			return nil
		}
		e := event(id, "session.start", 1)
		cl.events <- e
		cl.events <- event(id, "session.end", 2)
		return []map[string]any{e.Raw}
	}
	h := startWithClient(t, "", cl)
	h.send(initLine)
	h.expect("1", 0)
	other := h.call("run.watch", `{"run_id":"rt2"}`)
	first := h.call("run.watch", `{"run_id":"rt1"}`)
	if first["snapshot"].(map[string]any)["ended"] != true {
		if h.notification("run.snapshot")["watch_id"] != first["watch_id"] {
			t.Fatal("wrong watch")
		}
	}
	closed := h.notification("run.closed")
	final := closed["final_snapshot"].(map[string]any)
	if closed["reason"] != "terminal" || final["latest_seq"] != float64(2) || final["final_output"] != "answer" || len(final["transcript"].([]any)) > 2 {
		t.Fatal(closed)
	}
	close(cl.events)
	closed = h.notification("run.closed")
	if closed["watch_id"] != other["watch_id"] || closed["retryable"] != true || closed["reason"] != "supervisor_disconnected" {
		t.Fatal(closed)
	}
}

type blockingWatchControl struct {
	*control
	events     chan client.Event
	subscribed atomic.Int32
	entered    chan struct{}
	release    chan struct{}
}

func (c *blockingWatchControl) Subscribe(any) error {
	if c.subscribed.Add(1) == 1 {
		close(c.entered)
	}
	<-c.release
	return nil
}
func (c *blockingWatchControl) Events() <-chan client.Event { return c.events }
func (c *blockingWatchControl) HistoryContext(context.Context, string, *int64, int) (client.HistoryResult, error) {
	return client.HistoryResult{}, nil
}

func TestWatchSubscribeDoesNotBlockRegistry(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	core, err := mcpserver.NewCore(mcpserver.CoreOptions{ControlClient: &control{}})
	if err != nil {
		t.Fatal(err)
	}
	defer core.Close()
	clA := &streamControl{control: &control{}, events: make(chan client.Event)}
	clB := &blockingWatchControl{
		control: &control{},
		events:  make(chan client.Event),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	s := &session{
		ctx:           ctx,
		output:        ctx,
		notifications: make(chan notification, 16),
		core:          core,
	}
	s.host = "pi"
	s.watches.clients = map[string]mcpserver.ControlClient{"a": clA, "b": clB}
	request := func(id string, method, params string) request {
		return request{JSONRPC: "2.0", ID: json.RawMessage(id), Method: method, Params: json.RawMessage(params)}
	}
	result := func(res response) map[string]any {
		t.Helper()
		if res.Error != nil {
			t.Fatalf("rpc error: %+v", res.Error)
		}
		out, ok := res.Result.(map[string]any)
		if !ok {
			t.Fatalf("unexpected result %#v", res.Result)
		}
		return out
	}

	bFirst := make(chan response, 1)
	go func() {
		bFirst <- s.watch(ctx, request(`1`, "run.watch", `{"run_id":"rtB","supervisor_id":"b"}`))
	}()
	select {
	case <-clB.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("blocking subscribe was never entered")
	}
	bSecond := make(chan response, 1)
	go func() {
		bSecond <- s.watch(ctx, request(`2`, "run.watch", `{"run_id":"rtB","supervisor_id":"b"}`))
	}()

	aDone := make(chan response, 1)
	go func() {
		aDone <- s.watch(ctx, request(`3`, "run.watch", `{"run_id":"rtA","supervisor_id":"a"}`))
	}()
	var aWatch map[string]any
	select {
	case res := <-aDone:
		aWatch = result(res)
	case <-time.After(2 * time.Second):
		t.Fatal("a watch blocked behind another client's subscribe")
	}
	unwatch := make(chan response, 1)
	go func() {
		unwatch <- s.watch(ctx, request(`4`, "run.unwatch", fmt.Sprintf(`{"watch_id":%q}`, aWatch["watch_id"])))
	}()
	select {
	case res := <-unwatch:
		if res.Error != nil {
			t.Fatalf("unwatch error: %+v", res.Error)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("unwatch blocked behind another client's subscribe")
	}
	again := make(chan response, 1)
	go func() {
		again <- s.watch(ctx, request(`5`, "run.watch", `{"run_id":"rtA","supervisor_id":"a"}`))
	}()
	select {
	case res := <-again:
		result(res)
	case <-time.After(2 * time.Second):
		t.Fatal("second snapshot watch blocked behind another client's subscribe")
	}

	close(clB.release)
	for i, ch := range []chan response{bFirst, bSecond} {
		select {
		case res := <-ch:
			result(res)
		case <-time.After(2 * time.Second):
			t.Fatalf("blocking client watch %d did not finish", i)
		}
	}
	if got := clB.subscribed.Load(); got != 1 {
		t.Fatalf("subscribed %d times, want 1", got)
	}
}

func TestWatchCloseOnUnwatchOverflowAndShutdown(t *testing.T) {
	for _, reason := range []string{"unwatch", "overflow", "shutdown"} {
		t.Run(reason, func(t *testing.T) {
			cl := &streamControl{control: &control{}, events: make(chan client.Event)}
			h := startWithClient(t, "", cl)
			h.send(initLine)
			h.expect("1", 0)
			w := h.call("run.watch", `{"run_id":"rt1"}`)
			switch reason {
			case "unwatch":
				h.rpc(2, "run.unwatch", fmt.Sprintf(`{"watch_id":%q}`, w["watch_id"]))
			case "shutdown":
				h.send(shutdownLine)
			case "overflow":
				cl.events <- client.Event{Event: "client.lagged"}
			}
			count := 1
			if reason != "overflow" {
				count++
			}
			seen := 0
			for range count {
				var frame map[string]any
				if err := h.out.Decode(&frame); err != nil {
					t.Fatal(err)
				}
				if frame["method"] == "run.closed" {
					seen++
					params := frame["params"].(map[string]any)
					if params["watch_id"] != w["watch_id"] || params["reason"] != reason {
						t.Fatal(frame)
					}
				}
			}
			if seen != 1 {
				t.Fatal("expected exactly one close")
			}
		})
	}
}
