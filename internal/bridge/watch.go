package bridge

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"sync"

	"github.com/google/uuid"
	"github.com/sdougbrown/avenor/client"
	stream "github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/mcpserver"
	"github.com/sdougbrown/avenor/internal/runview"
)

type watchClient interface {
	Events() <-chan client.Event
	HistoryContext(context.Context, string, *int64, int) (client.HistoryResult, error)
}

type watchRegistry struct {
	connect  sync.Mutex
	clients  map[string]mcpserver.ControlClient
	mu       sync.Mutex
	streams  map[watchClient]bool
	starting map[watchClient]chan struct{}
	active   map[string]*watch
	workers  sync.WaitGroup
}

type watch struct {
	id, run, runtime string
	client           watchClient
	live             chan map[string]any
	terminal         map[string]any // protected by registry.mu, reserved even on overflow
	stop             chan string
	reducer          *runview.Reducer
}

func (w *watch) finish(reason string) {
	select {
	case w.stop <- reason:
	default:
	}
}

// A connection has one event channel, including while another watch is
// seeding from history. Never block the connection on a slow reducer.
func (s *session) pump(cl watchClient, events <-chan client.Event) {
	reg := &s.watches
	for {
		select {
		case <-s.ctx.Done():
			return
		case event, ok := <-events:
			reg.mu.Lock()
			for _, w := range reg.active {
				if w.client != cl {
					continue
				}
				switch {
				case !ok:
					w.finish("supervisor_disconnected")
				case event.Event == "client.lagged":
					w.finish("overflow")
				case event.RuntimeID == w.runtime:
					select {
					case w.live <- event.Raw:
					default:
						if event.Event == "session.end" {
							w.terminal = event.Raw
						}
						w.finish("overflow")
					}
				}
			}
			if !ok {
				delete(reg.streams, cl)
			}
			reg.mu.Unlock()
			if !ok {
				return
			}
		}
	}
}

// Core owns the connection lifetime. Explicit non-default sockets otherwise
// dial once per request, so reuse them through the end of that generation.
func (s *session) watchClient(ctx context.Context, id string) (mcpserver.ControlClient, string, error) {
	if id == "" {
		return s.core.SupervisorClient(ctx, id)
	}
	reg := &s.watches
	reg.connect.Lock()
	defer reg.connect.Unlock()
	if existing := reg.clients[id]; existing != nil && !existing.Closed() {
		return existing, id, nil
	}
	cl, path, err := s.core.SupervisorClient(ctx, id)
	if err == nil {
		if reg.clients == nil {
			reg.clients = make(map[string]mcpserver.ControlClient)
		}
		reg.clients[id] = cl
	}
	return cl, path, err
}

func (s *session) watch(ctx context.Context, r request) response {
	var p struct {
		RunID      string          `json:"run_id"`
		Supervisor string          `json:"supervisor_id"`
		Limits     *runview.Limits `json:"limits"`
		WatchID    string          `json:"watch_id"`
	}
	if json.Unmarshal(r.Params, &p) != nil {
		return r.reject(-32602, "invalid watch parameters")
	}
	reg := &s.watches
	if r.Method == "run.unwatch" {
		if p.WatchID == "" {
			return r.reject(-32602, "watch_id required")
		}
		reg.mu.Lock()
		if w := reg.active[p.WatchID]; w != nil {
			w.finish("unwatch")
		}
		reg.mu.Unlock()
		return r.reply(map[string]bool{"ok": true})
	}
	if p.RunID == "" {
		return r.reject(-32602, "run_id required")
	}
	owner, path, err := s.watchClient(ctx, p.Supervisor)
	if err != nil {
		return r.reject(-32603, err.Error())
	}
	cl, ok := owner.(watchClient)
	if !ok {
		return r.reject(-32603, "supervisor does not support watches")
	}
	runtime, err := s.core.RuntimeID(owner, path, p.RunID)
	if err != nil {
		return r.reject(-32603, err.Error())
	}
	w := &watch{id: uuid.NewString(), run: p.RunID, runtime: runtime, client: cl, live: make(chan map[string]any, 512), stop: make(chan string, 1), reducer: runview.NewReducer(p.Limits)}
	if err := s.ensureWatchStream(ctx, cl); err != nil {
		return r.reject(-32603, err.Error())
	}
	reg.mu.Lock()
	if reg.active == nil {
		reg.active = make(map[string]*watch)
	}
	reg.active[w.id] = w
	reg.mu.Unlock()
	history, err := cl.HistoryContext(ctx, w.runtime, nil, stream.EventHistoryLimit)
	if err != nil {
		reg.remove(w)
		return r.reject(-32603, err.Error())
	}
	seed := history.Events
	for range len(w.live) {
		seed = append(seed, <-w.live)
	}
	normalized := make([]runview.NormalizedEvent, 0, len(seed))
	for _, raw := range seed {
		if e, ok := runview.NormalizeEvent(raw); ok {
			normalized = append(normalized, e)
		}
	}
	slices.SortStableFunc(normalized, func(a, b runview.NormalizedEvent) int {
		if a.Seq == nil || b.Seq == nil {
			return 0
		}
		return cmp.Compare(*a.Seq, *b.Seq)
	})
	for _, e := range normalized {
		w.reducer.ApplyNormalized(e)
	}
	res := r.reply(map[string]any{"watch_id": w.id, "snapshot": w.reducer.Snapshot()})
	// Only the stdio owner can commit a watch. Cancellation before the
	// response is enqueued discards the invisible subscription instead.
	res.watch = w
	return res
}

// ensureWatchStream subscribes one client's event stream at most once. The
// network Subscribe call runs without reg.mu so a slow supervisor cannot stall
// watches, unwatches, or snapshots on any other client.
func (s *session) ensureWatchStream(ctx context.Context, cl watchClient) error {
	reg := &s.watches
	for {
		reg.mu.Lock()
		if reg.streams == nil {
			reg.streams = make(map[watchClient]bool)
			reg.active = make(map[string]*watch)
		}
		if reg.streams[cl] {
			reg.mu.Unlock()
			return nil
		}
		if wait := reg.starting[cl]; wait != nil {
			reg.mu.Unlock()
			select {
			case <-wait:
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}
		if reg.starting == nil {
			reg.starting = make(map[watchClient]chan struct{})
		}
		ready := make(chan struct{})
		reg.starting[cl] = ready
		reg.mu.Unlock()

		var err error
		if sub, ok := cl.(interface{ Subscribe(any) error }); ok {
			err = sub.Subscribe(nil)
		}
		var events <-chan client.Event
		if err == nil {
			events = cl.Events()
		}

		reg.mu.Lock()
		delete(reg.starting, cl)
		if err == nil {
			reg.streams[cl] = true
			go s.pump(cl, events)
		}
		close(ready)
		reg.mu.Unlock()
		return err
	}
}

func (reg *watchRegistry) remove(w *watch) { reg.mu.Lock(); delete(reg.active, w.id); reg.mu.Unlock() }

func (s *session) stream(w *watch) {
	defer s.watches.workers.Done()
	var pending chan notification
	var update notification
	snapshot := w.reducer.Snapshot()
	reason := ""
	for reason == "" && !snapshot.Ended {
		select {
		case <-s.ctx.Done():
			reason = "shutdown"
		case reason = <-w.stop:
		case pending <- update:
			pending = nil
		case raw := <-w.live:
			if w.reducer.Apply(raw) {
				snapshot = w.reducer.Snapshot()
				pending = s.notifications
				update = notification{"2.0", "run.snapshot", map[string]any{"watch_id": w.id, "run_id": w.run, "snapshot": snapshot}}
			}
		}
	}
	// A disconnect and the last buffered event may be ready together.
	// Detach before draining so no update can race the final snapshot.
	s.watches.remove(w)
	if !snapshot.Ended {
		for range len(w.live) {
			w.reducer.Apply(<-w.live)
		}
		if w.terminal != nil {
			w.reducer.Apply(w.terminal)
		}
		snapshot = w.reducer.Snapshot()
		if snapshot.Ended {
			pending = s.notifications
			update = notification{"2.0", "run.snapshot", map[string]any{"watch_id": w.id, "run_id": w.run, "snapshot": snapshot}}
		}
	}
	if snapshot.Ended {
		reason = "terminal"
		if pending != nil {
			s.emit(s.output, update)
		}
	}
	s.emit(s.output, notification{"2.0", "run.closed", map[string]any{"watch_id": w.id, "run_id": w.run, "reason": reason, "retryable": reason == "overflow" || reason == "supervisor_disconnected", "final_snapshot": snapshot}})
}

func (s *session) emit(ctx context.Context, n notification) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case s.notifications <- n:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
