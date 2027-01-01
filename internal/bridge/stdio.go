package bridge

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"sync"
	"time"

	"github.com/sdougbrown/avenor/internal/mcpserver"
)

const (
	maxFrameBytes = 16 << 20
	maxRequests   = 64
	budget        = 5 * time.Second
)

// Serve owns both streams. Only this loop admits requests, cancels them and
// settles their IDs. Workers can always finish, even after teardown, because
// each active request reserves one slot in completed.
func Serve(ctx context.Context, in io.ReadCloser, out io.WriteCloser, host string, opts mcpserver.CoreOptions) {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	s := session{host: host, opts: opts, ctx: ctx, notifications: make(chan notification)}
	frames := make(chan []byte)
	go readFrames(ctx, in, frames)
	replies := make(chan any, 256)
	flushed := make(chan struct{})
	broken, fail := context.WithCancel(context.Background())
	s.output = broken
	defer fail()
	go func() {
		defer close(flushed)
		defer out.Close()
		enc := json.NewEncoder(out)
		for reply := range replies {
			// Inherited stdio doesn't necessarily support SetWriteDeadline.
			timer := time.AfterFunc(budget, fail)
			err := enc.Encode(reply)
			if !timer.Stop() || err != nil {
				fail()
				return
			}
		}
	}()
	type activeCall struct {
		ctx    context.Context
		cancel context.CancelFunc
	}
	active := make(map[string]activeCall)
	completed := make(chan response, maxRequests)
serve:
	for ctx.Err() == nil && broken.Err() == nil {
		var reply any
		select {
		case <-ctx.Done():
			break serve
		case <-broken.Done():
			break serve
		case n := <-s.notifications:
			reply = n
		case result := <-completed:
			id := key(result.ID)
			call := active[id]
			delete(active, id)
			canceled := call.ctx.Err() != nil
			call.cancel()
			if canceled {
				if result.watch != nil {
					s.watches.remove(result.watch)
				}
				continue
			}
			reply = result
		case frame, ok := <-frames:
			if !ok {
				break serve
			}
			var r request
			err := json.Unmarshal(frame, &r)
			id := key(r.ID)
			switch {
			case err != nil && !json.Valid(frame):
				reply = request{}.reject(-32700, "Parse error")
			case err != nil || r.JSONRPC != "2.0" || r.Method == "":
				reply = request{}.reject(-32600, "invalid request")
			case r.ID == nil:
				if r.Method == "$/cancelRequest" {
					var p struct {
						ID json.RawMessage `json:"id"`
					}
					if json.Unmarshal(r.Params, &p) == nil {
						if call, ok := active[key(p.ID)]; ok {
							call.cancel()
						}
					}
				}
				continue
			case id == "":
				reply = request{}.reject(-32600, "invalid request id")
			case active[id].cancel != nil:
				reply = r.reject(-32600, "duplicate active id")
			case ctx.Err() != nil:
				reply = r.reject(-32000, "server closing")
			case r.Method == "bridge.init":
				reply = s.init(r)
			case s.core == nil:
				reply = r.reject(-32002, "bridge not initialized")
			case r.Method == "bridge.shutdown":
				reply = r.reply(map[string]bool{"ok": true})
				stop()
			case len(active) >= maxRequests:
				reply = r.reject(-32000, "too many requests")
			default:
				child, cancel := context.WithCancel(ctx)
				active[id] = activeCall{child, cancel}
				go func() { completed <- s.handle(child, r) }()
				continue
			}
		}
		select {
		case replies <- reply:
			if res, ok := reply.(response); ok && res.watch != nil {
				s.watches.workers.Add(1)
				go s.stream(res.watch)
			}
		case <-broken.Done():
			break serve
		}
	}
	stop()
	drainBudget := budget / 2
	if drainBudget <= 0 {
		drainBudget = budget
	}
	drainDeadline, drainCancel := context.WithTimeout(context.Background(), drainBudget)
	defer drainCancel()
	closeDeadline, closeCancel := context.WithTimeout(context.Background(), budget)
	defer closeCancel()
	// A blocking inherited descriptor can block Close itself. Process exit
	// remains bounded even if a peer holds the other end open indefinitely.
	go in.Close()
	// Keep the writer open until all in-flight destructive polls finish.
	// Explicit unbind still interrupts a blocked request or handoff.
	pollsDone := make(chan struct{})
	go func() {
		defer close(pollsDone)
		s.conversations.Range(func(_, value any) bool {
			c := value.(*conversation)
			c.mu.Lock()
			done := c.inboundDone
			c.mu.Unlock()
			if done != nil {
				select {
				case <-done:
				case <-drainDeadline.Done():
					return false
				}
			}
			return true
		})
	}()
pollDrain:
	for {
		select {
		case <-pollsDone:
			break pollDrain
		case <-broken.Done():
			break pollDrain
		case <-drainDeadline.Done():
			break pollDrain
		case n := <-s.notifications:
			select {
			case replies <- n:
			case <-broken.Done():
				break pollDrain
			case <-drainDeadline.Done():
				break pollDrain
			}
		}
	}
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		var workers sync.WaitGroup
		s.conversations.Range(func(_, value any) bool {
			workers.Add(1)
			go func() { defer workers.Done(); value.(*conversation).unbind() }()
			return true
		})
		workers.Wait()
		s.watches.workers.Wait()
		for range active {
			select {
			case <-completed:
			case <-drainDeadline.Done():
				return
			}
		}
	}()
drain:
	for {
		select {
		case n := <-s.notifications:
			select {
			case replies <- n:
			case <-broken.Done():
				break drain
			case <-drainDeadline.Done():
				break drain
			}
		case <-drained:
			break drain
		case <-drainDeadline.Done():
			break drain
		}
	}
	close(replies)
	select {
	case <-flushed:
	case <-broken.Done():
		go out.Close()
	case <-closeDeadline.Done():
		go out.Close()
	}
	if s.core != nil {
		coreClosed := make(chan struct{})
		go func() {
			defer close(coreClosed)
			_ = s.core.Close()
		}()
		select {
		case <-coreClosed:
		case <-closeDeadline.Done():
		}
	}
}

// ReadLine lets us discard the rest of an oversized frame without allocating
// it or losing synchronization with the next request (unlike Scanner).
func readFrames(ctx context.Context, in io.Reader, frames chan<- []byte) {
	defer close(frames)
	reader := bufio.NewReader(in)
	for ctx.Err() == nil {
		var frame []byte
		oversized := false
		for {
			chunk, more, err := reader.ReadLine()
			if err != nil && len(frame) == 0 {
				return
			}
			if len(frame)+len(chunk) > maxFrameBytes {
				oversized = true
			}
			if !oversized {
				frame = append(frame, chunk...)
			}
			if !more {
				break
			}
		}
		if oversized {
			frame = nil
		}
		select {
		case frames <- frame:
		case <-ctx.Done():
			return
		}
	}
}
