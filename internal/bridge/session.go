package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sdougbrown/avenor/internal/appdir"
	"github.com/sdougbrown/avenor/internal/askclaim"
	"github.com/sdougbrown/avenor/internal/childmessaging"
	"github.com/sdougbrown/avenor/internal/feed"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/router"
	"github.com/sdougbrown/avenor/internal/stable"
	"github.com/sdougbrown/avenor/internal/supervisor"
)

type sessionState uint8

const (
	unbound sessionState = iota
	binding
	bound
	stopping
)

type conversation struct {
	cleanup     sync.Mutex
	native      string
	mu          sync.Mutex
	state       sessionState
	generation  uint64
	attempt     *bindAttempt
	current     *generation
	stopInbound func()
	inboundDone <-chan struct{}
}

type bindAttempt struct {
	done        chan struct{}
	finished    chan struct{}
	cancel      context.CancelFunc
	err         error
	unbindPaths map[string]struct{}
}

type bindingState struct {
	receive  func(context.Context, messaging.ReceiveRequest) (messaging.ReceiveResult, error)
	invalid  atomic.Bool
	identity messaging.MessageBindResult
	path     string
	provider *askclaim.Provider
	label    string
	named    bool
	naming   bool
}

func (b *bindingState) messageProvider(ctx context.Context, _ json.RawMessage) (router.Provider, string, func(), error) {
	if err := b.provider.Prepare(ctx); err != nil {
		return nil, "", nil, err
	}
	return &sessionProvider{Provider: b.provider}, b.path, nil, nil
}

// The general router also supports replies to tells and restores uncertain
// claims. A bridge session only answers recorded asks. Keep the outcome on
// this call, never on the provider shared by concurrent replies.
type sessionProvider struct {
	*askclaim.Provider
	notSent bool
}

func (p *sessionProvider) Reply(ctx context.Context, req messaging.ReplyRequest) (messaging.SendResult, error) {
	if req.ToRunID == "" {
		return messaging.SendResult{Outcome: messaging.OutcomeEdgeAbsent, MessageID: req.MessageID}, nil
	}
	result, err := p.Provider.Reply(ctx, req)
	p.notSent = restoreReply(result, err)
	return result, err
}
func restoreReply(result messaging.SendResult, err error) bool {
	return result.Outcome == messaging.OutcomeNotSent ||
		result.Outcome == messaging.OutcomeAuthRejected ||
		(result.Outcome == "" && err != nil)
}

func (p *sessionProvider) RestoreAsk(id, asker string) {
	if p.notSent {
		p.Provider.RestoreAsk(id, asker)
	}
}

func (s *session) bound(id string) *generation {
	value, ok := s.conversations.Load(id)
	if !ok {
		return nil
	}
	c := value.(*conversation)
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.current
}

type sessionParams struct {
	Native       string `json:"native_session_id"`
	MessageID    string `json:"message_id"`
	Reason       string `json:"reason"`
	ID           string `json:"session_id"`
	Dir          string `json:"dir"`
	Label        string `json:"label"`
	StartInbound bool   `json:"start_inbound"`
	Active       *bool  `json:"active"`
}

func (s *session) handle(ctx context.Context, r request) response {
	if s.child != nil && (r.Method == "run.watch" || r.Method == "supervisor.nested_counts") {
		return r.reject(-32602, "child mode has no supervisor")
	}
	switch r.Method {
	case "supervisor.nested_counts":
		return s.nestedCounts(ctx, r)
	case "tool.call":
		return s.tool(ctx, r)
	case "run.watch", "run.unwatch":
		return s.watch(ctx, r)
	case "session.activity", "session.last_turn", "session.harness_name":
		return s.publish(ctx, r)
	case "session.bind", "session.unbind", "session.inbound", "inbound.delivery_failed":
	default:
		return r.reject(-32601, "method not found")
	}
	var p sessionParams
	if json.Unmarshal(r.Params, &p) != nil || !messaging.ValidSessionID(p.ID) || (r.Method == "session.inbound" && p.Active == nil) {
		return r.reject(-32602, "invalid session parameters")
	}
	value, _ := s.conversations.LoadOrStore(p.ID, &conversation{})
	c := value.(*conversation)
	if r.Method == "session.unbind" {
		c.unbind()
		return r.reply(map[string]bool{"ok": true})
	}
	var epoch uint64
	if r.Method == "session.bind" {
		var err error
		if p.Native != "" && !messaging.ValidSessionID(p.Native) {
			return r.reject(-32602, "invalid native session id")
		}
		epoch, err = c.bind(ctx, s, p.ID, p.Native)
		if err != nil {
			return r.reject(-32603, err.Error())
		}
	}
	if r.Method == "inbound.delivery_failed" {
		if p.MessageID == "" || p.Reason == "" {
			return r.reject(-32602, "message_id and reason required")
		}
		c.stopInboundWorker()
		return r.reply(map[string]bool{"ok": true})
	}
	if r.Method == "session.inbound" {
		if !*p.Active {
			c.stopInboundWorker()
			return r.reply(map[string]bool{"ok": true})
		}
		c.mu.Lock()
		err := c.startInbound(s, p.ID)
		c.mu.Unlock()
		if err != nil {
			return r.reject(-32603, err.Error())
		}
		return r.reply(map[string]bool{"ok": true})
	}
	c.mu.Lock()
	if c.generation != epoch || c.state != bound {
		c.mu.Unlock()
		return r.reject(-32603, "session unbound")
	}
	g := c.current
	b := g.primary()
	if s.child == nil && !b.named && !b.naming && (p.Dir != "" || p.Label != "") {
		b.naming = true
		c.mu.Unlock()
		label, named := b.resolveDefaultName(ctx, s, p)
		if g.central != nil && g.central != b && named {
			g.central.applyDefaultName(ctx, label)
		}
		c.mu.Lock()
		b.naming = false
		if c.current == g && named {
			b.label, b.named = label, true
		}
	}
	if c.generation != epoch || c.state != bound || c.current != g {
		c.mu.Unlock()
		return r.reject(-32603, "session unbound")
	}
	if p.StartInbound {
		if err := c.startInbound(s, p.ID); err != nil {
			c.mu.Unlock()
			if s.host == "pi" {
				c.unbindMatching("", func(cur *generation) bool { return cur == g })
			}
			return r.reject(-32603, err.Error())
		}
	}
	if c.current != g || c.generation != epoch {
		c.mu.Unlock()
		return r.reject(-32603, "session unbound")
	}
	runID, label := b.identity.RunID, b.label
	supervisorSocket := b.path
	c.mu.Unlock()
	return r.reply(map[string]any{"run_id": runID, "label": label, "supervisor_socket": supervisorSocket})
}

// The in-flight RPC belongs to this generation, not to the first waiter.
func (c *conversation) bind(ctx context.Context, s *session, id, native string) (uint64, error) {
	c.mu.Lock()
	for s.host == "pi" && native != "" && c.state != unbound && c.native != native {
		c.mu.Unlock()
		c.unbind()
		c.mu.Lock()
	}
	if c.state == stopping || s.ctx.Err() != nil {
		c.mu.Unlock()
		return 0, errors.New("session stopping")
	}
	if c.state == bound {
		defer c.mu.Unlock()
		return c.generation, nil
	}
	if c.state == unbound {
		c.native = native
		c.state = binding
		c.generation++
		bindCtx, cancel := context.WithCancel(s.ctx)
		a := &bindAttempt{done: make(chan struct{}), finished: make(chan struct{}), cancel: cancel}
		c.attempt = a
		go func() {
			defer close(a.finished)
			defer cancel()
			b, err := s.startGeneration(bindCtx, id, native)
			c.mu.Lock()
			_, pathUnbound := a.unbindPaths[localPath(b)]
			if c.attempt != a || (err == nil && pathUnbound) {
				if c.attempt == a {
					c.attempt = nil
					c.state = unbound
					a.err = errors.New("session unbound")
					close(a.done)
				}
				c.mu.Unlock()
				if b != nil {
					b.close()
				}
				return
			}
			c.attempt = nil
			a.err = err
			c.state = unbound
			if err == nil {
				c.state = bound
				c.current = b
			}
			close(a.done)
			c.mu.Unlock()
		}()
	}
	a, gen := c.attempt, c.generation
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return gen, ctx.Err()
	case <-a.done:
		return gen, a.err
	}
}

func (s *session) bindOwner(ctx context.Context, id string) (*bindingState, error) {
	surface := surfaces[s.host].child
	if surface == "" {
		return nil, errors.New("host does not support conversation binding")
	}
	startup, stop := context.WithTimeout(ctx, supervisor.StartupTimeout)
	cl, path, err := s.core.SupervisorClient(startup, "")
	stop()
	if err != nil {
		return nil, err
	}
	bindCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	identity, err := s.ownerIdentity(bindCtx, cl, id)
	if err != nil {
		return nil, err
	}
	b, err := s.newBinding(identity, path)
	if err == nil && s.host == "pi" {
		b.receive = s.supervisorInbox(id, cl, identity.Generation)
	}
	return b, err
}
func (s *session) newBinding(identity messaging.MessageBindResult, path string) (*bindingState, error) {
	dir, err := askclaim.DefaultDir(appdir.StateHome(), identity.BrokerURL, identity.RunID)
	if err != nil {
		return nil, err
	}
	surface := surfaces[s.host].child
	if s.host == "pi" && s.child == nil {
		surface = surfaces[s.host].host
	}
	provider, err := childmessaging.NewMessageProvider(surface, childmessaging.Options{RunID: identity.RunID, Token: identity.RunToken, BrokerURL: identity.BrokerURL})
	if err != nil {
		return nil, err
	}
	return &bindingState{identity: identity, path: path, provider: &askclaim.Provider{MessageProvider: provider, Dir: dir}, label: identity.RunID}, nil
}

func (c *conversation) stopInboundWorker() {
	c.cleanup.Lock()
	defer c.cleanup.Unlock()
	c.mu.Lock()
	stop := c.stopInbound
	c.stopInbound = nil
	c.mu.Unlock()
	if stop != nil {
		stop()
	}
}

func localPath(g *generation) string {
	if g == nil || g.owner.Load() == nil {
		return ""
	}
	return g.owner.Load().path
}

func (c *conversation) unbind() { c.unbindMatching("", nil) }

func (c *conversation) unbindSupervisor(path string) {
	if path == "" {
		return
	}
	c.unbindMatching(path, func(g *generation) bool { return localPath(g) == path })
}

// unbindMatching detaches the current generation under c.mu, then runs the
// blocking inbound stop and generation close (which includes network retire and
// disk cleanup) without holding the conversation lock.
func (c *conversation) unbindMatching(path string, match func(*generation) bool) {
	c.cleanup.Lock()
	defer c.cleanup.Unlock()
	c.mu.Lock()
	if match != nil {
		for c.state == binding && c.attempt != nil {
			a := c.attempt
			if path != "" {
				if a.unbindPaths == nil {
					a.unbindPaths = make(map[string]struct{})
				}
				a.unbindPaths[path] = struct{}{}
			}
			c.mu.Unlock()
			<-a.finished
			c.mu.Lock()
		}
		if c.state != bound || c.current == nil || !match(c.current) {
			c.mu.Unlock()
			return
		}
	}
	c.generation++
	c.state = stopping
	if a := c.attempt; a != nil {
		c.attempt = nil
		a.cancel()
		a.err = errors.New("session unbound")
		close(a.done)
		// Join registration (including rollback) before admitting another generation.
		c.mu.Unlock()
		<-a.finished
		c.mu.Lock()
	}
	stop := c.stopInbound
	c.stopInbound = nil
	g := c.current
	c.current = nil
	c.mu.Unlock()
	if stop != nil {
		stop()
	}
	if g != nil {
		g.close()
	}
	c.mu.Lock()
	c.state = unbound
	c.mu.Unlock()
}

func (s *session) unbindSupervisor(path string) {
	s.conversations.Range(func(_, value any) bool {
		value.(*conversation).unbindSupervisor(path)
		return true
	})
}

type notification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

// Called with mu held. The worker never takes mu: cancellation interrupts
// both the broker request and a blocked handoff to the stdio loop.
func (c *conversation) startInbound(s *session, id string) error {
	if c.state != bound {
		return errors.New("session not bound")
	}
	if c.stopInbound != nil {
		select {
		case <-c.inboundDone:
			c.stopInbound = nil // Terminal broker refusal; retry on explicit activation.
		default:
			return nil
		}
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	g := c.current
	ctx, cancel := context.WithCancel(context.WithoutCancel(g.ctx))
	var workers sync.WaitGroup
	stop := func() { cancel(); workers.Wait() }
	bindings := [...]*bindingState{g.owner.Load(), g.central}
	for _, b := range bindings {
		if b == nil || b.invalid.Load() {
			continue
		}
		if err := b.listen(ctx, s, id, b == g.central, &workers); err != nil {
			stop()
			return err
		}
	}
	if err := g.ctx.Err(); err != nil {
		stop()
		return err
	}
	done := make(chan struct{})
	c.inboundDone = done
	go func() { workers.Wait(); cancel(); close(done) }()
	c.stopInbound = stop
	return nil
}

func (b *bindingState) listen(ctx context.Context, s *session, id string, central bool, workers *sync.WaitGroup) error {
	stopOnTerminal := central || s.child != nil
	scope, refusal := "central", "central peer refused; local supervisor tools remain available"
	if s.child != nil {
		scope, refusal = "child", "broker peer refused; inbound messages unavailable"
	}
	identity := b.identity
	unlock, held, err := feed.AcquireLock(feed.DefaultLockDir(appdir.StateHome()), identity.BrokerURL, identity.RunID)
	if err != nil {
		return err
	}
	if held {
		return errors.New("inbox consumer lock held by another consumer")
	}
	workers.Add(1)
	go func() {
		defer workers.Done()
		var terminal error
		_ = feed.Consume(ctx, feed.ConsumerConfig{
			Receive: b.receive, Surface: b.provider.Surface(), RunID: identity.RunID, Token: identity.RunToken, BrokerURL: identity.BrokerURL, AsksDir: b.provider.Dir,
			// Shutdown stops new polls but lets a destructive read finish.
			Alive:          func() bool { return s.ctx.Err() == nil },
			CancelInFlight: true, Log: s.opts.Stderr, LogPrefix: "avenor bridge",
			StopOnTerminal: stopOnTerminal, OnError: func(err error, fatal bool) {
				if !stopOnTerminal {
					return
				}
				if fatal {
					terminal = err
					b.invalid.Store(true)
					return
				}
				s.notice(ctx, id, scope, err, "inbox_retry", "inbox temporarily unavailable; retrying", false)
			},
			OnRow: func(msg feed.Message) error {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if n, ok := stable.ParseLifecycleNotice(msg.Text); ok && s.host != "dsh" {
					return s.emit(ctx, notification{"2.0", "lifecycle.notice", map[string]any{"session_id": id, "message_id": msg.ID, "notice": map[string]string{"status": n.Status, "child_id": n.ChildID, "body": n.Body}, "raw_text": msg.Text}})
				}
				params := map[string]any{"session_id": id, "from_run_id": msg.From, "message_id": msg.ID, "message": msg.Text, "expects_reply": msg.ExpectsReply, "answerable": msg.Answerable}
				if msg.Sender != "" {
					params["sender"] = msg.Sender
				}
				return s.emit(ctx, notification{"2.0", "inbound.ask", params})
			},
		})
		_ = unlock()
		if terminal != nil {
			_ = b.provider.Close()
			s.notice(ctx, id, scope, terminal, "inbox_refused", refusal, true)
		}
	}()
	return nil
}
