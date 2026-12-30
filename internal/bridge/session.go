package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/sdougbrown/avenor/internal/appdir"
	"github.com/sdougbrown/avenor/internal/askclaim"
	"github.com/sdougbrown/avenor/internal/childmessaging"
	"github.com/sdougbrown/avenor/internal/feed"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/router"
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
	mu          sync.Mutex
	state       sessionState
	generation  uint64
	attempt     *bindAttempt
	current     *bindingState
	stopInbound func()
	inboundDone <-chan struct{}
}

type bindAttempt struct {
	done   chan struct{}
	cancel context.CancelFunc
	err    error
}

type bindingState struct {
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
	p.notSent = result.Outcome == messaging.OutcomeNotSent ||
		result.Outcome == messaging.OutcomeAuthRejected ||
		(result.Outcome == "" && err != nil)
	return result, err
}

func (p *sessionProvider) RestoreAsk(id, asker string) {
	if p.notSent {
		p.Provider.RestoreAsk(id, asker)
	}
}

func (s *session) bound(id string) *bindingState {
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
	ID           string `json:"session_id"`
	Dir          string `json:"dir"`
	Label        string `json:"label"`
	StartInbound bool   `json:"start_inbound"`
	Active       *bool  `json:"active"`
}

func (s *session) handle(ctx context.Context, r request) response {
	if r.Method == "tool.call" {
		return s.tool(ctx, r)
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
	var generation uint64
	if r.Method == "session.bind" {
		var err error
		generation, err = c.bind(ctx, s, p.ID)
		if err != nil {
			return r.reject(-32603, err.Error())
		}
	}
	if r.Method == "session.inbound" {
		c.mu.Lock()
		err := c.inbound(s, p.ID, *p.Active)
		c.mu.Unlock()
		if err != nil {
			return r.reject(-32603, err.Error())
		}
		return r.reply(map[string]bool{"ok": true})
	}
	c.mu.Lock()
	if c.generation != generation || c.state != bound {
		c.mu.Unlock()
		return r.reject(-32603, "session unbound")
	}
	b := c.current
	if !b.named && !b.naming && (p.Dir != "" || p.Label != "") {
		b.naming = true
		c.mu.Unlock()
		label, named := b.resolveDefaultName(ctx, s.host, p)
		c.mu.Lock()
		b.naming = false
		if c.current == b && named {
			b.label, b.named = label, true
		}
	}
	if c.generation != generation || c.state != bound || c.current != b {
		c.mu.Unlock()
		return r.reject(-32603, "session unbound")
	}
	if p.StartInbound {
		if err := c.inbound(s, p.ID, true); err != nil {
			c.mu.Unlock()
			return r.reject(-32603, err.Error())
		}
	}
	runID, label := b.identity.RunID, b.label
	c.mu.Unlock()
	return r.reply(map[string]string{"run_id": runID, "label": label})
}

// The in-flight RPC belongs to this generation, not to the first waiter.
func (c *conversation) bind(ctx context.Context, s *session, id string) (uint64, error) {
	c.mu.Lock()
	if c.state == bound {
		defer c.mu.Unlock()
		return c.generation, nil
	}
	if c.state == unbound {
		c.state = binding
		c.generation++
		bindCtx, cancel := context.WithCancel(s.ctx)
		a := &bindAttempt{done: make(chan struct{}), cancel: cancel}
		c.attempt = a
		go func() {
			defer cancel()
			b, err := s.bindOwner(bindCtx, id)
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.attempt != a {
				if b != nil {
					_ = b.provider.Close()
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
	binder, ok := cl.(interface {
		MessageBindContext(context.Context, messaging.MessageBindRequest) (messaging.MessageBindResult, error)
	})
	if !ok {
		return nil, errors.New("supervisor does not support conversation binding")
	}
	bindCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	identity, err := binder.MessageBindContext(bindCtx, messaging.MessageBindRequest{Host: s.host, SessionID: id})
	if err != nil {
		return nil, err
	}
	dir, err := askclaim.DefaultDir(appdir.StateHome(), identity.BrokerURL, identity.RunID)
	if err != nil {
		return nil, err
	}
	provider, err := childmessaging.NewMessageProvider(surface, childmessaging.Options{RunID: identity.RunID, Token: identity.RunToken, BrokerURL: identity.BrokerURL})
	if err != nil {
		return nil, err
	}
	return &bindingState{identity: identity, path: path, provider: &askclaim.Provider{MessageProvider: provider, Dir: dir}, label: identity.RunID}, nil
}

func (c *conversation) unbind() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	c.state = stopping
	if a := c.attempt; a != nil {
		c.attempt = nil
		a.cancel()
		a.err = errors.New("session unbound")
		close(a.done)
	}
	if c.stopInbound != nil {
		c.stopInbound()
		c.stopInbound = nil
	}
	if c.current != nil {
		_ = c.current.provider.Close()
		c.current = nil
	}
	c.state = unbound
}

type notification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

// Called with mu held. The worker never takes mu: cancellation interrupts
// both the broker request and a blocked handoff to the stdio loop.
func (c *conversation) inbound(s *session, id string, active bool) error {
	if !active {
		if c.stopInbound != nil {
			c.stopInbound()
			c.stopInbound = nil
		}
		return nil
	}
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
	b := c.current
	identity := b.identity
	unlock, held, err := feed.AcquireLock(feed.DefaultLockDir(appdir.StateHome()), identity.BrokerURL, identity.RunID)
	if err != nil {
		return err
	}
	if held {
		return errors.New("inbox consumer lock held by another consumer")
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(s.ctx))
	done := make(chan struct{})
	c.inboundDone = done
	c.stopInbound = func() { cancel(); <-done }
	go func() {
		defer close(done)
		defer cancel()
		defer unlock()
		_ = feed.Consume(ctx, feed.ConsumerConfig{
			Surface: b.provider.Surface(), RunID: identity.RunID, Token: identity.RunToken, BrokerURL: identity.BrokerURL, AsksDir: b.provider.Dir,
			// Shutdown stops new polls but lets a destructive read finish.
			Alive:          func() bool { return s.ctx.Err() == nil },
			CancelInFlight: true, Log: s.opts.Stderr, LogPrefix: "avenor bridge",
			OnRow: func(msg feed.Message) error {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				params := map[string]any{"session_id": id, "from_run_id": msg.From, "message_id": msg.ID, "message": msg.Text, "expects_reply": msg.ExpectsReply, "answerable": msg.Answerable}
				if msg.Sender != "" {
					params["sender"] = msg.Sender
				}
				select {
				case s.notifications <- notification{"2.0", "inbound.ask", params}:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			},
		})
	}()
	return nil
}
