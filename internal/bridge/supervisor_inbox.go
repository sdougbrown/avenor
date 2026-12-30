package bridge

import (
	"cmp"
	"context"
	"errors"
	"sync"

	"github.com/sdougbrown/avenor/internal/mcpserver"
	"github.com/sdougbrown/avenor/internal/messaging"
)

// attachOwner is called on first local use, never by a central poll.
func (g *generation) attachOwner(ctx context.Context) error {
	b, err := g.s.bindOwner(ctx, g.id)
	if err != nil {
		return err
	}
	value, _ := g.s.conversations.Load(g.id)
	c := value.(*conversation)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.current != g {
		_ = b.provider.Close()
		return cmp.Or(g.ctx.Err(), errors.New("session unbound"))
	}
	if g.owner.Load() != nil {
		_ = b.provider.Close()
		return nil
	}
	if old := c.stopInbound; old != nil {
		poll, cancel := context.WithCancel(g.ctx)
		var workers sync.WaitGroup
		if err := b.listen(poll, g.s, g.id, false, &workers); err != nil {
			cancel()
			_ = b.provider.Close()
			return err
		}
		// A central refusal alone no longer means all inbox workers have exited.
		previous := c.inboundDone
		done := make(chan struct{})
		c.inboundDone = done
		go func() {
			workers.Wait()
			cancel()
			if previous != nil {
				<-previous
			}
			close(done)
		}()
		c.stopInbound = func() { cancel(); old(); <-done }
	}
	g.owner.Store(b)
	return nil
}

func (s *session) ownerIdentity(ctx context.Context, cl mcpserver.ControlClient, id string) (messaging.MessageBindResult, error) {
	binder, ok := cl.(interface {
		MessageBindContext(context.Context, messaging.MessageBindRequest) (messaging.MessageBindResult, error)
	})
	if !ok {
		return messaging.MessageBindResult{}, errors.New("supervisor does not support conversation binding")
	}
	return binder.MessageBindContext(ctx, messaging.MessageBindRequest{Host: s.host, SessionID: id})
}

// The single inbox consumer pins the generation returned by message_bind for each connection.
func (s *session) supervisorInbox(id string, cl mcpserver.ControlClient, generation string) func(context.Context, messaging.ReceiveRequest) (messaging.ReceiveResult, error) {
	return func(ctx context.Context, req messaging.ReceiveRequest) (messaging.ReceiveResult, error) {
		live, _, err := s.core.SupervisorClient(ctx, "")
		if err != nil {
			return messaging.ReceiveResult{}, err
		}
		if live != cl {
			identity, err := s.ownerIdentity(ctx, live, id)
			if err != nil {
				return messaging.ReceiveResult{}, err
			}
			cl, generation = live, identity.Generation
		}
		req.Generation = generation
		return cl.MessageReceiveContext(ctx, req)
	}
}
