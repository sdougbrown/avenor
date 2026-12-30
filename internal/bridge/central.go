package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/sdougbrown/avenor/internal/askclaim"
	"github.com/sdougbrown/avenor/internal/brokeradmin"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/localhttp"
	"github.com/sdougbrown/avenor/internal/messaging/router"
	"github.com/sdougbrown/avenor/internal/peeridentity"
	"github.com/sdougbrown/avenor/internal/runtime"
)

type generation struct {
	s                 *session
	id, native        string
	ctx               context.Context
	cancel            context.CancelFunc
	owner             atomic.Pointer[bindingState]
	central           *bindingState
	outgoing, resumed origins
	publication       sync.Mutex
	closed            bool
	failures          map[string]bool
	pending           *publication
	sending           chan struct{}
	sent              uint64
}

func (s *session) configureCentral(raw json.RawMessage) error {
	if s.host == "dsh" || os.Getenv(runtime.EnvBrokerRunID) != "" || os.Getenv(runtime.EnvRuntimeID) != "" || os.Getenv(runtime.EnvBrokerToken) != "" || string(raw) == "false" {
		return nil
	}
	cfg, err := centralConfig(raw)
	if err == nil && cfg.BrokerURL != "" {
		s.central = &cfg
	}
	return err
}

func centralConfig(raw json.RawMessage) (brokeradmin.ClientConfig, error) {
	var cfg brokeradmin.ClientConfig
	if len(raw) > 0 {
		if json.Unmarshal(raw, &cfg) != nil || cfg.BrokerURL == "" {
			return cfg, errors.New("invalid central configuration")
		}
	} else if os.Getenv(runtime.EnvRuntimeID) == "" {
		loaded, ok, err := brokeradmin.LoadClientOptional(brokeradmin.DefaultClientConfigPath())
		if err != nil {
			return cfg, errors.New("cannot load central client configuration")
		}
		if ok {
			cfg = loaded
		}
	}
	return cfg, nil
}

func (s *session) notice(ctx context.Context, id, scope string, err error, code, message string, terminal bool) {
	var status *localhttp.StatusError
	var refusal *localhttp.BrokerError
	if errors.As(err, &status) {
		if status.Code != "" {
			code = status.Code
		} else {
			code = fmt.Sprintf("http_%d", status.Status)
		}
	} else if errors.As(err, &refusal) && refusal.Code != "" {
		code = refusal.Code
	}
	s.emit(ctx, notification{"2.0", "bridge.notice", map[string]any{"session_id": id, "scope": scope, "code": code, "message": message, "terminal": terminal}})
}
func (g *generation) primary() *bindingState {
	if g.s.host == "pi" && g.central != nil {
		return g.central
	}
	if b := g.owner.Load(); b != nil {
		return b
	}
	return g.central
}
func (s *session) startGeneration(ctx context.Context, id, native string) (*generation, error) {
	g := &generation{s: s, id: id, failures: make(map[string]bool)}
	g.ctx, g.cancel = context.WithCancel(s.ctx)
	if native == "" || s.host != "pi" {
		native = id
	}
	g.native = native
	var err error
	var local *bindingState
	if s.child != nil {
		local, err = s.newBinding(*s.child, "")
	} else if s.host != "pi" || s.central == nil {
		local, err = s.bindOwner(ctx, id)
	}
	g.owner.Store(local)
	if s.central != nil && ctx.Err() == nil {
		central, centralErr := s.register(ctx, native)
		g.central = central
		if centralErr != nil {
			if ctx.Err() == nil {
				s.notice(ctx, id, "central", centralErr, "registration_failed", "central registration failed; messaging unavailable", true)
			}
			err = errors.Join(err, centralErr)
		}
	}
	if ctx.Err() != nil || g.primary() == nil {
		g.close()
		return nil, errors.Join(err, ctx.Err())
	}
	if local == nil && err != nil {
		s.notice(ctx, id, "local", err, "bind_failed", "local binding failed; only central messaging is available", false)
	}
	return g, nil
}
func (s *session) register(ctx context.Context, id string) (*bindingState, error) {
	runID, token := s.host+"-"+uuid.NewString(), uuid.NewString()
	var record peeridentity.Record
	var err error
	for attempt := 0; ; attempt++ {
		record, err = peeridentity.RegisterWithIdentity(ctx, *s.central, s.host, id, "", runID, token)
		if err == nil {
			break
		}
		var status *localhttp.BrokerError
		if attempt >= 2 || errors.As(err, &status) && status.Status < 500 && status.Status != 429 {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond << attempt):
		}
	}
	b, err := s.newBinding(messaging.MessageBindResult{BrokerURL: record.BrokerURL, RunID: record.RunID, RunToken: record.RunToken}, "")
	if err == nil {
		err = peeridentity.Write(s.host, record)
	}
	if err != nil {
		if b != nil {
			_ = b.provider.Close()
		}
		s.retire(id, record.BrokerURL, runID, token)
		return nil, err
	}
	return b, nil
}
func (s *session) retire(id, url, runID, token string) {
	ctx, cancel := context.WithTimeout(s.output, budget/3)
	defer cancel()
	err := peeridentity.RetireErr(ctx, url, runID, token)
	if err != nil {
		s.notice(s.output, id, "central", err, "retire_unconfirmed", "central retirement was not confirmed", false)
	}
}
func (g *generation) close() {
	g.cancel()
	g.publication.Lock()
	if g.closed {
		g.publication.Unlock()
		return
	}
	g.closed = true
	local, central := g.owner.Load(), g.central
	g.publication.Unlock()
	if local != nil {
		_ = local.provider.Close()
	}
	if central != nil {
		_ = central.provider.Close()
		i := central.identity
		g.s.retire(g.id, i.BrokerURL, i.RunID, i.RunToken)
		if err := peeridentity.RemoveIfRun(g.s.host, g.native, i.RunID); err != nil {
			g.s.notice(g.s.output, g.id, "central", err, "cleanup_failed", "could not remove stored peer identity", false)
		}
	}
}

// Use the owner's directory (including public run handles and parent keys)
// without replacing the bound sender with the supervisor's identity.
type localDirectory struct {
	*askclaim.Provider
	owner router.Provider
}

func (p *localDirectory) Peers(ctx context.Context, r messaging.PeersRequest) (messaging.PeersResult, error) {
	r.Sender = identity(p.owner)
	r.Generation = p.owner.Generation()
	return p.owner.Peers(ctx, r)
}

func (p *localDirectory) Resolve(ctx context.Context, ref, node string) (messaging.Resolution, error) {
	return p.owner.Resolve(ctx, ref, node)
}

func (g *generation) messageProvider(ctx context.Context, raw json.RawMessage) (router.Provider, string, func(), error) {
	binding := g.owner.Load()
	if g.s.child != nil && binding.invalid.Load() {
		return nil, "", nil, denied("child identity unavailable")
	}
	if g.s.child != nil || g.s.central == nil && g.s.host == "dsh" {
		return binding.messageProvider(ctx, raw)
	}
	var input struct {
		Action    string `json:"action"`
		SessionID string `json:"session_id"`
	}
	_ = json.Unmarshal(raw, &input)
	if g.s.central != nil && (g.central == nil || g.central.invalid.Load()) {
		return nil, "", nil, denied("central identity unavailable; rebind this session before messaging")
	}
	var path string
	var local router.Provider
	if binding != nil {
		path = binding.path
		local = binding.provider
	}
	// Only the supervisor can resume a child or rename a different run.
	ownerOnly := input.Action == "resume" || input.Action == "rename" && input.SessionID != "" && input.SessionID != g.primary().identity.RunID
	if local != nil && (ownerOnly || g.central != nil && (input.Action == "" || input.Action == "list" || input.Action == "search" || input.Action == "last" || input.Action == "tell" || input.Action == "ask")) {
		cl, ownerPath, err := g.s.core.SupervisorClient(ctx, "")
		if err != nil {
			return nil, "", nil, err
		}
		if ownerPath != path {
			return nil, "", nil, denied("supervisor changed")
		}
		local, err = g.s.core.OwnerProvider(ctx, cl, path, g.s.call.Surface)
		if err != nil {
			return nil, "", nil, err
		}
		if g.s.central == nil {
			return local, path, nil, nil
		}
		if !ownerOnly {
			local = &localDirectory{Provider: binding.provider, owner: local}
		}
	} else if g.s.central == nil {
		return binding.messageProvider(ctx, raw)
	}
	if binding != nil && !ownerOnly {
		if err := binding.provider.Prepare(ctx); err != nil {
			return nil, "", nil, err
		}
	}
	if err := g.central.provider.Prepare(ctx); err != nil {
		return nil, "", nil, err
	}
	return &CombinedProvider{Provider: g.central.provider, local: func() router.Provider { return local }, action: input.Action, outgoing: &g.outgoing, resumed: &g.resumed}, path, nil, nil
}
