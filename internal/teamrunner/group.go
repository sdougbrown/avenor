package teamrunner

import (
	"sync"

	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

// GroupRuns binds broker identities to provider sessions for one team run.
type GroupRuns struct {
	mu       sync.Mutex
	sessions map[string]memberRun
	byPhase  map[string]string
}
type memberRun struct{ id, token string }

// Prepare reuses a resumed session's credentials. The caller owns cleanup of new runs.
func (g *GroupRuns) Prepare(opts *runtime.StartOptions, name, prev, repo string) (bool, error) {
	var run memberRun
	var reused bool
	if prev != "" {
		g.mu.Lock()
		run, reused = g.sessions[prev]
		g.mu.Unlock()
	}
	if !reused {
		run.id = broker.MakeToken()
		token, err := opts.Broker.CreateRun(run.id, name)
		if err != nil {
			return false, err
		}
		run.token = token
		g.mu.Lock()
		if g.byPhase == nil {
			g.byPhase = make(map[string]string)
		}
		prevRunID := g.byPhase[name]
		g.byPhase[name] = run.id
		g.mu.Unlock()
		if prevRunID != "" {
			opts.Broker.DeleteRun(prevRunID)
		}
		opts.Broker.UpdateSessionInfoIfToken(run.id, token, &broker.SessionInfo{Kind: "agent", Model: opts.Model, Dir: opts.Dir, Repo: repo, Status: "running"})
	}
	on := true
	opts.RuntimeID, opts.BrokerToken, opts.Label = run.id, run.token, name
	opts.MessagingOn, opts.Messaging = true, &on
	return reused, nil
}

func (g *GroupRuns) Remember(sessionID string, opts runtime.StartOptions) {
	if sessionID == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.sessions == nil {
		g.sessions = make(map[string]memberRun)
	}
	g.sessions[sessionID] = memberRun{opts.RuntimeID, opts.BrokerToken}
}
