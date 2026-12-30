package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/localhttp"
	"github.com/sdougbrown/avenor/internal/runtime"
)

type publication struct {
	SessionID string `json:"session_id"`
	Target    string `json:"target"`
	Dir       string `json:"dir"`
	Status    string `json:"status"`
	Pending   bool   `json:"pending_permission"`
	Title     string `json:"title"`
	Sequence  uint64 `json:"sequence"`
	Output    string `json:"final_output"`
	Reason    string `json:"stop_reason"`
	Truncated bool   `json:"truncated"`
}

func (s *session) repo(ctx context.Context, dir string) string {
	if dir == "" {
		return ""
	}
	if name, ok := s.repos.Load(dir); ok {
		return name.(string)
	}
	cmd := exec.CommandContext(ctx, "git", "-C", dir, "rev-parse", "--show-toplevel")
	cmd.Env = runtime.ScrubIdentityEnv(cmd.Environ())
	top, err := cmd.Output()
	if err != nil {
		return ""
	}
	name := filepath.Base(strings.TrimSpace(string(top)))
	s.repos.Store(dir, name)
	return name
}
func (s *session) publish(ctx context.Context, r request) response {
	var p publication
	if json.Unmarshal(r.Params, &p) != nil || (p.Target != "" && p.Target != "both" && p.Target != "bound" && p.Target != "central") {
		return r.reject(-32602, "invalid publication parameters")
	}
	result := map[string]any{"ok": true}
	var g *generation
	if p.SessionID != "" {
		g = s.bound(p.SessionID)
	} else {
		ambiguous := false
		s.conversations.Range(func(id, _ any) bool {
			if cur := s.bound(id.(string)); cur != nil {
				if g != nil {
					ambiguous = true
					return false
				}
				g = cur
			}
			return true
		})
		if ambiguous {
			return r.reject(-32602, "session_id required when multiple sessions are bound")
		}
	}
	// A title event can precede first use. Only session.bind creates a peer.
	if g == nil {
		return r.reply(result)
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	stop := context.AfterFunc(g.ctx, cancel)
	defer stop()
	queuedTurn := r.Method == "session.last_turn" && s.host == "pi"
	if queuedTurn {
		if s.child != nil {
			return r.reply(result)
		}
		turn, done, err := g.queueTurn(ctx, p)
		if err != nil {
			return r.reject(-32603, err.Error())
		}
		if done == nil {
			return r.reply(result)
		}
		p = turn
		defer func() { done(result["ok"] == true) }()
	}
	attempted, succeeded := 0, 0
	nonRefusedFailure := false
	failureMsg := ""
	for _, target := range []struct {
		name string
		b    *bindingState
	}{{"bound", g.owner.Load()}, {"central", g.central}} {
		if target.b == nil || target.b.invalid.Load() || (p.Target != "" && p.Target != "both" && p.Target != target.name) {
			continue
		}
		if g.ctx.Err() != nil {
			break
		}
		attempted++
		err := g.write(ctx, target.b, r.Method, p)
		key := target.name + ":" + r.Method
		if err == nil {
			succeeded++
			g.publication.Lock()
			delete(g.failures, key)
			g.publication.Unlock()
			continue
		}
		var status *localhttp.StatusError
		msg := "failed to publish " + r.Method
		refused := r.Method == "session.harness_name" && errors.As(err, &status) && (status.Code == "invalid_name" || status.Code == "invalid-name")
		if refused {
			msg = "broker refused the session title"
			result["refused"], result["message"] = true, msg
		} else {
			nonRefusedFailure = true
			if failureMsg == "" {
				failureMsg = msg
			}
		}
		g.publication.Lock()
		report := !g.failures[key]
		g.failures[key] = true
		g.publication.Unlock()
		if report && g.ctx.Err() == nil {
			g.s.notice(g.ctx, g.id, target.name, err, "publication_failed", msg, false)
		}
	}
	if nonRefusedFailure || (queuedTurn || attempted > 0) && succeeded == 0 {
		result["ok"] = false
		if failureMsg == "" {
			failureMsg = "failed to publish " + r.Method
		}
		result["error"] = failureMsg
	}
	return r.reply(result)
}

// queueTurn keeps only the newest waiting turn. A failed write leaves it
// eligible for retry; the publisher never holds publication across I/O.
func (g *generation) queueTurn(ctx context.Context, p publication) (publication, func(bool), error) {
	for {
		g.publication.Lock()
		if g.closed || (g.sent != 0 && p.Sequence <= g.sent) {
			g.publication.Unlock()
			return publication{}, nil, nil
		}
		if g.pending == nil || g.pending.Sequence < p.Sequence {
			g.pending = &p
		}
		if wait := g.sending; wait != nil {
			g.publication.Unlock()
			select {
			case <-ctx.Done():
				return publication{}, nil, ctx.Err()
			case <-wait:
				continue
			}
		}
		turn := *g.pending
		g.sending = make(chan struct{})
		g.publication.Unlock()
		return turn, func(ok bool) {
			g.publication.Lock()
			defer g.publication.Unlock()
			if ok {
				g.sent = turn.Sequence
				if g.pending.Sequence == turn.Sequence {
					g.pending = nil
				}
			}
			close(g.sending)
			g.sending = nil
		}, nil
	}
}

func (g *generation) write(ctx context.Context, b *bindingState, method string, p publication) error {
	t := b.provider
	switch method {
	case "session.activity":
		backend, sessionID := g.s.host, g.native
		if b == g.owner.Load() {
			if g.s.child == nil {
				sessionID = g.id
			}
			backend, _ = messaging.BindHostBackend(backend)
		}
		return t.Heartbeat(ctx, localhttp.HeartbeatRequest{Backend: backend, SessionID: sessionID, Status: p.Status, PendingPermission: p.Pending, Dir: p.Dir, Repo: g.s.repo(ctx, p.Dir)})
	case "session.harness_name":
		return t.SetSessionName(ctx, p.Title)
	default:
		p.Reason = events.NormalizeStopReason(p.Reason)
		output := events.BoundedFinalOutput(p.Output)
		return t.SetLastMessage(ctx, localhttp.LastMessageRequest{Sequence: p.Sequence, StopReason: p.Reason, FinalOutput: output, Truncated: p.Truncated || output != p.Output})
	}
}
