package bridge

import (
	"context"
	"errors"
	"sync"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/router"
)

// Origins outlive individual tool calls, but never cross session generations.
// Equal ids from independent authorities are not credentials.
type origins struct {
	mu  sync.Mutex
	ids map[string]origin
}

type origin struct {
	provider       router.Provider
	runtime, label string
}

func (o *origins) remember(id string, p origin) {
	if id == "" {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.ids == nil {
		o.ids = make(map[string]origin)
	}
	if old, ok := o.ids[id]; ok {
		if old != p {
			o.ids[id] = origin{}
		}
		return
	}
	// Withdrawal and resume must route back to the original broker for the entire generation.
	o.ids[id] = p
}
func (o *origins) owner(id string) origin {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.ids[id]
}

// CombinedProvider is request-scoped: one router execution resolves once and
// keeps that authority through RunState, Send, Wait and Resume. Only the
// generation's origin tables are shared across concurrent calls.
type CombinedProvider struct {
	router.Provider   // central, including self updates, group and preflight
	local             func() router.Provider
	action            string
	outgoing, resumed *origins
	route             router.Provider
	claim             router.AskClaimer
	ambiguous         bool
	directory         *listing
}

func (p *CombinedProvider) Caller() messaging.Caller {
	return messaging.Caller{Kind: messaging.CallerOwner, RunID: p.source().Caller().RunID}
}
func (p *CombinedProvider) Role() string { return "host" }
func (p *CombinedProvider) source() router.Provider {
	if p.route != nil {
		return p.route
	}
	return p.Provider
}
func (p *CombinedProvider) localSource() router.Provider {
	if p.local != nil {
		if l := p.local(); l != p.Provider {
			return l
		}
	}
	return nil
}
func identity(p router.Provider) messaging.Identity {
	return messaging.Identity{RunID: p.Caller().RunID}
}
func denied(message string) error { return &router.ToolError{Code: "not_permitted", Message: message} }

type listing struct {
	rows       []messaging.PeerRecord
	localCount int
	aliases    map[string]string
	hidden     map[string]bool
}

func readListing(ctx context.Context, p router.Provider) (messaging.PeersResult, []messaging.PeerRecord, error) {
	res, err := p.Peers(ctx, messaging.PeersRequest{Sender: identity(p), Generation: p.Generation()})
	rows, err := messaging.PeerRecords(res, p.Caller().RunID, err)
	return res, rows, err
}
func (p *CombinedProvider) list(ctx context.Context, local router.Provider) (listing, error) {
	if p.directory != nil {
		return *p.directory, nil
	}
	l, err := p.loadDirectory(ctx, local)
	if err == nil {
		p.directory = &l
	}
	return l, err
}
func (p *CombinedProvider) loadDirectory(ctx context.Context, local router.Provider) (listing, error) {
	central, remote, err := readListing(ctx, p.Provider)
	l := listing{aliases: map[string]string{}, hidden: map[string]bool{}}
	if local == nil {
		l.rows = remote
		return l, err
	}
	host, rows, localErr := readListing(ctx, local)
	remoteIDs := map[string]bool{}
	runs := map[string]bool{}
	for _, row := range remote {
		remoteIDs[row.RunID] = true
		if row.Conversation != nil {
			for _, id := range row.RunIDs {
				runs[id] = true
			}
		}
	}
	if host.ParentGeneration != "" && host.ParentGeneration == central.Generation {
		for _, peer := range host.Peers {
			key, id := peer.ParentKey, peer.RunID
			if key == "" {
				continue
			}
			switch {
			case key == id && remoteIDs[id]:
				l.hidden[id] = true
			case central.Conversations != nil:
				if p.action != "resume" && runs[key] {
					l.hidden[id] = true
				}
			case key != id:
				l.aliases[key] = id
			}
		}
	}
	for _, row := range rows {
		hidden := l.hidden[row.RunID]
		if row.Conversation != nil {
			for _, id := range row.RunIDs {
				hidden = hidden || l.hidden[id]
			}
		}
		if !hidden {
			row.Self = false
			l.rows = append(l.rows, row)
		}
	}
	l.localCount = len(l.rows)
	for _, row := range remote {
		if l.aliases[row.RunID] == "" {
			l.rows = append(l.rows, row)
		}
	}
	return l, errors.Join(err, localErr)
}
func (p *CombinedProvider) Peers(ctx context.Context, _ messaging.PeersRequest) (messaging.PeersResult, error) {
	l, err := p.list(ctx, p.localSource())
	return messaging.PeersResult{Records: l.rows, Generation: p.Generation()}, err
}
func (p *CombinedProvider) Resolve(ctx context.Context, ref, node string) (messaging.Resolution, error) {
	if owner := p.resumed.owner(ref); owner.provider != nil && node == "" {
		p.route = owner.provider
		return messaging.Resolution{Match: messaging.MatchUnique, PublicRunID: ref, RunID: owner.runtime, Label: owner.label}, nil
	}
	local := p.localSource()
	l, err := p.list(ctx, local)
	if err != nil {
		return messaging.Resolution{}, err
	}
	var public messaging.Resolution
	if local != nil {
		if alias := l.aliases[ref]; alias != "" {
			ref = alias
			l.rows = l.rows[:l.localCount]
		}
		public, err = local.Resolve(ctx, ref, node)
		if err != nil {
			return messaging.Resolution{}, err
		}
		if public.Match == messaging.MatchUnique && public.PublicRunID == ref && !l.hidden[public.RunID] {
			found := false
			for _, row := range l.rows[:l.localCount] {
				if row.RunID == ref {
					found = true
				}
			}
			if !found {
				l.rows = append([]messaging.PeerRecord{{RunID: ref, Label: public.Label, Node: node}}, l.rows...)
				l.localCount++
			}
		}
	}
	hit := messaging.MatchPeerRecordsOnNode(l.rows, ref, ref == p.Caller().RunID, node)
	if hit.Match != messaging.MatchUnique {
		return hit, nil
	}
	for _, row := range l.rows[:l.localCount] {
		if hit.Conversation != nil && hit.Conversation == row.Conversation || hit.Conversation == nil && hit.RunID == row.RunID {
			p.route = local
			if public.PublicRunID == ref && public.Match == messaging.MatchUnique {
				return public, nil
			}
			resolved, err := local.Resolve(ctx, row.RunID, node)
			if err == nil && resolved.Match != messaging.MatchUnique {
				err = errors.New("peer changed during resolution")
			}
			return resolved, err
		}
	}
	p.route = p.Provider
	return hit, nil
}
func (p *CombinedProvider) RunState(ctx context.Context, id string) (messaging.RunFacts, error) {
	return p.source().RunState(ctx, id)
}
func (p *CombinedProvider) Last(ctx context.Context, id string) (messaging.PeerLast, error) {
	return p.source().Last(ctx, id)
}
func (p *CombinedProvider) Resume(ctx context.Context, r messaging.ResumeRequest) (messaging.ResumeResult, error) {
	src := p.source()
	res, err := src.Resume(ctx, r)
	if err == nil {
		runtime := res.RuntimeID
		if runtime == "" {
			runtime = res.RunID
		}
		p.resumed.remember(res.RunID, origin{src, runtime, res.Label})
	}
	return res, err
}
func (p *CombinedProvider) Send(ctx context.Context, r messaging.SendRequest) (messaging.SendResult, error) {
	src := p.source()
	r.From = identity(src)
	r.Generation = src.Generation()
	result, err := src.Send(ctx, r)
	if !r.NoReply {
		p.outgoing.remember(result.MessageID, origin{provider: src})
	}
	return result, err
}
func (p *CombinedProvider) Wait(ctx context.Context, r messaging.WaitRequest) (messaging.WaitResult, error) {
	src := p.source()
	r.Sender = identity(src)
	r.Generation = src.Generation()
	return src.Wait(ctx, r)
}
func (p *CombinedProvider) Withdraw(ctx context.Context, r messaging.WithdrawRequest) (messaging.WithdrawResult, error) {
	src := p.outgoing.owner(r.MessageID).provider
	if src == nil {
		return messaging.WithdrawResult{}, denied("this session does not own that outbound message")
	}
	r.Sender = identity(src)
	r.Generation = src.Generation()
	return src.Withdraw(ctx, r)
}
func (p *CombinedProvider) Rename(ctx context.Context, r messaging.RenameRequest) (messaging.RenameResult, error) {
	if r.SessionID == "" || r.SessionID == p.Caller().RunID {
		return p.Provider.Rename(ctx, r)
	}
	if local := p.localSource(); local != nil {
		return local.Rename(ctx, r)
	}
	return messaging.RenameResult{}, denied("no local supervisor owns that session")
}
func (p *CombinedProvider) Group(ctx context.Context, r messaging.GroupRequest) (messaging.GroupResponse, error) {
	if g, ok := p.Provider.(messaging.GroupProvider); ok {
		return g.Group(ctx, r)
	}
	return messaging.GroupResponse{}, denied("group requires a central peer")
}
func (p *CombinedProvider) ClaimAsk(id string) (string, bool) {
	var asker string
	for _, src := range []router.Provider{p.localSource(), p.Provider} {
		c, ok := src.(router.AskClaimer)
		if !ok {
			continue
		}
		a, found := c.ClaimAsk(id)
		if !found {
			continue
		}
		if p.claim != nil {
			p.claim.RestoreAsk(id, asker)
			c.RestoreAsk(id, a)
			p.ambiguous = true
			return "", false
		}
		p.route, p.claim, asker = src, c, a
	}
	return asker, p.claim != nil
}
func (p *CombinedProvider) RestoreAsk(id, asker string) {
	if p.claim != nil {
		p.claim.RestoreAsk(id, asker)
	}
}
func (p *CombinedProvider) Reply(ctx context.Context, r messaging.ReplyRequest) (messaging.SendResult, error) {
	if p.ambiguous {
		return messaging.SendResult{}, denied("multiple identities own that inbound message")
	}
	src := p.source()
	r.From = identity(src)
	result, err := src.Reply(ctx, r)
	if !restoreReply(result, err) {
		p.claim = nil
	}
	return result, err
}
