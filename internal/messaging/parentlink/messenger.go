package parentlink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/sdougbrown/avenor/internal/messaging"
)

// Messenger is one broker's parent-aware messaging seam. It answers from the
// broker's own queues and ask store first, forwards upward only what no local
// run can answer, and relays downward into the queue of the run a registered
// child owns. A broker with neither a parent nor a registered child composes
// nothing but its own local seam, so its behavior is unchanged.
type Messenger struct {
	local messaging.Seam
	// childID is this branch's identity at its parent, which namespaces the keys
	// the parent addresses this branch's own runs by.
	childID string
	// up is this branch's link to its parent broker, nil when it has none.
	up *Link
	// down relays into the children that registered with this broker. It is
	// built for every broker, because a child may register at any time.
	registry *Registry
	down     *relay
}

// New builds one broker's parent-aware messaging.
//
// A parent URL is required for the upward direction; a broker that only parents
// children is built with the same call and no parent URL. The generation is
// always required, because the relay reads it on every hop it takes into a
// child, and a parent URL adds the run set the link publishes.
func New(opts Options, local messaging.Seam) (*Messenger, error) {
	if local == nil {
		return nil, fmt.Errorf("%w: a parent-aware messenger composes a local seam", messaging.ErrInvalidRequest)
	}
	m := &Messenger{local: local, childID: opts.ChildID, registry: NewRegistry()}
	if opts.ParentURL != "" {
		link, err := NewLink(opts)
		if err != nil {
			return nil, err
		}
		m.up = link
	}
	down, err := newRelay(opts, m.registry)
	if err != nil {
		return nil, err
	}
	m.down = down
	return m, nil
}

// Start publishes this branch's claim to its parent and keeps it published.
func (m *Messenger) Start(ctx context.Context) error {
	if m.up == nil {
		return nil
	}
	return m.up.Start(ctx)
}

// RunChanged asks the link to re-publish this branch's run set after a change.
func (m *Messenger) RunChanged() {
	if m.up != nil {
		m.up.RunChanged()
	}
}

// Close retracts this branch's claim and releases the links.
func (m *Messenger) Close() error {
	var err error
	if m.up != nil {
		err = m.up.Close()
	}
	if closeErr := m.down.Close(); closeErr != nil {
		err = errors.Join(err, closeErr)
	}
	return err
}

// Send admits an ask locally, in a child's queue through a relay, or in the
// parent broker's store. The parent's store answers only when no branch here
// can. A run the local broker holds a record for is answered or refused here,
// even when its peer lease has expired. The target lives on this broker, so
// the send never travels upward.
func (m *Messenger) Send(ctx context.Context, req messaging.SendRequest) (messaging.SendResult, error) {
	if m.registry.Owns(req.To.RunID) {
		return m.sendToChild(ctx, req)
	}
	if m.up == nil || m.local.Holds(req.To.RunID) {
		return m.local.Send(ctx, req)
	}
	return m.up.Send(ctx, req)
}

// sendToChild admits the one edge a cross-branch ask owns in this broker's store
// and relays the message into the child's queue afterwards. The admission never
// performs network I/O, so the relay cannot run under the store's lock.
func (m *Messenger) sendToChild(ctx context.Context, req messaging.SendRequest) (messaging.SendResult, error) {
	if req.NoReply {
		// A tell allocates no edge, so nothing is admitted here.
		if err := m.down.Tell(ctx, messaging.TellRequest{
			FromRunID:     req.From.RunID,
			ToRunID:       req.To.RunID,
			Kind:          "agent_message",
			Payload:       json.RawMessage(req.Body),
			CorrelationID: req.MessageID,
		}); err != nil {
			return messaging.SendResult{Outcome: messaging.OutcomeNotSent, MessageID: req.MessageID, Generation: req.Generation}, err
		}
		return messaging.SendResult{Outcome: messaging.OutcomeSent, MessageID: req.MessageID, Generation: req.Generation}, nil
	}
	res, err := m.local.Send(ctx, req)
	if err != nil || res.Outcome != messaging.OutcomeSent {
		return res, err
	}
	if err := m.down.Ask(ctx, req); err != nil {
		// The relay never reached the branch, so the edge this broker just
		// admitted is retracted instead of left waiting for a reply that cannot
		// arrive. Nothing was forwarded, so nothing is recalled.
		_, _ = m.local.Withdraw(ctx, messaging.WithdrawRequest{
			Sender:     req.From,
			MessageID:  req.MessageID,
			Generation: req.Generation,
		})
		return messaging.SendResult{Outcome: messaging.OutcomeNotSent, MessageID: req.MessageID, Generation: req.Generation}, err
	}
	return res, nil
}

// Wait blocks for the reply to an ask this messenger routed.
func (m *Messenger) Wait(ctx context.Context, req messaging.WaitRequest) (messaging.WaitResult, error) {
	if m.up != nil {
		if _, ok := m.up.hopOf(req.Sender.RunID, req.MessageID); ok {
			return m.up.Wait(ctx, req)
		}
	}
	return m.local.Wait(ctx, req)
}

// Withdraw withdraws an ask this messenger routed.
func (m *Messenger) Withdraw(ctx context.Context, req messaging.WithdrawRequest) (messaging.WithdrawResult, error) {
	if m.up != nil {
		if _, ok := m.up.hopOf(req.Sender.RunID, req.MessageID); ok {
			return m.up.Withdraw(ctx, req)
		}
	}
	return m.local.Withdraw(ctx, req)
}

// Reply completes the ask edge MessageID names. A relayed ask records its reply
// route on the hop it arrived on, so the reply follows that hop instead of
// degrading into a second delivery. The link's result is returned as-is, so the
// edge generation the reply followed is carried to the caller instead of lost.
func (m *Messenger) Reply(ctx context.Context, req messaging.ReplyRequest) (messaging.SendResult, error) {
	res, err := m.local.Reply(ctx, req)
	if err != nil || res.Outcome != messaging.OutcomeEdgeAbsent || m.up == nil {
		return res, err
	}
	return m.up.Reply(ctx, req)
}

// Tell publishes a fire-and-forget message. A run the local broker holds a
// record for is published or refused here, the same rule a send follows.
func (m *Messenger) Tell(ctx context.Context, req messaging.TellRequest) error {
	if m.registry.Owns(req.ToRunID) {
		return m.down.Tell(ctx, req)
	}
	if m.up == nil || m.local.Holds(req.ToRunID) {
		return m.local.Tell(ctx, req)
	}
	return m.up.Tell(ctx, req)
}

// Reachable reports whether runID can be reached from here. A branch with a
// parent reports every target it cannot answer itself as reachable. The parent
// is the authority on what its descendants own, and the ask that follows
// carries the refusal back. A non-descendant run the local broker holds a
// record for is a local target whatever its peer lease says and never leaves
// this broker. A descendant summary-only record is held only for discovery and
// reports unreachable because it has no relay hop.
func (m *Messenger) Reachable(runID string) bool {
	if m.registry.Owns(runID) {
		// A summary has a local record for discovery but no relay hop.
		_, ok := m.registry.Hop(runID)
		return ok
	}
	return m.local.Holds(runID) || m.up != nil
}

// Holds reports whether the local seam holds a record for runID, whatever the
// run's peer lease says.
func (m *Messenger) Holds(runID string) bool {
	return m.local.Holds(runID)
}

// Peers lists the participants reachable from here: this broker's own runs,
// narrowed to what the authenticated caller may see, plus the runs its parent
// exports to it. A parent lists this branch's own runs again under the key it
// addresses them by, which is an alias: the branch already lists them under the
// IDs it knows them by. A listing the parent could not finish reports the error
// beside the peers that were reached.
func (m *Messenger) Peers(ctx context.Context, req messaging.PeersRequest) (messaging.PeersResult, error) {
	result, err := m.local.Peers(ctx, req)
	caller, _ := messaging.CallerRun(ctx)
	peers := m.registry.Export(result.Peers, caller)
	if req.Target != "" {
		for _, peer := range peers {
			if peer.RunID == req.Target {
				result.Peers = []messaging.Peer{peer}
				result.Conversations = messaging.ProjectConversations(result.Peers)
				return result, err
			}
		}
	}
	if m.up == nil {
		// Descendant routes are hidden from branches. Export only membership
		// names for the caller's own claims, never sibling routes.
		if owner, ok := m.registry.Owner(caller); ok {
			for _, p := range result.Peers {
				if p.Source == nil || len(p.Source.Groups) == 0 {
					continue
				}
				if branch, ok := m.registry.Owner(p.RunID); ok && branch == owner {
					if result.BranchGroups == nil {
						result.BranchGroups = make(map[string][]string)
					}
					result.BranchGroups[p.RunID] = p.Source.Groups
				}
			}
		}
		result.Peers = peers
		result.Conversations = messaging.ProjectConversations(peers)
		return result, err
	}
	remote, upErr := m.up.Peers(ctx)
	if upErr != nil {
		err = errors.Join(err, upErr)
	}
	seen := make(map[string]struct{}, len(peers))
	acceptedGeneration, accepted := m.up.acceptedKeys()
	for i, peer := range peers {
		seen[peer.RunID] = struct{}{}
		if acceptedGeneration != "" && acceptedGeneration == remote.Generation {
			peers[i].ParentKey = accepted[peer.RunID]
			if names := remote.BranchGroups[peers[i].ParentKey]; len(names) > 0 && peer.Source != nil {
				src := *peer.Source
				src.Groups = append(append([]string(nil), src.Groups...), names...)
				peers[i].Source = &src
			}
		}
	}
	for _, peer := range remote.Peers {
		// A literal run ID names the local run: a parent-exported run that
		// shares a local run's ID is shadowed by it, because the child could
		// not address the parent's run under that ID without also reaching its
		// own. Only IDs the local seam does not hold survive the dedup.
		if _, ok := seen[peer.RunID]; ok {
			continue
		}
		if runID, ok := localRunID(peer.RunID, m.childID); ok && m.local.Holds(runID) {
			continue
		}
		seen[peer.RunID] = struct{}{}
		peer.ParentKey = peer.RunID
		peers = append(peers, peer)
	}
	joined := messaging.PeersResult{Peers: peers, Generation: result.Generation, ParentGeneration: remote.Generation}
	// A mixed listing must not hide the peers of a legacy parent.
	if remote.Conversations != nil || len(remote.Peers) == 0 {
		joined.Conversations = messaging.ProjectConversations(peers)
	}
	return joined, err
}

// Last reads one run's recorded last turn. A run the local broker holds is
// answered here, a tombstone included: this reads history. A run a registered
// child branch owns is read from that child, because this broker holds only an
// adopted record of it and the turn lives there. The relay is for callers outside
// every child branch, as peer export is: a caller that is itself a registered
// child's run is refused as unavailable, because a sibling must not see another
// branch's runs at all. A caller with no run in the context, this broker's own
// supervisor, is served. Anything else goes to the parent, which is the authority
// on the runs it holds.
func (m *Messenger) Last(ctx context.Context, runID string) (messaging.PeerLast, error) {
	if m.registry.Owns(runID) {
		if caller, _ := messaging.CallerRun(ctx); !m.registry.Visible(caller, runID) {
			return messaging.PeerLast{}, fmt.Errorf("%w: run %q belongs to a child branch", messaging.ErrTargetUnavailable, runID)
		}
		return m.down.Last(ctx, runID)
	}
	if m.up == nil || m.local.Holds(runID) {
		return m.local.Last(ctx, runID)
	}
	return m.up.Last(ctx, runID)
}

// Receive drains the messages queued for the caller. A branch serves them from
// the same local seam every other operation falls back to.
func (m *Messenger) Receive(ctx context.Context, req messaging.ReceiveRequest) (messaging.ReceiveResult, error) {
	return m.local.Receive(ctx, req)
}

// Preflight reports the protocol and generation of the local seam.
func (m *Messenger) Preflight(ctx context.Context) (messaging.PreflightResult, error) {
	return m.local.Preflight(ctx)
}

// Owns reports whether runID belongs to a registered child broker.
func (m *Messenger) Owns(runID string) bool { return m.registry.Owns(runID) }

// Key reports the run ID this broker addresses childID's runID by.
func (m *Messenger) Key(childID, runID string) string { return ParentRunKey(childID, runID) }

// Register adopts one child broker's claim on the runs it owns.
func (m *Messenger) Register(reg messaging.DescendantRegistration) (messaging.DescendantClaim, error) {
	return m.registry.Register(reg)
}

// Deregister retires one child and reports the run keys it had claimed with the
// credential each claim carried, but only while the registration still resolves
// to the closing branch's view; a registration a same-identity replacement
// replaced is refused with messaging.ErrGenerationMismatch and nothing is
// retired.
func (m *Messenger) Deregister(childID string, reg messaging.DescendantRegistration) (map[string]string, error) {
	return m.registry.Deregister(childID, reg)
}

// RecordRelay binds a relayed ask's reply route before the ask is exposed.
func (m *Messenger) RecordRelay(route messaging.RelayRoute) error {
	if m.up == nil {
		return fmt.Errorf("%w: this broker was relayed an ask but has no parent to answer it", messaging.ErrUnsupportedOperation)
	}
	return m.up.RecordRelay(route)
}

// Registry exposes the descendant registry for a host that reports on it.
func (m *Messenger) Registry() *Registry { return m.registry }

var (
	_ messaging.Seam       = (*Messenger)(nil)
	_ messaging.ParentLink = (*Messenger)(nil)
)

func (m *Messenger) Group(ctx context.Context, r messaging.GroupRequest) (messaging.GroupResponse, error) {
	if p, ok := m.local.(messaging.GroupProvider); ok {
		return p.Group(ctx, r)
	}
	return messaging.GroupResponse{}, messaging.ErrTargetUnavailable
}
func (m *Messenger) UpstreamGroup(ctx context.Context, r messaging.GroupRequest) (messaging.GroupResponse, error) {
	if m.up == nil {
		return messaging.GroupResponse{}, messaging.ErrTargetUnavailable
	}
	return m.up.Group(ctx, r)
}
