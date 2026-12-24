package parentlink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/internal/httpbase"
)

// Timeouts the link applies to its own bookkeeping. A registration is a small
// request a caller may block on and a deregistration is best effort, so neither
// inherits the messaging wait budget.
const (
	registerTimeout   = 5 * time.Second
	deregisterTimeout = 2 * time.Second
)

// DefaultRefreshInterval is how often an idle link re-publishes its claim. A
// parent that was replaced while this branch was idle has no other way to learn
// about it: nothing here changed, so no run-set change fires and no upward
// operation runs.
const DefaultRefreshInterval = 15 * time.Second

// Options configure one branch's child link to its parent broker.
type Options struct {
	// ParentURL is the parent broker's http:// address. Empty means this branch
	// has no parent: nothing is forwarded upward.
	ParentURL string
	// Token is the bearer credential the parent broker's parent routes require.
	Token string
	// Endpoint is this broker's own http:// address, which the parent posts a
	// relay to. Required when ParentURL is set.
	Endpoint string
	// ChildID is this branch's durable identity at its parent. It survives a
	// restart: a branch that comes back under the same identity reclaims the runs
	// it held and retires the ones it stopped owning, which is what an unclean
	// stop leaves behind. Required when ParentURL is set.
	ChildID string
	// Runs reports the runs this branch owns, with the display names it knows
	// them by. It is read at every registration. Required when ParentURL is
	// set: the link publishes this branch's run set to its parent.
	Runs func() []messaging.RunClaim
	// Generation reports this broker's current ask generation. Required: the
	// link pins it and the relay binds every hop to it.
	Generation func() string
	// DisplayName reports the display name this broker resolves for a run. A
	// relay carries it, so the branch that receives the ask reads the name the
	// asking branch gave it instead of an unresolved run ID.
	DisplayName func(runID string) string
	// RetireRun retires the host broker's own record for a run this branch stops
	// owning after a relay found the owning branch gone: the retirement is
	// conditional on the record still carrying the credential the run's claim
	// carried in the registration the failed relay was posted against, so a
	// replacement branch that registered while the refusal was in flight keeps
	// its record. Nil leaves the record to the host.
	RetireRun func(runID, token string)
	// RefreshInterval bounds how long an idle branch stays absent from a
	// replaced parent. Zero uses DefaultRefreshInterval.
	RefreshInterval time.Duration
	// Timeout bounds one request to a peer broker. Zero uses the messaging
	// default.
	Timeout time.Duration
}

// askKey identifies one ask this branch forwarded upward.
type askKey struct {
	Sender    string
	MessageID string
}

// askHop is the hop one forwarded ask was admitted on, so a wait or a
// withdrawal reaches the store that owns the edge instead of this one.
type askHop struct {
	generation string
	recordedAt time.Time
}

// relayRoute is one ask an ancestor relayed into this branch: the run that
// asked and the generation the ancestor's ask store admitted the edge under.
type relayRoute struct {
	askerRunID     string
	edgeGeneration string
	recordedAt     time.Time
}

// Link is one branch's child link to its parent broker. It registers the runs
// this branch owns, forwards the operations no local run can answer, and
// records the per-hop route of every ask so a wait, a withdrawal or a reply
// follows the hop the ask was admitted on.
type Link struct {
	opts   Options
	client *httpbase.Client

	// regMu serializes registrations so one run-set change never races another
	// for the parent's view of this branch.
	regMu sync.Mutex

	mu         sync.Mutex
	generation string
	tokens     map[string]string
	keys       map[string]string
	asks       map[askKey]askHop
	relays     map[string]relayRoute
	closed     bool
	closedCh   chan struct{}

	// published is the claim the parent last accepted and the generation it was
	// published under: the view a closing branch sends with its deregistration,
	// so the parent can refuse one that no longer matches what it holds. A
	// publication that failed left the parent's registration alone, so the view
	// is updated only when one is accepted.
	published           []messaging.RunClaim
	publishedGeneration string

	dirty chan struct{}
	wg    sync.WaitGroup
}

// NewLink builds one branch's link to its parent broker.
func NewLink(opts Options) (*Link, error) {
	if opts.ParentURL == "" {
		return nil, fmt.Errorf("%w: parent broker URL is required", messaging.ErrInvalidRequest)
	}
	if opts.Endpoint == "" {
		return nil, fmt.Errorf("%w: this broker's endpoint is required to register with a parent", messaging.ErrInvalidRequest)
	}
	if opts.Runs == nil || opts.Generation == nil {
		return nil, fmt.Errorf("%w: the link needs this broker's runs and its generation", messaging.ErrInvalidRequest)
	}
	if opts.ChildID == "" {
		// A minted identity cannot reclaim anything after a restart, so a link
		// without a durable one is refused instead of quietly registering as a
		// branch nobody can replace.
		return nil, fmt.Errorf("%w: this branch's durable child identity is required to register with a parent", messaging.ErrInvalidRequest)
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = httpbase.DefaultRequestTimeout
	}
	if opts.RefreshInterval <= 0 {
		opts.RefreshInterval = DefaultRefreshInterval
	}
	opts.ParentURL = strings.TrimRight(opts.ParentURL, "/")
	return &Link{
		opts:     opts,
		client:   httpbase.New(ErrUnsupportedParentProtocol, timeout),
		tokens:   map[string]string{},
		keys:     map[string]string{},
		asks:     map[askKey]askHop{},
		relays:   map[string]relayRoute{},
		closedCh: make(chan struct{}),
		dirty:    make(chan struct{}, 1),
	}, nil
}

// Start publishes this branch's claim to the parent broker and then keeps it
// published: a run-set change re-publishes it at once, and an idle branch
// re-publishes it on its refresh interval.
//
// The publication loop runs whether or not the first registration succeeded. A
// parent that is not up yet, or that was replaced, is reached by that loop; it
// does not wait for an upward operation that may never come.
func (l *Link) Start(ctx context.Context) error {
	l.wg.Add(1)
	go l.publishLoop(ctx)
	return l.Sync(ctx)
}

// RunChanged asks the link to re-publish this branch's run set. Changes are
// coalesced: a burst of run creation costs one registration.
func (l *Link) RunChanged() {
	select {
	case <-l.closedCh:
		return
	default:
	}
	select {
	case l.dirty <- struct{}{}:
	default:
	}
}

// publishLoop re-publishes the run set after a change and on every refresh
// interval. One loop owns every re-registration, so a change and a refresh
// coalesce instead of stacking goroutines; a parent that is unreachable keeps
// the claim it last accepted and the next tick retries it.
func (l *Link) publishLoop(ctx context.Context) {
	defer l.wg.Done()
	ticker := time.NewTicker(l.opts.RefreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-l.closedCh:
			return
		case <-ctx.Done():
			return
		case <-l.dirty:
		case <-ticker.C:
		}
		_ = l.Sync(ctx)
	}
}

// Sync publishes this branch's run set to the parent broker, pins the
// generation it answered with, and records the run ID the parent addresses each
// claimed run by. A registration replaces the previous claim, so a run this
// branch stopped owning is retired at the parent with it.
func (l *Link) Sync(ctx context.Context) error {
	l.regMu.Lock()
	defer l.regMu.Unlock()
	// The branch hands its parent the credentials its own runs already use, so
	// the parent forwards an ask as the run that asked and relays a message back
	// into the run's own queue.
	claims := l.opts.Runs()
	tokens := make(map[string]string, len(claims))
	for _, claim := range claims {
		if claim.Token != "" {
			tokens[claim.RunID] = claim.Token
		}
	}
	generation := l.opts.Generation()
	status, raw, err := l.post(ctx, pathRegister, map[string]any{
		"child_id":   l.opts.ChildID,
		"endpoint":   l.opts.Endpoint,
		"generation": generation,
		"runs":       claims,
	}, "", "", registerTimeout)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrParentUnavailable, err)
	}
	registered, err := decode(status, raw)
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.tokens = tokens
	l.published = claims
	l.publishedGeneration = generation
	l.noteKeysLocked(claims, registered.RunKeys)
	l.noteGenerationLocked(registered.Generation)
	l.mu.Unlock()
	return nil
}

// noteGenerationLocked pins the parent's generation. The routes recorded against
// a previous generation keep their own generation, so the hop that admitted them
// refuses them and each operation reports the replacement instead of replaying
// into it.
func (l *Link) noteGenerationLocked(generation string) {
	if generation == "" {
		return
	}
	l.generation = generation
}

// noteKeysLocked records the run ID the parent addresses each claimed run by. Every
// run the child claims is namespaced by that claim, so every upward operation names
// it the way the parent knows it; a run the parent reports no key for stays canonical.
func (l *Link) noteKeysLocked(claims []messaging.RunClaim, keys map[string]string) {
	recorded := make(map[string]string, len(claims))
	for _, claim := range claims {
		recorded[claim.RunID] = claim.RunID
		if key := keys[claim.RunID]; key != "" {
			recorded[claim.RunID] = key
		}
	}
	l.keys = recorded
}

// Close retracts this branch's claim and releases the link. The retraction is
// best effort: a parent that is already gone needs no cleanup, and a forwarded
// ask is never recalled.
func (l *Link) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	close(l.closedCh)
	l.mu.Unlock()
	l.wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), deregisterTimeout)
	defer cancel()
	l.mu.Lock()
	reg := messaging.DescendantRegistration{
		ChildID:    l.opts.ChildID,
		Endpoint:   l.opts.Endpoint,
		Generation: l.publishedGeneration,
		Runs:       l.published,
	}
	l.mu.Unlock()
	// A parent that cannot answer needs no cleanup: the claim dies with it. The
	// branch sends the view its parent last accepted, so a parent that holds a
	// same-identity replacement's registration refuses to retire it.
	_, _, _ = l.post(ctx, pathDeregister, map[string]any{
		"child_id":   reg.ChildID,
		"endpoint":   reg.Endpoint,
		"generation": reg.Generation,
		"runs":       reg.Runs,
	}, "", "", deregisterTimeout)
	return l.client.Close()
}

// Send forwards an ask to the parent broker, which admits the one edge the
// cross-branch ask owns.
func (l *Link) Send(ctx context.Context, req messaging.SendRequest) (messaging.SendResult, error) {
	fail := func(outcome messaging.Outcome, err error) (messaging.SendResult, error) {
		return messaging.SendResult{Outcome: outcome, MessageID: req.MessageID, Generation: req.Generation}, err
	}
	sender, token, generation, err := l.credentials(ctx, req.From.RunID)
	if err != nil {
		return fail(messaging.OutcomeNotSent, err)
	}
	payload, err := payloadForSender(req.Body, req.From.RunID, sender)
	if err != nil {
		return fail(messaging.OutcomeNotSent, err)
	}
	status, raw, err := l.post(ctx, pathSend, map[string]any{
		"from_run_id":   sender,
		"to_run_id":     req.To.RunID,
		"type":          "agent_message",
		"payload":       payload,
		"message_id":    req.MessageID,
		"generation":    generation,
		"expects_reply": !req.NoReply,
	}, sender, token, 0)
	if err != nil {
		if httpbase.NeverTransmitted(err) {
			return fail(messaging.OutcomeNotSent, fmt.Errorf("%w: %v", ErrParentUnavailable, err))
		}
		if !req.NoReply {
			// The request was transmitted, so the parent may have admitted the
			// edge even though its answer never arrived. Recording the hop is
			// what lets a later wait or withdrawal follow that edge instead of
			// falling back to this branch's empty store.
			l.recordAsk(req.From.RunID, req.MessageID, askHop{generation: generation})
		}
		return fail(messaging.OutcomePossiblyPending, fmt.Errorf("%w: %v", ErrParentUnavailable, err))
	}
	body, err := decode(status, raw)
	if err != nil {
		if errors.Is(err, messaging.ErrGenerationMismatch) {
			return fail(l.replacementOutcome(ctx, generation), err)
		}
		outcome := body.sendOutcomeOf()
		if !req.NoReply && outcome == messaging.OutcomePossiblyPending {
			// The parent answered without saying whether it admitted the edge,
			// so the hop is recorded for the same reason a lost answer is.
			l.recordAsk(req.From.RunID, req.MessageID, askHop{generation: generation})
		}
		return fail(outcome, err)
	}
	outcome := body.Outcome
	if !messaging.IsSendOutcome(outcome) {
		return fail(messaging.OutcomePossiblyPending,
			fmt.Errorf("%w: parent broker answered without a send outcome", ErrUnsupportedParentProtocol))
	}
	if !req.NoReply && (outcome == messaging.OutcomeSent || outcome == messaging.OutcomeWithdrawn ||
		outcome == messaging.OutcomePossiblyPending) {
		// The edge exists, or the parent answered without saying whether it
		// admitted it: either way a later wait or withdrawal follows the hop it
		// was admitted on instead of this branch's empty store.
		l.recordAsk(req.From.RunID, req.MessageID, askHop{generation: generation})
	}
	if outcome != messaging.OutcomeSent && outcome != messaging.OutcomeWithdrawn {
		return fail(outcome, nil)
	}
	return messaging.SendResult{Outcome: outcome, MessageID: req.MessageID, Generation: generation}, nil
}

// Wait blocks on the edge a forwarded ask was admitted on. The parent broker
// owns the edge, so this hop only translates the caller's generation into the
// one the parent pinned.
func (l *Link) Wait(ctx context.Context, req messaging.WaitRequest) (messaging.WaitResult, error) {
	key := askKey{Sender: req.Sender.RunID, MessageID: req.MessageID}
	route, ok := l.hopOf(req.Sender.RunID, req.MessageID)
	if !ok {
		return messaging.WaitResult{Outcome: messaging.OutcomeEdgeAbsent}, nil
	}
	sender, token, _, err := l.credentials(ctx, req.Sender.RunID)
	if err != nil {
		return messaging.WaitResult{Outcome: messaging.OutcomePossiblyPending}, err
	}
	timeout := httpbase.WaitTimeout(req.Timeout)
	status, raw, err := l.post(ctx, pathWait, map[string]any{
		"waiting_for": req.MessageID,
		"generation":  route.generation,
		"timeout_ms":  timeout.Milliseconds(),
	}, sender, token, timeout+messaging.CleanupDeadline)
	if err != nil {
		if httpbase.IsTransportCancelled(err) {
			// The caller's cancellation reached the wait, so the edge's fate is
			// unknown and the caller hears why, exactly as a local wait reports
			// its own cancellation.
			return messaging.WaitResult{Outcome: messaging.OutcomePossiblyPending}, err
		}
		if httpbase.NeverTransmitted(err) {
			// The connection was refused before any byte was written, so the
			// wait was never carried and the edge was never asked.
			return messaging.WaitResult{Outcome: messaging.OutcomeNotSent}, fmt.Errorf("%w: %v", ErrParentUnavailable, err)
		}
		return messaging.WaitResult{Outcome: messaging.OutcomePossiblyPending}, fmt.Errorf("%w: %v", ErrParentUnavailable, err)
	}
	body, err := decode(status, raw)
	if err != nil {
		if errors.Is(err, messaging.ErrGenerationMismatch) {
			if l.replacementOutcome(ctx, route.generation) == messaging.OutcomeLost {
				l.dropAsk(key)
				return messaging.WaitResult{Outcome: messaging.OutcomeLost}, nil
			}
			// The parent refused the pinned generation and the ask's fate is
			// unknown, so the wait reports the refusal the withdrawal reports
			// for the same state.
			return messaging.WaitResult{Outcome: messaging.OutcomePossiblyPending}, err
		}
		return messaging.WaitResult{Outcome: body.outcomeOf()}, err
	}
	switch body.Outcome {
	case messaging.OutcomeReplied:
		// A completed edge is consumed, so a later wait finds nothing here, the
		// same way the local store reports a consumed reply.
		l.dropAsk(key)
		return messaging.WaitResult{Outcome: messaging.OutcomeReplied, Reply: &messaging.InboundMessage{
			MessageID: body.MessageID,
			FromRunID: body.FromRunID,
			Sender:    body.Sender,
			Kind:      body.Kind,
			Payload:   body.Payload,
		}}, nil
	case messaging.OutcomeTimedOut, messaging.OutcomeWithdrawn, messaging.OutcomeLost, messaging.OutcomeEdgeAbsent:
		// The parent keeps the terminal fence, so the route stays and a repeat
		// wait reads the same verdict instead of a locally invented one.
		return messaging.WaitResult{Outcome: body.Outcome}, nil
	}
	return messaging.WaitResult{Outcome: messaging.OutcomePossiblyPending},
		fmt.Errorf("%w: parent broker answered without a wait outcome", ErrUnsupportedParentProtocol)
}

// Withdraw retracts the edge a forwarded ask was admitted on. It is best
// effort: an ask the parent already relayed into the next queue is not
// recalled.
func (l *Link) Withdraw(ctx context.Context, req messaging.WithdrawRequest) (messaging.WithdrawResult, error) {
	key := askKey{Sender: req.Sender.RunID, MessageID: req.MessageID}
	route, ok := l.hopOf(req.Sender.RunID, req.MessageID)
	if !ok {
		return messaging.WithdrawResult{Outcome: messaging.OutcomeEdgeAbsent}, nil
	}
	sender, token, _, err := l.credentials(ctx, req.Sender.RunID)
	if err != nil {
		return messaging.WithdrawResult{Outcome: messaging.OutcomePossiblyPending}, err
	}
	status, raw, err := l.post(ctx, pathWithdraw, map[string]any{
		"cancel_message_id": req.MessageID,
		"generation":        route.generation,
	}, sender, token, 0)
	if err != nil {
		return messaging.WithdrawResult{Outcome: messaging.OutcomePossiblyPending},
			fmt.Errorf("%w: %v", ErrParentUnavailable, err)
	}
	body, err := decode(status, raw)
	if err != nil {
		if errors.Is(err, messaging.ErrGenerationMismatch) {
			if l.replacementOutcome(ctx, route.generation) == messaging.OutcomeLost {
				l.dropAsk(key)
				return messaging.WithdrawResult{Outcome: messaging.OutcomeLost}, nil
			}
			return messaging.WithdrawResult{Outcome: messaging.OutcomePossiblyPending}, err
		}
		return messaging.WithdrawResult{Outcome: body.outcomeOf(), Fence: body.fenceAck()}, err
	}
	// A response that carries no withdrawal verdict describes no result, so
	// the withdrawal reports the protocol mismatch its sibling operations
	// report instead of an outcome outside the outcome set.
	if !messaging.IsWithdrawOutcome(body.Outcome) {
		return messaging.WithdrawResult{Outcome: messaging.OutcomePossiblyPending},
			fmt.Errorf("%w: parent broker answered with the outcome %q, which is not a withdrawal verdict",
				ErrUnsupportedParentProtocol, body.Outcome)
	}
	// The route stays: the parent keeps the terminal fence, so a repeat wait
	// reads the same verdict, exactly as a local withdrawal's fence does.
	return messaging.WithdrawResult{Outcome: body.Outcome, Fence: body.fenceAck()}, nil
}

// Reply sends a reply up the hop a relayed ask arrived on, so an asker in
// another branch sees its own edge complete instead of a second delivery. The
// result names the request's message id on every path and carries the edge
// generation the reply followed: the edge generation the route was admitted
// under, or the generation the parent named in its answer when it supplied one.
func (l *Link) Reply(ctx context.Context, req messaging.ReplyRequest) (messaging.SendResult, error) {
	fail := func(outcome messaging.Outcome, generation string, err error) (messaging.SendResult, error) {
		return messaging.SendResult{Outcome: outcome, MessageID: req.MessageID, Generation: generation}, err
	}
	route, ok := l.relayRoute(req.MessageID)
	if !ok || route.askerRunID != req.ToRunID {
		return fail(messaging.OutcomeEdgeAbsent, "", nil)
	}
	// The reply names the generation its edge was admitted under. A parent that
	// was replaced refuses it, and nothing is replayed onto the replacement.
	if current, pinned := l.pinnedGeneration(); pinned && current != route.edgeGeneration {
		l.dropRelay(req.MessageID)
		return fail(messaging.OutcomeLost, route.edgeGeneration, nil)
	}
	sender, token, _, err := l.credentials(ctx, req.From.RunID)
	if err != nil {
		return fail(messaging.OutcomeNotSent, route.edgeGeneration, err)
	}
	payload, err := payloadForSender(req.Body, req.From.RunID, sender)
	if err != nil {
		return fail(messaging.OutcomeNotSent, route.edgeGeneration, err)
	}
	status, raw, err := l.post(ctx, pathSend, map[string]any{
		"from_run_id": sender,
		"to_run_id":   req.ToRunID,
		"type":        "agent_message",
		"payload":     payload,
		"reply_to":    req.MessageID,
		"generation":  route.edgeGeneration,
	}, sender, token, 0)
	if err != nil {
		return fail(messaging.OutcomePossiblyPending, route.edgeGeneration, fmt.Errorf("%w: %v", ErrParentUnavailable, err))
	}
	body, err := decode(status, raw)
	if err != nil {
		if errors.Is(err, messaging.ErrGenerationMismatch) {
			l.dropRelay(req.MessageID)
			return fail(messaging.OutcomeLost, route.edgeGeneration, err)
		}
		return fail(body.outcomeOf(), route.edgeGeneration, err)
	}
	l.dropRelay(req.MessageID)
	// The parent's own generation, when it supplied one, is the generation the
	// reply completed under; otherwise the edge generation the route was
	// admitted under. Neither is emptied: a result without a generation would
	// read as an edge no generation ever admitted.
	generation := route.edgeGeneration
	if body.Generation != "" {
		generation = body.Generation
	}
	if body.Outcome == messaging.OutcomeReplied || body.Outcome == messaging.OutcomeEdgeAbsent || body.Outcome == messaging.OutcomeSent {
		return fail(body.Outcome, generation, nil)
	}
	return fail(messaging.OutcomePossiblyPending, generation,
		fmt.Errorf("%w: parent broker answered without a reply outcome", ErrUnsupportedParentProtocol))
}

// Tell forwards a tell to the parent broker, which hands it to the branch that
// owns the target.
func (l *Link) Tell(ctx context.Context, req messaging.TellRequest) error {
	sender, token, generation, err := l.credentials(ctx, req.FromRunID)
	if err != nil {
		return err
	}
	payload, err := payloadForSender(string(req.Payload), req.FromRunID, sender)
	if err != nil {
		return err
	}
	status, raw, err := l.post(ctx, pathSend, map[string]any{
		"from_run_id": sender,
		"to_run_id":   req.ToRunID,
		"type":        req.Kind,
		"payload":     payload,
		"generation":  generation,
	}, sender, token, 0)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrParentUnavailable, err)
	}
	_, err = decode(status, raw)
	return err
}

// Peers lists the runs the parent broker exports to this branch. The result
// carries the generation the parent answered with, so a caller that only sees
// the result knows which parent generation the listing is from. A parent that
// cannot finish the listing reports the error beside the peers it did return, so
// a partial list never reads as a complete one. Before the first successful
// registration the link syncs once, so a listing is never answered with a
// silent empty list just because no claim was published yet.
func (l *Link) Peers(ctx context.Context) (messaging.PeersResult, error) {
	status, raw, err := l.read(ctx, pathSessions)
	if err != nil {
		return messaging.PeersResult{}, err
	}
	body, err := decode(status, raw)
	if err != nil {
		return messaging.PeersResult{}, err
	}
	peers := make([]messaging.Peer, 0, len(body.Sessions))
	byRun := make(map[string]*messaging.ConversationSource)
	for _, c := range body.Conversations {
		for _, id := range c.RunIDs {
			runID := id
			conv := c
			conv.LastMessageTarget = nil
			stamp := body.LastMessageTimes[runID]
			if stamp > 0 || (c.LastMessageTarget != nil && *c.LastMessageTarget == runID) || (c.TellTarget != nil && *c.TellTarget == runID) {
				conv.LastMessageTarget = &runID
			}
			byRun[runID] = &messaging.ConversationSource{
				Conversation:  conv,
				Authority:     messaging.HubRoute,
				LastMessageAt: stamp,
			}
		}
	}
	for _, record := range body.Sessions {
		var session struct {
			RunID string `json:"run_id"`
		}
		if err := json.Unmarshal(record, &session); err != nil {
			continue
		}
		peers = append(peers, messaging.Peer{RunID: session.RunID, Session: record, Source: byRun[session.RunID]})
	}
	result := messaging.PeersResult{Peers: peers, Generation: body.Generation, Conversations: body.Conversations, BranchGroups: body.BranchGroups}
	if body.PeersError != "" {
		return result, fmt.Errorf("%w: parent peer listing is incomplete: %s", messaging.ErrTargetUnavailable, body.PeersError)
	}
	return result, nil
}

// Last reads one run's recorded last turn from the parent broker. The route is
// side-effect free and universally visible there, so the branch authenticates
// with the credential it already holds for one of its own runs, as it does to
// list peers. A run the parent does not hold is ErrTargetUnavailable; a parent
// that could not answer is messaging.ErrRemoteReadFailed.
func (l *Link) Last(ctx context.Context, runID string) (messaging.PeerLast, error) {
	status, raw, err := l.read(ctx, pathLast+"?"+url.Values{"target": {runID}}.Encode())
	if err != nil {
		return messaging.PeerLast{}, remoteReadFailure(err)
	}
	last, err := decodePeerLast(status, raw)
	if err != nil {
		return messaging.PeerLast{}, remoteReadFailure(err)
	}
	return last, nil
}

// read performs one authenticated GET on the parent broker with the credential
// of the caller's own run when the parent knows it, else the first run in a
// stable order. Before the first successful registration it syncs once, so a
// read is never answered as though the parent knew nothing just because no claim
// was published yet.
func (l *Link) read(ctx context.Context, pathAndQuery string) (int, []byte, error) {
	caller, _ := messaging.CallerRun(ctx)
	runID, token, ok := l.listingCredentials(caller)
	if !ok {
		// The parent has not accepted this branch's claim yet, so it knows no run
		// of this branch to authenticate with. Sync once and re-pick before giving
		// up.
		if err := l.Sync(ctx); err != nil {
			return 0, nil, err
		}
		runID, token, ok = l.listingCredentials(caller)
		if !ok {
			return 0, nil, fmt.Errorf("%w: this branch has no run registered at the parent broker to read with", messaging.ErrTargetUnavailable)
		}
	}
	req, err := http.NewRequest(http.MethodGet, l.opts.ParentURL+pathAndQuery, nil)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/json")
	if pathAndQuery == pathSessions {
		req.Header.Set(messaging.HeaderBranchListing, "1")
	}
	req.Header.Set(messaging.HeaderRunID, runID)
	req.Header.Set(messaging.HeaderRunToken, token)
	if l.opts.Token != "" {
		req.Header.Set("Authorization", "Bearer "+l.opts.Token)
	}
	status, raw, err := l.client.Do(ctx, req, 0)
	if err != nil {
		return 0, nil, fmt.Errorf("%w: %v", ErrParentUnavailable, err)
	}
	return status, raw, nil
}

// RecordRelay binds the reply route of a relayed ask. The broker records it
// before it exposes the ask to the run that owns it, so the reply can never
// outrun its route.
func (l *Link) RecordRelay(route messaging.RelayRoute) error {
	if route.MessageID == "" || route.AskerRunID == "" {
		return fmt.Errorf("%w: a relayed ask needs a message id and its asker", messaging.ErrInvalidRequest)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return messaging.ErrTransportClosed
	}
	now := time.Now()
	l.pruneLocked(now)
	l.relays[route.MessageID] = relayRoute{
		askerRunID:     route.AskerRunID,
		edgeGeneration: route.EdgeGeneration,
		recordedAt:     now,
	}
	return nil
}

// hopOf reports the hop an ask this branch forwarded was admitted on.
func (l *Link) hopOf(senderRunID, messageID string) (askHop, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	route, ok := l.asks[askKey{Sender: senderRunID, MessageID: messageID}]
	return route, ok
}

// relayRoute reports the reply route recorded for a relayed ask.
func (l *Link) relayRoute(messageID string) (relayRoute, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	route, ok := l.relays[messageID]
	return route, ok
}

func (l *Link) recordAsk(senderRunID, messageID string, route askHop) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	l.pruneLocked(now)
	route.recordedAt = now
	l.asks[askKey{Sender: senderRunID, MessageID: messageID}] = route
}

func (l *Link) dropAsk(key askKey) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.asks, key)
}

func (l *Link) dropRelay(messageID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.relays, messageID)
}

// pruneLocked drops route records older than MaxAcceptanceHorizon plus
// ClockSkewAllowance. Past that window, no edge or fence remains live.
func (l *Link) pruneLocked(now time.Time) {
	horizon := now.Add(-(messaging.MaxAcceptanceHorizon + messaging.ClockSkewAllowance))
	for key, route := range l.asks {
		if route.recordedAt.Before(horizon) {
			delete(l.asks, key)
		}
	}
	for messageID, route := range l.relays {
		if route.recordedAt.Before(horizon) {
			delete(l.relays, messageID)
		}
	}
}

// pinnedGeneration reports the generation the parent broker last answered with.
func (l *Link) pinnedGeneration() (string, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.generation, l.generation != ""
}

// acceptedKeys reports the parent generation the last registration was answered
// with and the namespaced key the parent accepted for each claimed run. A run
// the parent reported no key for is addressed by its own ID and is left out.
func (l *Link) acceptedKeys() (string, map[string]string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	keys := make(map[string]string, len(l.keys))
	for runID, key := range l.keys {
		if key != runID {
			keys[runID] = key
		}
	}
	return l.generation, keys
}

// replacementOutcome reports what a rejected generation proves: a parent whose
// generation changed is a replacement, so no edge from the pinned generation can
// exist and nothing is replayed. An unchanged generation leaves the ask
// uncertain.
func (l *Link) replacementOutcome(ctx context.Context, pinned string) messaging.Outcome {
	if pinned == "" {
		return messaging.OutcomePossiblyPending
	}
	if err := l.Sync(ctx); err != nil {
		return messaging.OutcomePossiblyPending
	}
	if current, _ := l.pinnedGeneration(); current != pinned {
		return messaging.OutcomeLost
	}
	return messaging.OutcomePossiblyPending
}

// credentials reports the run ID the parent addresses runID by, the credential
// the parent holds for it, and the generation the parent pinned, re-registering
// this branch once when the run is not known there yet.
func (l *Link) credentials(ctx context.Context, runID string) (string, string, string, error) {
	generation, key, token, ok := l.lookup(runID)
	if ok && generation != "" {
		return key, token, generation, nil
	}
	if err := l.Sync(ctx); err != nil {
		return "", "", "", err
	}
	generation, key, token, ok = l.lookup(runID)
	if !ok || generation == "" {
		return "", "", "", fmt.Errorf("%w: run %q is not registered at the parent broker", messaging.ErrTargetUnavailable, runID)
	}
	return key, token, generation, nil
}

func (l *Link) lookup(runID string) (string, string, string, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	token, ok := l.tokens[runID]
	if !ok {
		return "", "", "", false
	}
	key := l.keys[runID]
	if key == "" {
		key = runID
	}
	return l.generation, key, token, true
}

// listingCredentials picks the run whose credential lists peers: the caller when
// the parent knows it, else the first run in a stable order so two listings of
// the same branch read the same. The run is named by the run ID the parent
// addresses it by, which is what authenticates the listing there.
func (l *Link) listingCredentials(caller string) (string, string, bool) {
	l.mu.Lock()
	tokens := make(map[string]string, len(l.tokens))
	keys := make(map[string]string, len(l.tokens))
	for runID, token := range l.tokens {
		tokens[runID] = token
		keys[runID] = l.keys[runID]
	}
	l.mu.Unlock()
	listingRun := func(runID string) (string, string, bool) {
		key := keys[runID]
		if key == "" {
			key = runID
		}
		return key, tokens[runID], true
	}
	if _, ok := tokens[caller]; ok {
		return listingRun(caller)
	}
	runs := make([]string, 0, len(tokens))
	for runID := range tokens {
		runs = append(runs, runID)
	}
	if len(runs) == 0 {
		return "", "", false
	}
	sort.Strings(runs)
	return listingRun(runs[0])
}

// post sends one authenticated parent request. A run-scoped request carries the
// credential the parent issued for that run; a parent-link request carries the
// link's bearer token instead.
func (l *Link) post(ctx context.Context, path string, payload map[string]any, runID, token string, timeout time.Duration) (int, []byte, error) {
	request := make(map[string]any, len(payload)+2)
	for key, value := range payload {
		request[key] = value
	}
	if runID != "" {
		request["run_id"] = runID
		request["token"] = token
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return 0, nil, fmt.Errorf("%w: %v", messaging.ErrInvalidRequest, err)
	}
	req, err := http.NewRequest(http.MethodPost, l.opts.ParentURL+path, bytes.NewReader(raw))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if l.opts.Token != "" {
		req.Header.Set("Authorization", "Bearer "+l.opts.Token)
	}
	return l.client.Do(ctx, req, timeout)
}

// payloadFor renders a message body on the wire. An empty body is no payload
// at all, which keeps the stored payload valid JSON, and a body that is not
// one JSON value is refused here: the request would not render, and the fault
// belongs to the caller rather than to the parent's reachability.
func payloadFor(body string) (json.RawMessage, error) {
	payload := json.RawMessage(body)
	if len(bytes.TrimSpace(payload)) == 0 {
		return json.RawMessage("{}"), nil
	}
	if !json.Valid(payload) {
		return nil, fmt.Errorf("%w: the message body is not one JSON value", messaging.ErrInvalidRequest)
	}
	return payload, nil
}

// payloadForSender qualifies a local payload sender to match the authenticated
// envelope. Foreign sender claims stay unchanged so the parent rejects them.
func payloadForSender(body, runID, sender string) (json.RawMessage, error) {
	payload, err := payloadFor(body)
	if err != nil {
		return nil, err
	}
	if runID == "" || sender == "" || runID == sender {
		return payload, nil
	}
	fields := map[string]any{}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&fields); err != nil {
		// Not a JSON object, so there is no routing field to re-bind and the
		// parent classifies the body itself.
		return payload, nil
	}
	// A JSON null unmarshals into a nil map without error.
	if fields == nil {
		return payload, nil
	}
	if named, _ := fields["from_run_id"].(string); named != runID {
		return payload, nil
	}
	fields["from_run_id"] = sender
	rendered, err := json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", messaging.ErrInvalidRequest, err)
	}
	return rendered, nil
}

func (l *Link) Group(ctx context.Context, r messaging.GroupRequest) (messaging.GroupResponse, error) {
	caller, _ := messaging.CallerRun(ctx)
	var key, token string
	var err error
	// Like Peers, only authenticated branch observers read with listing
	// credentials. A named caller must route exactly, with no fallback.
	if caller == "" && r.IsRead() {
		var ok bool
		key, token, ok = l.listingCredentials("")
		if !ok {
			if err = l.Sync(ctx); err == nil {
				key, token, _ = l.listingCredentials("")
			}
		}
	} else if caller != "" {
		key, token, _, err = l.credentials(ctx, caller)
	}
	if err != nil && !errors.Is(err, messaging.ErrTargetUnavailable) {
		return messaging.GroupResponse{}, err
	}
	denied := messaging.GroupResponse{Status: 403, Body: json.RawMessage(`{"code":"unroutable-caller","error":"caller has no accepted parent credential"}`)}
	if key == "" || token == "" {
		return denied, nil
	}
	headers := http.Header{}
	if l.opts.Token != "" {
		headers.Set("Authorization", "Bearer "+l.opts.Token)
	}
	r.Scope = "hub"
	res, err := l.client.DoGroup(ctx, l.opts.ParentURL, r, key, token, headers)
	if res.Status == 401 || res.Status == 410 {
		return denied, nil
	}
	return res, err
}
