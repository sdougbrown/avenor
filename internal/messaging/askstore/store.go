// Package askstore owns the shared ask lifecycle: sender-scoped edges,
// waiters, terminal fences and bounded retention. It performs no HTTP and
// holds no execution state; queue publication is delegated to a Backend.
package askstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
)

const (
	// DefaultAskTimeout is the retention and wait bound for an unversioned ask.
	DefaultAskTimeout = 10 * time.Minute

	// DefaultPruneInterval is how often the prune loop reclaims expired state.
	DefaultPruneInterval = 30 * time.Second

	// DefaultFenceCapacity bounds the number of edge and fence records the
	// store will hold before refusing new work.
	DefaultFenceCapacity = 1024

	// absentFenceQuota bounds the edge-absent withdrawal fences one sender may
	// hold, so unknown message IDs cannot consume the shared capacity.
	absentFenceQuota = 64

	// absentFenceCapacity is the ceiling on edge-absent withdrawal fences across
	// all senders: 64 senders' worth of the per-sender quota.
	absentFenceCapacity = 64 * absentFenceQuota
)

// Options configures a Store. Every field has a usable default.
type Options struct {
	Clock         func() time.Time
	PruneInterval time.Duration
	FenceCapacity int
}

// RecipientBinder is optionally implemented by a Backend that can name the
// recipient run record at admission. The handle is opaque and comparable with
// ==; a late delivery carries it back, and the backend refuses a target whose
// current record is a different handle, so a reused run ID cannot receive it.
type RecipientBinder interface {
	RecipientHandle(target string) any
}

// Backend supplies the queue and peer state the store does not own. The broker
// implements it; a test backend can record deliveries instead.
type Backend interface {
	// Publish enqueues an admitted ask for its target. The returned function
	// removes the entry if it has not been observed yet; it is safe to call
	// more than once.
	Publish(target string, msg messaging.InboundMessage) (remove func(), err error)
	// Receive drains inbound messages queued for sender.
	Receive(sender string, limit int) ([]messaging.InboundMessage, error)
	// Peers lists the peers visible to this store.
	Peers() ([]messaging.Peer, error)
}

// Store owns the ask lifecycle for one generation.
type Store struct {
	mu            sync.Mutex
	now           func() time.Time
	pruneInterval time.Duration
	fenceCapacity int
	generation    string
	backend       Backend
	remoteDeliver func(ctx context.Context, target string, msg messaging.InboundMessage) (neverQueued bool, err error)

	active   map[messaging.FenceKey]*edge
	terminal map[messaging.FenceKey]*fence
	paused   map[messaging.FenceKey]*gate
	reached  map[messaging.FenceKey]bool

	// tellRoutes records who sent each no-reply message, keyed by message id
	// because a replier knows only the id it received. A reply to a tell is
	// routed back to the sender instead of reporting edge-absent.
	tellRoutes map[string]*tellRoute

	// absentBySender counts each sender's edge-absent withdrawal fences and
	// absentFences their total, so neither check scans s.terminal.
	absentBySender map[string]int
	absentFences   int
}

// edge is the store's own ask record. It is deliberately not a copy of the
// broker's wire DTO: it carries the wait state and the fence deadline.
type edge struct {
	pickedUp  *atomic.Bool
	key       messaging.FenceKey
	target    string
	deadline  time.Time
	done      chan struct{}
	completed bool
	outcome   messaging.Outcome
	reply     *messaging.InboundMessage
	remove    func()
	// abandoned records that the asker stopped waiting. The edge stays live so
	// a reply that arrives later still reaches the asker, and abandonedOutcome
	// is what a later wait on the same id reports.
	abandoned        bool
	abandonedOutcome messaging.Outcome
	// A parked waiter has first claim on a reply, even after another
	// waiter abandoned the ask.
	waiters int
	// A refused inbox delivery can only be recovered by a live reader.
	inboxRefused bool
	// The asker's run has been removed, so nothing may be delivered to it.
	askerGone bool
	// The asker's run identity when the ask was admitted, so an answer cannot
	// reach another run that later reused the ID.
	recipient any
}

// fence is a terminal record retained until its deadline.
type fence struct {
	deadline time.Time
	outcome  messaging.Outcome
	// absent marks a fence installed by a withdrawal that found no edge. These
	// are bounded per sender instead of against the shared capacity.
	absent bool
	// delivered marks the dedup record for a delivered no-reply message: the ID
	// is spent, but there is no ask edge and no terminal ask state.
	delivered bool
	// remove retracts a queued delivery whose edge expired unanswered. It is set
	// when an edge is pruned, so a later withdrawal can still unqueue it.
	remove func()
}

// tellRoute records a no-reply message's sender and target so a reply to it
// can be routed back. It is keyed by message id because the replier knows only
// the id it received.
type tellRoute struct {
	sender   string
	target   string
	deadline time.Time
}

// gate pauses admission for one key until it is resumed.
type gate struct {
	reached chan struct{}
	resume  chan struct{}
	once    sync.Once
}

// AdmitRequest describes one ask admission attempt.
type AdmitRequest struct {
	Sender     messaging.Identity
	Target     string
	MessageID  string
	Generation string
	Body       string
	// Legacy admits IDs without an encoded deadline, which is the local HTTP
	// router's compatibility path. The shared client always leaves it false.
	Legacy bool
	// NoReply publishes the message without allocating a reply edge, so no wait
	// can observe it. A delivered versioned ID is still fenced, so resending it
	// cannot deliver the same message twice. The zero value admits an ask.
	NoReply bool
}

// AdmitResult reports the admission verdict and the acceptance deadline.
type AdmitResult struct {
	Outcome    messaging.Outcome
	MessageID  string
	Generation string
	Deadline   time.Time
	Fence      *messaging.FenceAck
}

// New builds a Store with its first generation.
func New(opts Options) *Store {
	s := &Store{
		now:           opts.Clock,
		pruneInterval: opts.PruneInterval,
		fenceCapacity: opts.FenceCapacity,
		generation:    messaging.NewGeneration(),
		active:        make(map[messaging.FenceKey]*edge),
		terminal:      make(map[messaging.FenceKey]*fence),
		paused:        make(map[messaging.FenceKey]*gate),
		reached:       make(map[messaging.FenceKey]bool),
		tellRoutes:    make(map[string]*tellRoute),

		absentBySender: make(map[string]int),
	}
	if s.now == nil {
		s.now = time.Now
	}
	if s.pruneInterval <= 0 {
		s.pruneInterval = DefaultPruneInterval
	}
	if s.fenceCapacity <= 0 {
		s.fenceCapacity = DefaultFenceCapacity
	}
	return s
}

// SetBackend installs the queue and peer source used by Send, Receive and
// Peers.
func (s *Store) SetBackend(b Backend) {
	s.mu.Lock()
	s.backend = b
	s.mu.Unlock()
}

// Backend returns the installed queue and peer source.
func (s *Store) Backend() Backend {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.backend
}

// SetRemoteDeliver installs the late-answer delivery used after the store's
// lock is released. The broker wires it to a cross-branch-capable seam; a
// store without one falls back to the backend's Publish. Only an explicit
// neverQueued verdict allows recovery after a delivery error.
func (s *Store) SetRemoteDeliver(fn func(ctx context.Context, target string, msg messaging.InboundMessage) (neverQueued bool, err error)) {
	s.mu.Lock()
	s.remoteDeliver = fn
	s.mu.Unlock()
}

// Generation returns the store's current generation.
func (s *Store) Generation() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.generation
}

// Admit registers an ask and publishes it while holding the admission
// boundary, so a withdrawal either fences before the edge exists or observes
// and removes the queued delivery.
func (s *Store) Admit(ctx context.Context, req AdmitRequest) (AdmitResult, error) {
	result := AdmitResult{MessageID: req.MessageID, Generation: req.Generation}
	if req.Sender.RunID == "" || req.Target == "" || req.MessageID == "" {
		result.Outcome = messaging.OutcomeNotSent
		return result, fmt.Errorf("%w: sender, target and message id are required", messaging.ErrInvalidRequest)
	}
	key := messaging.FenceKey{Sender: req.Sender.RunID, MessageID: req.MessageID, Generation: req.Generation}

	if err := s.waitAdmissionGate(ctx, key); err != nil {
		result.Outcome = messaging.OutcomeNotSent
		return result, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	if err := s.generationErrorLocked(req.Generation, req.MessageID, now, req.Legacy); err != nil {
		result.Outcome = messaging.OutcomeNotSent
		return result, err
	}

	deadline, err := s.deadlineLocked(now, req)
	if err != nil {
		result.Outcome = messaging.OutcomeNotSent
		return result, err
	}
	result.Deadline = deadline

	s.reclaimLocked(now)

	msg := messaging.InboundMessage{
		MessageID: req.MessageID,
		FromRunID: req.Sender.RunID,
		Sender:    req.Sender.Sender,
		Kind:      "agent_message",
		Payload:   json.RawMessage(req.Body),
	}
	if f, ok := s.terminal[key]; ok {
		ack := messaging.FenceAck{
			Sender: key.Sender, MessageID: key.MessageID, Generation: key.Generation,
			Deadline: f.deadline, Terminal: true,
		}
		result.Fence = &ack
		if f.delivered {
			// The ID already carried a delivered no-reply message, so this send
			// is a duplicate rather than a fresh delivery.
			result.Outcome = messaging.OutcomeNotSent
			return result, messaging.ErrDuplicateMessageID
		}
		if f.outcome == messaging.OutcomeWithdrawn {
			result.Outcome = messaging.OutcomeWithdrawn
			return result, nil
		}
		result.Outcome = f.outcome
		return result, messaging.ErrDuplicateMessageID
	}
	if _, ok := s.active[key]; ok {
		result.Outcome = messaging.OutcomeNotSent
		return result, messaging.ErrDuplicateMessageID
	}
	// Tell and ask share one message-id namespace: a reply to an id must
	// resolve to one record, so an ask whose id carries a tell route is a
	// duplicate whatever the sender is.
	if err := s.checkTellRouteLocked(req.MessageID); err != nil {
		result.Outcome = messaging.OutcomeNotSent
		return result, err
	}
	if !req.NoReply {
		for _, e := range s.active {
			if e.key.Sender == req.Target && e.target == req.Sender.RunID {
				result.Outcome = messaging.OutcomeNotSent
				return result, messaging.ErrMutualAsk
			}
		}
	}
	if s.fenceCountLocked() >= s.fenceCapacity {
		result.Outcome = messaging.OutcomeNotSent
		return result, messaging.ErrFenceCapacity
	}

	if req.NoReply {
		if s.backend != nil {
			if _, err := s.backend.Publish(req.Target, msg); err != nil {
				result.Outcome = messaging.OutcomeNotSent
				return result, err
			}
		}
		s.recordTellRouteLocked(key, req.MessageID, req.Sender.RunID, req.Target, deadline, now)
		result.Outcome = messaging.OutcomeSent
		return result, nil
	}

	e := &edge{
		key:      key,
		target:   req.Target,
		deadline: deadline,
		done:     make(chan struct{}),
	}
	if s.backend != nil {
		e.pickedUp = new(atomic.Bool)
		msg.PickedUp = e.pickedUp
		if h, ok := s.backend.(RecipientBinder); ok {
			// Answers go to the asker, so its run identity is the one bound.
			e.recipient = h.RecipientHandle(req.Sender.RunID)
		}
		remove, err := s.backend.Publish(req.Target, msg)
		if err != nil {
			result.Outcome = messaging.OutcomeNotSent
			return result, err
		}
		e.remove = remove
	}
	s.active[key] = e
	result.Outcome = messaging.OutcomeSent
	return result, nil
}

// Wait blocks until the ask reaches a terminal state or timeout expires.
func (s *Store) Wait(ctx context.Context, key messaging.FenceKey, timeout time.Duration) (messaging.WaitResult, error) {
	return s.WaitIfBusy(ctx, key, timeout, nil)
}

const busyWait = time.Second

// WaitIfBusy keeps the edge parked through a one-second checkpoint. The
// broker checks the inbox and target without holding the store lock.
func (s *Store) WaitIfBusy(ctx context.Context, key messaging.FenceKey, timeout time.Duration, busy func() bool) (messaging.WaitResult, error) {
	if timeout <= 0 || timeout > messaging.MaxWait {
		timeout = messaging.MaxWait
	}
	s.mu.Lock()
	if err := s.generationErrorLocked(key.Generation, key.MessageID, s.now(), true); err != nil {
		s.mu.Unlock()
		return messaging.WaitResult{Outcome: messaging.OutcomeNotSent}, err
	}
	if e := s.active[key]; e != nil {
		if e.completed {
			if e.waiters > 0 || e.reply == nil {
				s.mu.Unlock()
				return messaging.WaitResult{Outcome: messaging.OutcomeEdgeAbsent}, nil
			}
			// A reply already terminal on entry survives transport close.
			defer s.mu.Unlock()
			return s.takeReplyLocked(e), nil
		}
		if e.abandoned {
			// A wait that already ended leaves the edge open for a late reply;
			// a second wait reads that outcome instead of blocking on it.
			outcome := e.abandonedOutcome
			s.mu.Unlock()
			return messaging.WaitResult{Outcome: outcome}, nil
		}
		e.waiters++
		s.mu.Unlock()
		return s.waitOnEdge(ctx, e, timeout, busy)
	}
	if f, ok := s.terminal[key]; ok {
		outcome, delivered := f.outcome, f.delivered
		s.mu.Unlock()
		if outcome == messaging.OutcomeReplied || delivered {
			// The reply was already consumed, and a delivered no-reply message
			// never had an ask edge to wait on; neither payload is retained.
			return messaging.WaitResult{Outcome: messaging.OutcomeEdgeAbsent}, nil
		}
		return messaging.WaitResult{Outcome: outcome}, nil
	}
	s.mu.Unlock()
	return messaging.WaitResult{Outcome: messaging.OutcomeEdgeAbsent}, nil
}

func (s *Store) waitOnEdge(ctx context.Context, e *edge, timeout time.Duration, busy func() bool) (messaging.WaitResult, error) {
	waitDeadline := time.Now().Add(timeout)
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	var checkpoint <-chan time.Time
	if busy != nil && timeout > busyWait {
		checkpoint = time.After(busyWait)
	}
	outcome := messaging.OutcomeTimedOut
	for {
		select {
		case <-e.done:
		case <-timer.C:
		case <-checkpoint:
			checkpoint = nil
			if !busy() {
				continue
			}
			outcome = messaging.OutcomeSent
		case <-ctx.Done():
		}
		break
	}
	s.mu.Lock()
	e.waiters--
	if e.completed && e.outcome != messaging.OutcomeReplied {
		s.mu.Unlock()
		return messaging.WaitResult{Outcome: e.outcome}, nil
	}
	if outcome == messaging.OutcomeSent && !time.Now().Before(waitDeadline) {
		outcome = messaging.OutcomeTimedOut
	}
	// Check cancellation even when done won the select: a disconnected
	// waiter cannot take the reply.
	if err := ctx.Err(); err != nil {
		s.abandonLocked(e, messaging.OutcomePossiblyPending)
		late := s.inboxLocked(e)
		s.mu.Unlock()
		s.deliverAfterWait(ctx, late)
		return messaging.WaitResult{Outcome: messaging.OutcomePossiblyPending}, err
	}
	defer s.mu.Unlock()
	if !e.completed {
		if !s.now().Before(e.deadline) {
			s.completeLocked(e, messaging.OutcomeTimedOut)
			return messaging.WaitResult{Outcome: e.outcome}, nil
		}
		if e.abandoned {
			return messaging.WaitResult{Outcome: e.abandonedOutcome}, nil
		}
		s.abandonLocked(e, outcome)
		return messaging.WaitResult{Outcome: outcome}, nil
	}
	return s.takeReplyLocked(e), nil
}

func (s *Store) takeReplyLocked(e *edge) messaging.WaitResult {
	reply := e.claimReply()
	if reply == nil {
		return messaging.WaitResult{Outcome: messaging.OutcomeEdgeAbsent}
	}
	s.consumeLocked(e)
	return messaging.WaitResult{Outcome: e.outcome, Reply: reply}
}

// abandonLocked records that the asker stopped waiting. The ask keeps its edge
// and its queued delivery until it is answered, withdrawn, or expires, so a
// reply that arrives after the wait ended is delivered to the asker instead of
// being refused.
func (s *Store) abandonLocked(e *edge, outcome messaging.Outcome) {
	if e.completed || e.abandoned {
		return
	}
	e.abandoned = true
	e.abandonedOutcome = outcome
}

// Reply routes a reply to the waiting sender and reports whether a live edge
// accepted it. The key names the generation a versioned ask was admitted
// under; an unversioned ask is admitted without a generation, so a miss falls
// back to the generation-less key before the edge is reported absent.
func (s *Store) Reply(ctx context.Context, key messaging.FenceKey, fromRunID string, payload json.RawMessage) (messaging.Outcome, error) {
	s.mu.Lock()
	outcome, err, late := s.replyLocked(key, fromRunID, payload)
	s.mu.Unlock()
	if late != nil {
		err = s.deliver(ctx, late)
	}
	return outcome, err
}

// replyLocked resolves one reply under the store's lock. A non-nil late
// delivery is handed back for the caller to deliver after the lock is
// released: the answer reached an abandoned edge, so its asker may be a run
// this store does not queue for.
func (s *Store) replyLocked(key messaging.FenceKey, fromRunID string, payload json.RawMessage) (messaging.Outcome, error, *pendingDelivery) {
	e := s.findActiveLocked(key)
	if e == nil && key.Generation != "" {
		key.Generation = ""
		e = s.findActiveLocked(key)
	}
	if e == nil {
		// No ask edge. A reply to a tell is routed by the caller, which asks for
		// the route and delivers through its own seam; the delivery may cross a
		// branch boundary, which the store performs no network I/O to do.
		return messaging.OutcomeEdgeAbsent, nil, nil
	}
	if e.target != fromRunID {
		return messaging.OutcomeEdgeAbsent, messaging.ErrNotAskTarget, nil
	}
	if e.completed {
		return e.outcome, nil, nil
	}
	// A reply body that is not JSON never reaches the edge: the edge would
	// complete on a payload the sender's surface could not have delivered, so
	// the reply is refused not-sent and the edge stays live. An empty or
	// whitespace-only body is no payload at all, which keeps the reply's
	// stored payload valid JSON on the wire.
	if trimmed := bytes.TrimSpace(payload); len(trimmed) == 0 {
		payload = nil
	} else if !json.Valid(payload) {
		return messaging.OutcomeNotSent, fmt.Errorf("%w: reply body is not JSON", messaging.ErrInvalidRequest), nil
	}
	now := s.now()
	e.reply = &messaging.InboundMessage{
		MessageID: e.key.MessageID,
		FromRunID: fromRunID,
		Sender:    fromRunID,
		Kind:      "agent_message",
		Payload:   payload,
	}
	s.recordReplyRouteLocked(e, fromRunID, now)
	s.completeLocked(e, messaging.OutcomeReplied)
	// A fast reply waits for the first Wait, even if it hasn't started yet.
	if e.abandoned {
		return messaging.OutcomeReplied, nil, s.inboxLocked(e)
	}
	return messaging.OutcomeReplied, nil, nil
}

// claimReply transfers the only copy under s.mu. A waiter can claim it
// even if Reset has detached the edge from the store.
func (e *edge) claimReply() *messaging.InboundMessage {
	reply := e.reply
	e.reply = nil
	return reply
}

type pendingDelivery struct {
	edge *edge
	msg  *messaging.InboundMessage
}

// inboxLocked reserves a reply for delivery only when no parked reader
// can take it. The route always names the answer, not the original ask.
func (s *Store) inboxLocked(e *edge) *pendingDelivery {
	if e.waiters != 0 || e.reply == nil || e.inboxRefused || e.askerGone {
		return nil
	}
	msg := e.claimReply()
	return &pendingDelivery{edge: e, msg: msg}
}

func (s *Store) deliverAfterWait(ctx context.Context, late *pendingDelivery) error {
	if late == nil {
		return nil
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), messaging.CleanupDeadline)
	defer cancel()
	return s.deliver(cleanup, late)
}

func (s *Store) deliver(ctx context.Context, late *pendingDelivery) error {
	s.mu.Lock()
	remote, backend := s.remoteDeliver, s.backend
	s.mu.Unlock()
	e := late.edge
	msg := *late.msg
	msg.MessageID = messaging.ReplyID(e.key.MessageID)
	msg.Recipient = e.recipient
	var err error
	neverQueued := true
	switch {
	case remote != nil:
		neverQueued, err = remote(ctx, e.key.Sender, msg)
	case backend != nil:
		_, err = backend.Publish(e.key.Sender, msg)
	default:
		err = messaging.ErrTargetUnavailable
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Only a definite refusal leaves a reply for a subsequent Wait. A
	// relay that failed after sending may already have delivered it.
	if err != nil && neverQueued && s.active[e.key] == e {
		e.inboxRefused = true
		e.reply = late.msg
	} else {
		s.consumeLocked(e)
	}
	return err
}

// recordReplyRouteLocked gives the answer its own route, so the asker can
// answer the answer. The route is keyed by the reply id and retained for the
// ask window from the reply, matching a tell's route. The edge paid for its
// slot already, so a route that cannot be charged costs only the chain and
// never the delivery.
func (s *Store) recordReplyRouteLocked(e *edge, fromRunID string, now time.Time) {
	replyID := messaging.ReplyID(e.key.MessageID)
	if _, ok := s.tellRoutes[replyID]; ok {
		return
	}
	// A live edge holding the reply id owns it: a legacy unversioned tell
	// admitted with that id shares the namespace, and duplicate refusal and
	// TellRoute routing must agree about who owns it.
	for key := range s.active {
		if key.MessageID == replyID {
			return
		}
	}
	if s.fenceCountLocked() >= s.fenceCapacity {
		return
	}
	s.recordTellRouteLocked(
		messaging.FenceKey{Sender: fromRunID, MessageID: replyID, Generation: s.generation},
		replyID, fromRunID, e.key.Sender, now.Add(DefaultAskTimeout), now,
	)
}

// TellRoute reports the recorded route for a no-reply message: the sender the
// reply must reach, and the target the replier must be. It is the one lookup
// a caller needs to deliver a reply to a tell, including across a branch
// boundary through its own transport.
func (s *Store) TellRoute(messageID string) (sender, target string, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	route, ok := s.tellRoutes[messageID]
	if !ok || !s.now().Before(route.deadline) {
		return "", "", false
	}
	return route.sender, route.target, true
}

// checkTellRouteLocked refuses a message id another tell route or ask edge
// holds. Both tell admissions — a local NoReply admit and a relayed tell's
// route record — call it, so the namespace rules live in one place. The ask
// path's own terminal-fence handling (a withdrawn ask reports withdrawn to
// its caller) runs before it; a relayed tell refuses instead, because a
// withdrawn id must never be delivered over and the relay caller classifies
// only through the wire table.
func (s *Store) checkTellRouteLocked(messageID string) error {
	if _, ok := s.tellRoutes[messageID]; ok {
		return messaging.ErrDuplicateMessageID
	}
	for _, e := range s.active {
		if e.key.MessageID == messageID {
			return messaging.ErrDuplicateMessageID
		}
	}
	return nil
}

// RecordTellRoute records the reply route for a no-reply message this store's
// queues hold without an admission of its own — a tell an ancestor broker
// relayed in. The sender and target are the ids this broker addresses them by.
// The same uniqueness rules as a NoReply admission apply, through
// checkTellRouteLocked: the message id is shared with asks, so an id an ask
// edge or another route holds is refused. A versioned id also records the
// delivered dedup fence a local admission would have set, so a retried relay
// is refused instead of queueing the tell twice.
func (s *Store) RecordTellRoute(messageID, sender, target string, legacy bool) error {
	if messageID == "" || sender == "" || target == "" {
		return fmt.Errorf("%w: message id, sender and target are required", messaging.ErrInvalidRequest)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	key := messaging.FenceKey{Sender: sender, MessageID: messageID, Generation: s.generation}
	if err := s.generationErrorLocked(s.generation, messageID, now, legacy); err != nil {
		return err
	}
	deadline, err := s.deadlineLocked(now, AdmitRequest{MessageID: messageID, Legacy: legacy})
	if err != nil {
		return err
	}
	s.reclaimLocked(now)
	if _, ok := s.terminal[key]; ok {
		// A versioned id's delivered fence is spent, and a withdrawn ask's fence
		// must never be delivered over: either way the id is not free.
		return messaging.ErrDuplicateMessageID
	}
	if err := s.checkTellRouteLocked(messageID); err != nil {
		return err
	}
	if s.fenceCountLocked() >= s.fenceCapacity {
		return messaging.ErrFenceCapacity
	}
	s.recordTellRouteLocked(key, messageID, sender, target, deadline, now)
	return nil
}

// recordTellRouteLocked records a no-reply message's reply route and, for a
// versioned id, the delivered dedup fence a local admission sets. Callers hold
// s.mu and have already checked uniqueness and capacity.
func (s *Store) recordTellRouteLocked(key messaging.FenceKey, messageID, sender, target string, deadline, now time.Time) {
	if versionedID(messageID, now) {
		s.setFenceLocked(key, &fence{deadline: deadline, outcome: messaging.OutcomeSent, delivered: true})
	}
	s.tellRoutes[messageID] = &tellRoute{sender: sender, target: target, deadline: deadline}
}

// DeleteTellRoute retracts the route a failed delivery left behind, with the
// delivered fence a versioned record set, so a retried relay can be admitted.
// The route must have been recorded for this generation; a route the store no
// longer holds is a no-op.
func (s *Store) DeleteTellRoute(messageID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	route, ok := s.tellRoutes[messageID]
	if !ok {
		return
	}
	delete(s.tellRoutes, messageID)
	key := messaging.FenceKey{Sender: route.sender, MessageID: messageID, Generation: s.generation}
	if f, ok := s.terminal[key]; ok && f.delivered {
		s.dropFenceLocked(key)
	}
}

// Withdraw installs a terminal fence for the key. A withdrawal with no live
// edge still fences a versioned ID; it reports edge-absent because nothing was
// pending.
func (s *Store) Withdraw(key messaging.FenceKey) (res messaging.WithdrawResult, err error) {
	var late *pendingDelivery
	s.mu.Lock()
	defer func() {
		s.mu.Unlock()
		if late != nil {
			err = s.deliverAfterWait(context.Background(), late)
		}
	}()
	now := s.now()
	if err := s.generationErrorLocked(key.Generation, key.MessageID, now, true); err != nil {
		return messaging.WithdrawResult{Outcome: messaging.OutcomeNotSent}, err
	}
	s.reclaimLocked(now)
	if e := s.active[key]; e != nil {
		if e.completed {
			late = s.inboxLocked(e)
			return messaging.WithdrawResult{Outcome: e.outcome, Fence: s.ackLocked(key, e.deadline)}, nil
		}
		s.completeLocked(e, messaging.OutcomeWithdrawn)
		return messaging.WithdrawResult{Outcome: messaging.OutcomeWithdrawn, Fence: s.ackLocked(key, e.deadline)}, nil
	}
	if f, ok := s.terminal[key]; ok {
		if f.delivered {
			return messaging.WithdrawResult{Outcome: messaging.OutcomeEdgeAbsent, Fence: s.ackLocked(key, f.deadline)}, nil
		}
		if f.remove != nil {
			// The ask expired unanswered and its delivery may still be queued;
			// retracting it now is what keeps the withdrawal from leaving a stale
			// ask in the target's queue. An abandoned ask becomes withdrawn; a
			// timed-out one keeps its terminal outcome.
			f.remove()
			f.remove = nil
			if f.outcome == messaging.OutcomePossiblyPending {
				f.outcome = messaging.OutcomeWithdrawn
			}
		}
		return messaging.WithdrawResult{Outcome: f.outcome, Fence: s.ackLocked(key, f.deadline)}, nil
	}
	return s.fenceAbsentLocked(key, now)
}

// fenceAbsentLocked fences a withdrawal that found no edge. Only a versioned ID
// still inside its acceptance deadline is fenced, and only for a key that names
// its sender, so a delayed send cannot arrive after the withdrawal reports
// absence. Unversioned IDs and expired deadlines keep the legacy no-fence
// behaviour, and the fence is charged to the sender's quota rather than the
// shared capacity.
func (s *Store) fenceAbsentLocked(key messaging.FenceKey, now time.Time) (messaging.WithdrawResult, error) {
	deadline, err := messaging.ParseMsgID(key.MessageID, now)
	if err != nil || key.Sender == "" {
		return messaging.WithdrawResult{Outcome: messaging.OutcomeEdgeAbsent}, nil
	}
	if s.absentBySender[key.Sender] >= absentFenceQuota || s.absentFences >= absentFenceCapacity {
		return messaging.WithdrawResult{Outcome: messaging.OutcomeEdgeAbsent}, messaging.ErrFenceCapacity
	}
	s.setFenceLocked(key, &fence{deadline: deadline, outcome: messaging.OutcomeWithdrawn, absent: true})
	return messaging.WithdrawResult{Outcome: messaging.OutcomeEdgeAbsent, Fence: s.ackLocked(key, deadline)}, nil
}

// RemoveRun terminates every edge the run owns or targets. A waiter sees
// OutcomeLost because no delivery can reach it afterwards.
func (s *Store) RemoveRun(runID string) { s.removeRun(runID, nil) }

// RemoveRunOf is RemoveRun for the one run identity being removed: an edge
// (completed or pending) accepted by a replacement that reused runID is left
// untouched.
func (s *Store) RemoveRunOf(runID string, identity any) { s.removeRun(runID, identity) }

func (s *Store) removeRun(runID string, identity any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.active {
		if e.key.Sender == runID && e.completed {
			if identity != nil && e.recipient != identity {
				continue
			}
			e.askerGone = true
			e.reply = nil
			s.consumeLocked(e)
		} else if e.key.Sender == runID || e.target == runID {
			if e.key.Sender == runID {
				if identity != nil && e.recipient != identity {
					continue
				}
				e.askerGone = true
			}
			s.completeLocked(e, messaging.OutcomeLost)
		}
	}
	for id, route := range s.tellRoutes {
		if route.sender == runID || route.target == runID {
			delete(s.tellRoutes, id)
		}
	}
}

// Reset terminates all waits, clears ask state and rotates the generation.
func (s *Store) Reset() {
	s.mu.Lock()
	var late []*pendingDelivery
	for _, e := range s.active {
		if e.completed && e.outcome == messaging.OutcomeReplied && e.reply != nil && e.waiters == 0 {
			// With no parked waiter, an accepted reply goes to the asker's inbox
			// once before the edge detaches, so Reset cannot drop it.
			late = append(late, &pendingDelivery{edge: e, msg: e.claimReply()})
		}
		s.completeLocked(e, messaging.OutcomeLost)
	}
	s.active = make(map[messaging.FenceKey]*edge)
	s.terminal = make(map[messaging.FenceKey]*fence)
	s.paused = make(map[messaging.FenceKey]*gate)
	s.reached = make(map[messaging.FenceKey]bool)
	s.tellRoutes = make(map[string]*tellRoute)
	s.absentBySender = make(map[string]int)
	s.absentFences = 0
	s.generation = messaging.NewGeneration()
	s.mu.Unlock()
	for _, p := range late {
		_ = s.deliverAfterWait(context.Background(), p)
	}
}

// Receive drains inbound messages for sender through the installed backend.
func (s *Store) Receive(sender string, limit int) ([]messaging.InboundMessage, error) {
	s.mu.Lock()
	backend := s.backend
	s.mu.Unlock()
	if backend == nil {
		return nil, nil
	}
	return backend.Receive(sender, limit)
}

// Peers lists visible peers through the installed backend.
func (s *Store) Peers() ([]messaging.Peer, error) {
	s.mu.Lock()
	backend := s.backend
	s.mu.Unlock()
	if backend == nil {
		return nil, nil
	}
	return backend.Peers()
}

// Delivery identifies the recipient and exact queue entry of an open ask.
func (s *Store) Delivery(key messaging.FenceKey) (string, *atomic.Bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.active[key]; e != nil && !e.completed {
		return e.target, e.pickedUp
	}
	return "", nil
}

// Pending reports whether a live edge exists for the sender and message ID in
// any generation.
func (s *Store) Pending(sender, messageID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.findSenderEdgeLocked(sender, messageID) != nil
}

// Abandoned reports whether the asker stopped waiting on an edge that is still
// open for a late reply. It is the shared test seam for the disconnect
// regressions, the way PauseAdmission is the seam for the send-fence ones.
func (s *Store) Abandoned(sender, messageID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.findSenderEdgeLocked(sender, messageID)
	return e != nil && e.abandoned
}

// Waiting reports whether a waiter is parked on the edge for sender's
// messageID, and whether that edge exists at all. It is the test seam for
// ordering an action after a wait has registered.
func (s *Store) Waiting(sender, messageID string) (waiting, edge bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.findSenderEdgeLocked(sender, messageID)
	return e != nil && e.waiters > 0, e != nil
}

// findSenderEdgeLocked returns the live edge a sender holds for one message
// ID, in any generation. The one scan both accessors share, so a change to how
// live edges are looked up or keyed lands here alone.
func (s *Store) findSenderEdgeLocked(sender, messageID string) *edge {
	for key, e := range s.active {
		if key.Sender == sender && key.MessageID == messageID {
			return e
		}
	}
	return nil
}

// PendingCount reports the number of live edges owned by sender.
func (s *Store) PendingCount(sender string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, e := range s.active {
		if e.key.Sender == sender {
			n++
		}
	}
	return n
}

// ActiveCount reports the number of live edges across all senders.
func (s *Store) ActiveCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.active)
}

// Fence returns the recorded terminal fence for a key, if any.
func (s *Store) Fence(key messaging.FenceKey) (messaging.FenceAck, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, ok := s.terminal[key]
	if !ok {
		return messaging.FenceAck{}, false
	}
	return s.ackLocked(key, f.deadline), true
}

// PauseAdmission blocks the next admission for key until ResumeAdmission is
// called. It is the shared test seam used by the paused-send fence regressions.
func (s *Store) PauseAdmission(key messaging.FenceKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.paused[key]; ok {
		return
	}
	s.paused[key] = &gate{reached: make(chan struct{}), resume: make(chan struct{})}
}

// ResumeAdmission releases a paused admission for key.
func (s *Store) ResumeAdmission(key messaging.FenceKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, ok := s.paused[key]
	if !ok {
		return
	}
	close(g.resume)
	delete(s.paused, key)
}

// AdmissionReached reports whether an admission for key waited at the pause
// seam.
func (s *Store) AdmissionReached(key messaging.FenceKey) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reached[key]
}

func (s *Store) waitAdmissionGate(ctx context.Context, key messaging.FenceKey) error {
	s.mu.Lock()
	g := s.paused[key]
	var resume chan struct{}
	if g != nil {
		g.once.Do(func() {
			close(g.reached)
			s.reached[key] = true
		})
		resume = g.resume
	}
	s.mu.Unlock()
	if resume == nil {
		return nil
	}
	select {
	case <-resume:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) deadlineLocked(now time.Time, req AdmitRequest) (time.Time, error) {
	deadline, err := messaging.ParseMsgID(req.MessageID, now)
	if err == nil {
		return deadline, nil
	}
	if req.Legacy && errors.Is(err, messaging.ErrMalformedMessageID) {
		return now.Add(DefaultAskTimeout), nil
	}
	return time.Time{}, err
}

// completeLocked terminally completes an edge exactly once. A replied edge
// stays active until its waiter consumes the reply so a late wait can still
// read it. A withdrawal retracts the queued ask at once; an ask that expires
// unanswered keeps its retraction handle for a later withdrawal, because its
// delivery may still be waiting in the target's queue. An ask whose wait ended
// is not completed here: the edge stays open for a reply that arrives late.
// A lost ask stays deliverable and a later reply falls back to fire-and-forget,
// as the unextracted broker did.
func (s *Store) completeLocked(e *edge, outcome messaging.Outcome) {
	if e.completed || s.active[e.key] != e {
		return
	}
	e.completed = true
	e.outcome = outcome
	close(e.done)
	if outcome == messaging.OutcomeReplied {
		return
	}
	delete(s.active, e.key)
	if outcome == messaging.OutcomeWithdrawn && e.remove != nil {
		e.remove()
		e.remove = nil
	}
	if versionedID(e.key.MessageID, s.now()) {
		f := &fence{deadline: e.deadline, outcome: outcome}
		if outcome == messaging.OutcomeTimedOut {
			// The waiter stopped waiting but its delivery may still be queued.
			f.remove = e.remove
			e.remove = nil
		}
		s.setFenceLocked(e.key, f)
	}
}

// consumeLocked removes a replied edge and records its terminal fence, under
// the same versioned-ID rule completeLocked applies.
func (s *Store) consumeLocked(e *edge) {
	if s.active[e.key] != e {
		return
	}
	delete(s.active, e.key)
	if versionedID(e.key.MessageID, s.now()) {
		s.setFenceLocked(e.key, &fence{deadline: e.deadline, outcome: messaging.OutcomeReplied})
	}
}

// findActiveLocked returns the live edge registered for the exact key.
func (s *Store) findActiveLocked(key messaging.FenceKey) *edge {
	return s.active[key]
}

// fenceCountLocked counts the records charged to the shared capacity. Fences
// from edge-absent withdrawals are bounded per sender instead.
func (s *Store) fenceCountLocked() int {
	n := len(s.active) + len(s.tellRoutes)
	for _, f := range s.terminal {
		if !f.absent {
			n++
		}
	}
	return n
}

// setFenceLocked records a terminal fence and keeps the absent-fence counters
// in step with the record it replaces.
func (s *Store) setFenceLocked(key messaging.FenceKey, f *fence) {
	s.dropFenceLocked(key)
	s.terminal[key] = f
	if f.absent {
		s.absentBySender[key.Sender]++
		s.absentFences++
	}
}

// dropFenceLocked releases the counts a replacement or reclaim supersedes, and
// retracts a queued delivery the fence was holding a retraction for.
func (s *Store) dropFenceLocked(key messaging.FenceKey) {
	prev, ok := s.terminal[key]
	if !ok {
		return
	}
	delete(s.terminal, key)
	if prev.remove != nil {
		prev.remove()
	}
	if !prev.absent {
		return
	}
	s.absentFences--
	if n := s.absentBySender[key.Sender] - 1; n > 0 {
		s.absentBySender[key.Sender] = n
	} else {
		delete(s.absentBySender, key.Sender)
	}
}

// generationErrorLocked reports the generation fault for a key. A versioned
// ID must carry the generation it was admitted under; an unversioned ID may
// omit it when the caller is on the legacy path. Callers hold s.mu.
func (s *Store) generationErrorLocked(generation, messageID string, now time.Time, allowLegacy bool) error {
	if generation != "" {
		if generation != s.generation {
			return messaging.ErrGenerationMismatch
		}
		return nil
	}
	if allowLegacy && !versionedID(messageID, now) {
		return nil
	}
	return messaging.ErrGenerationMismatch
}

// versionedID reports whether messageID carries the versioned encoding,
// independent of whether its encoded deadline has passed.
func versionedID(messageID string, now time.Time) bool {
	_, err := messaging.ParseMsgID(messageID, now)
	return !errors.Is(err, messaging.ErrMalformedMessageID)
}

func (s *Store) reclaimLocked(now time.Time) {
	for key, f := range s.terminal {
		if !now.Before(f.deadline) {
			s.dropFenceLocked(key)
		}
	}
}

func (s *Store) ackLocked(key messaging.FenceKey, deadline time.Time) messaging.FenceAck {
	return messaging.FenceAck{
		Sender: key.Sender, MessageID: key.MessageID, Generation: key.Generation,
		Deadline: deadline, Terminal: true,
	}
}
