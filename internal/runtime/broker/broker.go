// Package broker provides a harness-agnostic run broker for agent communication.
// It handles run registration, control message queuing, report/finish/reply ingestion,
// and heartbeat tracking scoped by run ID.
//
// Harness-specific concerns (e.g., MCP sidecar registration, tmux bootstrap, .mcp.json entries)
// live in the individual harness adapter packages, not here.
package broker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/sdougbrown/avenor/internal/channelwrap"
	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/askstore"
	"github.com/sdougbrown/avenor/internal/messaging/inprocess"
	"github.com/sdougbrown/avenor/internal/token"
)

// ControlMessage is a message pushed from Avenor to the sidecar for delivery to Claude.
type ControlMessage struct {
	pickedUp  *atomic.Bool
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	RunID     string          `json:"run_id"`
	FromRunID string          `json:"from_run_id,omitempty"`
	Sender    string          `json:"sender,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
}

// Report is the payload from an avenor_report tool call.
type Report struct {
	RunID   string          `json:"run_id"`
	State   string          `json:"state"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// Finish is the payload from an avenor_finish tool call.
type Finish struct {
	RunID        string          `json:"run_id"`
	Status       string          `json:"status"`
	Summary      string          `json:"summary"`
	FilesChanged []string        `json:"files_changed,omitempty"`
	Payload      json.RawMessage `json:"payload,omitempty"`
}

// Reply is the payload from an avenor_message control_reply call.
type Reply struct {
	RunID   string          `json:"run_id"`
	To      string          `json:"to"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// PermissionState holds a pending permission relay request.
type PermissionState struct {
	RequestID string
	ToolName  string
	Desc      string
	Preview   string
	CreatedAt time.Time
}

// AskEdge tracks a pending ask (blocking request for reply).
type AskEdge struct {
	FromRunID string    `json:"from_run_id"`
	ToRunID   string    `json:"to_run_id"`
	MessageID string    `json:"message_id"`
	CreatedAt time.Time `json:"created_at"`
}

// AskReply carries a reply routed to a waiting sender.
type AskReply struct {
	MessageID string          `json:"message_id"`
	FromRunID string          `json:"from_run_id"`
	Payload   json.RawMessage `json:"payload,omitempty"`
}

// SessionInfo describes a registered run for peer discovery.
type SessionInfo struct {
	RunID string `json:"run_id"`
	Label string `json:"label,omitempty"`
	// Kind is the session role (supervisor or agent), not its conversation kind.
	Kind              string `json:"kind,omitempty"`
	Backend           string `json:"backend,omitempty"`
	Model             string `json:"model,omitempty"`
	Dir               string `json:"dir,omitempty"`
	Repo              string `json:"repo,omitempty"`
	Status            string `json:"status,omitempty"`
	LastSeen          int64  `json:"last_seen"`
	SessionID         string `json:"session_id,omitempty"`
	ParentRunID       string `json:"parent_run_id,omitempty"`
	PendingPermission bool   `json:"pending_permission,omitempty"`
	// ActivityAt is when Status or PendingPermission last changed, in unix
	// seconds, as stamped by the broker that owns the run. LastSeen is presence;
	// this is the run's own state change.
	ActivityAt int64 `json:"activity_at,omitempty"`
	// ParentLocal marks ParentRunID as a run of this broker's own branch.
	// It stays internal: the parent broker receives the namespaced key in
	// the claim instead.
	ParentLocal bool `json:"-"`
	source      *messaging.ConversationSource
	// WorkingOn is the run's self-published blurb: what it is working on, in
	// its own words. Empty when the run published none.
	WorkingOn string `json:"working_on,omitempty"`
	// WorkingOnAt is unix seconds the run last published the blurb; zero when
	// unset or cleared.
	WorkingOnAt int64 `json:"working_on_updated_at,omitempty"`
}

// LastAgentMessage is one run's most recent completed turn. Text is bounded and
// Truncated reports a preview: the producer's flag, or the store's own bound
// having shortened the text.
type LastAgentMessage struct {
	RunID      string `json:"run_id"`
	Label      string `json:"label,omitempty"`
	Text       string `json:"final_output"`
	StopReason string `json:"stop_reason,omitempty"`
	Truncated  bool   `json:"final_output_truncated,omitempty"`
	At         int64  `json:"at,omitempty"`
}

// ErrRunNotOwned reports that a record already holds the requested run ID but a
// writer other than this broker minted its credential — in practice the open
// `/register` route, whose caller chose the token. Adopting such a record would
// hand its author the credential of the run this broker is about to provision,
// so provisioning refuses it instead. See Broker.EnsureRun and Broker.identity.
var ErrRunNotOwned = errors.New("run record was registered by another writer: refusing to adopt its credential")

// RunState holds all per-run broker state.
type RunState struct {
	RunID string
	// owner is the identity of the broker instance that minted this record's
	// credential, or empty for a record the open `/register` route created: that
	// caller chose the token, so no supervisor can vouch for it. It is read and
	// written under the broker's mutex, like Token.
	owner string
	// Token is the credential this run authenticates with. A replacement branch
	// claim rotates it, so it is guarded by the broker's own mutex, not by Mu:
	// read it through Broker.runToken or Broker.runStateFor.
	Token string
	// Peer lease and consumer state are guarded by Mu.
	peer          bool
	peerDeadline  time.Time
	peerRetired   bool
	peerRetiredAt time.Time
	peerPolling   bool
	// peerActivity lets admitted sends finish before retirement removes their edges.
	peerActivity   sync.RWMutex
	ControlQueue   []*ControlMessage
	pollDeliveries int
	RegisteredAt   time.Time
	LastSeen       time.Time
	// LastPolled records every authenticated poll, regardless of caller. The
	// take check needs this separate from LastSeen, which tracks peer leases.
	// It is guarded by Mu.
	LastPolled time.Time
	// A one-shot drain does not establish an inbox for a future reply.
	inboxConsumers      int
	lastLongPoll        time.Time
	continuousPoll      bool
	Reports             []Report
	Finishes            []Finish
	Replies             []Reply
	PermissionRequests  map[string]*PermissionState
	PermissionDecisions map[string]string // requestID -> "allow" or "deny"
	Mu                  sync.Mutex
	Notify              chan struct{}

	// HarnessName is the user-defined session name the harness process supplied
	// for this run: the human named the session in their tool. It is stored apart
	// from Info.Label so a model rename never erases it and it never blocks a
	// later rename. Like Info, it is guarded by Mu and read only through
	// displayName, so label resolution has one reader.
	HarnessName string
	// Session metadata for peer discovery. Info.Label is the name the run was
	// launched with or last renamed to; displayName resolves it against
	// HarnessName.
	Info *SessionInfo
	// LastMessage is the run's most recent completed turn, written by the
	// recorder and the host turn producer. Nil means no turn was recorded.
	LastMessage          *LastAgentMessage
	peerLastTurnSequence uint64
	// Registration provenance, guarded by Mu. A claim never supplies its node.
	nodeID               string
	nodeLabel            string
	localOrigin          bool
	branchID             string
	conversationKind     string
	claimedLastMessageAt int64
	claimedGeneration    string
	claimedHarnessName   bool
	summaryOnly          bool

	// descendant records that this broker holds only because a registered child
	// broker claimed the run. Set when the record is adopted and read under the
	// broker lock, it is the run record's own provenance: a descendant record is
	// never one of this broker's own runs, so only its summary travels upward.
	descendant bool
}

func (st *RunState) Lock()   { st.Mu.Lock() }
func (st *RunState) Unlock() { st.Mu.Unlock() }

// displayName reports the name peers see for this run.
func (st *RunState) displayName() string {
	st.Mu.Lock()
	defer st.Mu.Unlock()
	return st.labelLocked()
}

// setLabelLocked writes name as the run's display label, creating the session
// record when it is missing. The caller holds st.Mu; name is written
// verbatim, so a caller that resets an empty name to the run ID — as
// RenameRun does — applies that rule before calling. Publishing the change
// stays with the caller too: an admission commit publishes only when a label
// actually moved, and an adoption claims a record the branch that owns it
// already publishes.
func (st *RunState) setLabelLocked(runID, name string) {
	if st.Info == nil {
		st.Info = &SessionInfo{RunID: runID}
	}
	st.Info.Label = name
}

// labelLocked resolves the one display name peers see. A harness's own session
// name wins whenever the harness supplied one, because the human chose it; the
// model-set (or launch) name is the fallback, and a run with neither carries its
// run ID. The operator's name is never another run's label, because a reader
// takes it as proof of who is speaking; that run shows its run ID instead.
func (st *RunState) labelLocked() string {
	label := st.HarnessName
	if label == "" && st.Info != nil {
		label = st.Info.Label
	}
	if label == "" || messaging.ReadsAsOperator(label) {
		return st.RunID
	}
	return label
}

// displayName reports the registered name of runID, or the run ID when no run
// is registered under it.
func (b *Broker) displayName(runID string) string {
	if runID == "" {
		return ""
	}
	st := b.GetRun(runID)
	if st == nil {
		return runID
	}
	return st.displayName()
}

// PushControl queues a control message for the given run.
func (b *Broker) PushControl(runID string, msg ControlMessage) error {
	b.mu.RLock()
	st, ok := b.runs[runID]
	b.mu.RUnlock()
	if !ok {
		return fmt.Errorf("run not found: %s", runID)
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()
	if code := enqueueControlLocked(st, &msg, time.Now()); code != "" {
		return fmt.Errorf("%w: %s", enqueueError(code), runID)
	}
	return nil
}

// enqueueControlLocked admits one control message into st's queue, refusing when
// the peer identity behind it can no longer receive, and reports that refusal as
// the code a caller turns into its own answer. The refusal and the enqueue have to
// stay paired: three delivery paths reach a peer's queue, and one of them appending
// to a tombstone would hand a message to a consumer that will never drain it.
//
// The caller holds st.Mu.
func enqueueControlLocked(st *RunState, msg *ControlMessage, now time.Time) string {
	if code := st.peerUnavailableLocked(now); code != "" {
		return code
	}
	if st.RunID == messaging.OperatorRunID && len(st.ControlQueue) >= operatorInboxLimit {
		return "fence-capacity"
	}
	msg.CreatedAt = now
	st.ControlQueue = append(st.ControlQueue, msg)
	st.signalLocked()
	return ""
}

// enqueueError is the typed refusal behind a code enqueueControlLocked reports.
func enqueueError(code string) error {
	if code == messaging.WireCodeFor(messaging.ErrFenceCapacity) {
		return messaging.ErrFenceCapacity
	}
	return messaging.ErrTargetUnavailable
}

// Send enqueues a control message for the given run using raw fields.
// It is a convenience wrapper around PushControl that builds the
// ControlMessage internally. correlationID is optional; it is used as
// the ControlMessage ID when non-empty.
func (b *Broker) Send(runID string, kind string, payload json.RawMessage, correlationID string) error {
	if correlationID == "" {
		correlationID = MakeToken()
	}
	msg := ControlMessage{
		ID:      correlationID,
		Type:    kind,
		RunID:   runID,
		Payload: payload,
	}
	return b.PushControl(runID, msg)
}

// SendTo sends a message from one run to another run's control queue.
// The fromRunID must belong to a registered run whose token matches the
// authenticated caller's token.
func (b *Broker) SendTo(fromRunID, toRunID, kind string, payload json.RawMessage, correlationID string) error {
	return b.sendToAs(fromRunID, toRunID, kind, payload, correlationID, b.displayName(fromRunID))
}

// sendToAs is SendTo with the sender named by the caller. The local seam always
// resolves the asker's name here; a relay instead carries the name the relaying
// branch resolved, because the receiving branch has no record of the asking run.
func (b *Broker) sendToAs(fromRunID, toRunID, kind string, payload json.RawMessage, correlationID, sender string) error {
	b.mu.RLock()
	_, ok := b.runs[toRunID]
	b.mu.RUnlock()
	if !ok {
		return fmt.Errorf("%w: %s", messaging.ErrTargetUnavailable, toRunID)
	}
	if correlationID == "" {
		correlationID = MakeToken()
	}
	msg := ControlMessage{
		ID:        correlationID,
		Type:      kind,
		RunID:     toRunID,
		FromRunID: fromRunID,
		Sender:    sender,
		Payload:   payload,
	}
	return b.PushControl(toRunID, msg)
}

// Ingest routes an incoming message from an agent into the appropriate
// RunState bucket based on kind.
//
// Known kinds:
//   - "done", "failed", "blocked" → stored in Finishes
//   - everything else            → stored in Reports
func (b *Broker) Ingest(runID string, kind string, payload json.RawMessage) error {
	if payload == nil {
		return fmt.Errorf("payload must not be nil")
	}
	b.mu.Lock()
	st, ok := b.runs[runID]
	b.mu.Unlock()
	if !ok {
		return fmt.Errorf("run not found: %s", runID)
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()

	switch kind {
	case "done", "failed", "blocked":
		st.Finishes = append(st.Finishes, Finish{
			RunID:   runID,
			Status:  kind,
			Payload: payload,
		})
	default:
		st.Reports = append(st.Reports, Report{
			RunID:   runID,
			State:   kind,
			Payload: payload,
		})
	}
	st.LastSeen = time.Now()
	return nil
}

// signalLocked sends a non-blocking signal on st.Notify to wake a
// waiting poller. Because the channel is buffered to 1, stale signals
// may sit unread — the consumer must drain Notify after each poll
// to avoid a spurious immediate return when the queue is actually empty.
func (st *RunState) signalLocked() {
	// Non-blocking send means stale signals can be lost if the consumer
	// doesn't drain Notify fast enough. This is intentional — it ensures
	// poll-control never blocks longer than necessary, but means a signal
	// arriving before the consumer drains the channel may be silently dropped.
	select {
	case st.Notify <- struct{}{}:
	default:
	}
}

// Broker is a harness-agnostic, in-process HTTP server that coordinates
// communication between agent harnesses and their orchestrators.
// It owns run-scoped state, message queuing, and lifecycle event ingestion.
type Broker struct {
	groups   *groupState
	addr     string
	listener net.Listener
	mu       sync.RWMutex
	runs     map[string]*RunState
	// labelMu serializes the renames that check a display name for another
	// holder before they write it, so two renames cannot both find a name free.
	labelMu sync.Mutex
	// identity names the supervisor instance this broker mints records for, and
	// is what makes a record "its own": a host sets it from state that outlives
	// the process (Broker.SetIdentity), so a successor can adopt what its
	// predecessor minted, while a record the open `/register` route created
	// carries no identity and is never adopted. It is fixed before the broker
	// serves, and is never empty: an unconfigured broker falls back to an
	// identity only this process knows, which simply makes every record local.
	identity     string
	server       *http.Server
	httpToken    string        // optional global HTTP auth token for push-control endpoint
	pollTimeout  time.Duration // max wait for poll-control before returning empty
	writeTimeout time.Duration // per-connection write deadline (New sets 30s; /wait_reply extends its own deadline)

	// lastReadTimeout bounds one /last_message read, which may cross to another broker.
	lastReadTimeout time.Duration

	// Ask lifecycle state and the delegate seam for local messaging.
	store     *askstore.Store
	messenger messaging.Seam

	// parentLink is the broker-hierarchy seam: the descendant registry its
	// parent routes write, and the ownership test the ask store's publication
	// uses for a run that has no queue here. nil leaves the broker standalone.
	parentLink      messaging.ParentLink
	parentLinkToken string
	// parentLinkVerify authorizes parent-link credentials beyond the single
	// static token above, so an enrolled link store can issue one credential per
	// branch without rotating the broker.
	parentLinkVerify func(token string) bool

	// observerToken is a read-only credential for the roster and last-turn read
	// routes. It authenticates no run, so an observer never appears in the
	// roster, holds a peer lease, or becomes a message target.
	observerToken string

	// operatorToken is a credential for group reads plus posts, summary updates
	// and closes. It also attaches a client to the operator run.
	operatorToken string

	// nodeTokenVerify authorizes top-level peer self-registration on the
	// broker's /register route when a hub requires node enrollment. Nil keeps
	// the route open for standalone/local brokers.
	nodeTokenVerify func(token string) bool
	// nodeAuth verifies an enrolled node credential and returns its display
	// name in one lookup, serving both /register and parent-link routes.
	nodeAuth  func(token string) (label string, ok bool)
	localNode string

	// extraRoutes are host-installed routes served by the broker's HTTP router
	// (for example enrollment endpoints). They are registered before Start.
	extraRoutes []brokerRoute

	// runObserver is notified after the broker's set of owned runs changes, so
	// a host that publishes its runs to another broker re-publishes from here.
	runObserver func()

	// renameMu guards renameHandler, the supervisor-installed authority the
	// authenticated /rename endpoint delegates to.
	renameMu      sync.RWMutex
	renameHandler RenameHandler

	// harnessNameMu guards harnessNameObserver, the host-installed callback
	// SetHarnessName calls after it writes a harness session name, so a host
	// that keeps its own copy of the label follows the write.
	harnessNameMu       sync.RWMutex
	harnessNameObserver func(runID, name string)

	// parentRegisterMu serializes one registration's guard, register and apply:
	// the guard reads the run records and the link's ownership under two lock
	// domains, so a second registration whose own sequence interleaved with this
	// one could retire a record between this guard and this register and leave
	// the registry and the run records disagreeing about who owns a run. A
	// deregistration's retirement runs under the same mutex, so it cannot land
	// between one registration's register and its apply and leave that apply
	// holding records the link no longer owns.
	parentRegisterMu sync.Mutex

	pruneMu   sync.Mutex
	pruneStop context.CancelFunc

	// The attach grant tables. attachCreds holds the grants still pending, by
	// credential; attachByRun names that credential by run, so a relaunch can
	// replace the one it never spent. attachConsumed is the bounded history that
	// lets the broker answer `409 attach-consumed` to a second session holding a
	// spent credential: it holds the one credential the run's current launch
	// spent, replaced rather than appended, so the tables are bounded by the runs
	// the broker holds and not by how many times a run was relaunched. All three
	// are read and written under mu, the lock guarding the records they name.
	attachCreds    map[string]string // credential -> runID of a grant still pending
	attachByRun    map[string]string // runID -> the credential still pending
	attachConsumed map[string]string // runID -> the credential the current launch spent
}

// New creates a broker on an ephemeral loopback port.
// The resulting addr is available after Start.
func New(globalToken string) *Broker {
	b := &Broker{
		groups:         newGroupState(),
		runs:           make(map[string]*RunState),
		identity:       "broker:" + MakeToken(),
		httpToken:      globalToken,
		pollTimeout:    2 * time.Second,
		writeTimeout:   30 * time.Second,
		store:          askstore.New(askstore.Options{}),
		attachCreds:    make(map[string]string),
		attachByRun:    make(map[string]string),
		attachConsumed: make(map[string]string),

		lastReadTimeout: messaging.LastReadTimeout,
	}
	b.store.SetBackend(brokerBackend{broker: b})
	b.store.SetRemoteDeliver(b.lateReplyDeliver)
	b.messenger = localMessenger{broker: b}
	return b
}

// lateReplyDeliver delivers a late answer to an abandoned ask's asker. A run
// a child branch owns has no queue here, so the answer relays the way a tell
// does — the reply's own route, already recorded, is what makes the asker's
// answer routable. Everything else queues through the broker backend.
func (b *Broker) lateReplyDeliver(ctx context.Context, target string, msg messaging.InboundMessage) (neverQueued bool, err error) {
	if link, _ := b.parentSeam(); link != nil && link.Owns(target) {
		err := b.seam().Tell(ctx, messaging.TellRequest{
			FromRunID:     msg.FromRunID,
			ToRunID:       target,
			Kind:          msg.Kind,
			Payload:       msg.Payload,
			CorrelationID: msg.MessageID,
		})
		if err != nil {
			b.store.DeleteTellRoute(msg.MessageID)
		}
		// A missing response does not prove the child failed to queue it.
		return false, err
	}
	_, err = b.store.Backend().Publish(target, msg)
	return err != nil, err
}

// SetIdentity sets the supervisor identity this broker mints run records under.
// A host passes its own stable identity — the same value across restarts of the
// supervisor that owns it — so a successor adopts the records its predecessor
// minted instead of refusing them. The broker has already fixed a
// process-scoped identity of its own, so an empty value leaves it alone: a
// record minted that way is adoptable only by this process, never by another
// writer. Call it before the broker serves.
func (b *Broker) SetIdentity(identity string) {
	if identity == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.identity = identity
}

// ownsRecord reports whether this broker minted st's credential, so that a
// credential it carries is one this supervisor put there rather than one a
// registrant chose. The caller holds b.mu.
func (b *Broker) ownsRecord(st *RunState) bool {
	return st.owner != "" && st.owner == b.identity
}

// Store returns the ask store the broker serves.
func (b *Broker) Store() *askstore.Store { return b.store }

// LocalMessenger returns the broker's own messaging implementation. A host
// that owns a parent link composes it for every target that is still local.
func (b *Broker) LocalMessenger() messaging.Seam { return localMessenger{broker: b} }

// SetMessenger installs the delegate seam for local messaging. A nil messenger
// restores the broker's own implementation.
func (b *Broker) SetMessenger(m messaging.Seam) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if m == nil {
		m = b.LocalMessenger()
	}
	b.messenger = m
}

// SetParentLink installs the broker's parent-link seam: the descendant registry
// the parent routes write, and the ownership test a publication uses for a run
// that a child broker owns and this one has no queue for. A nil link leaves the
// parent routes unserved, which is what a standalone broker reports.
func (b *Broker) SetParentLink(link messaging.ParentLink) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.parentLink = link
}

// SetParentLinkToken sets the bearer credential the broker's parent routes
// require. Empty leaves them to the loopback, same-user trust the broker's
// local routes already run on.
func (b *Broker) SetParentLinkToken(token string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.parentLinkToken = token
}

// SetParentLinkVerifier installs an additional parent-link credential check. A
// token accepted by either the static credential or the verifier authorizes the
// parent routes, so a hub can enroll branches with per-branch credentials.
func (b *Broker) SetParentLinkVerifier(fn func(string) bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.parentLinkVerify = fn
}

// SetObserverToken sets the read-only observer credential. It authorizes GET
// /sessions and GET /last_message only; it is not a run credential and creates
// no roster record or peer lease.
func (b *Broker) SetObserverToken(token string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.observerToken = token
}

// SetNodeTokenVerifier requires a valid node enrollment credential on POST
// /register. A nil verifier leaves /register open, which is the standalone
// broker behavior.
func (b *Broker) SetNodeTokenVerifier(fn func(string) bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nodeTokenVerify = fn
}

// SetLocalNode supplies the display name for local runs without an enrollment label.
func (b *Broker) SetLocalNode(name string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.localNode = name
}

// SetNodeAuthenticator installs a single credential lookup that verifies an
// enrolled node token and returns its display name for both /register and
// parent-link routes.
func (b *Broker) SetNodeAuthenticator(fn func(token string) (label string, ok bool)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nodeAuth = fn
}

// Handle registers an additional route on the broker's HTTP router. It must be
// called before Start.
func (b *Broker) Handle(pattern string, handler http.Handler) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.extraRoutes = append(b.extraRoutes, brokerRoute{pattern: pattern, handler: handler})
}

type brokerRoute struct {
	pattern string
	handler http.Handler
}

// InstallParentLink installs everything a parent broker serves its parent-link
// routes with: the descendant registry those routes write, the bearer credential
// they require, and the callback that re-publishes this broker's owned runs when
// its run set changes. A nil link leaves the parent routes unserved, which is
// what a standalone broker reports.
func (b *Broker) InstallParentLink(link messaging.ParentLink, token string, observer func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.parentLink = link
	b.parentLinkToken = token
	b.runObserver = observer
}

func (b *Broker) parentSeam() (messaging.ParentLink, string) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.parentLink, b.parentLinkToken
}

// SetRunObserver installs a callback the broker runs whenever its set of owned
// runs changes. It is called after the change is applied and outside the
// broker lock, so the callback may read the broker's own state.
func (b *Broker) SetRunObserver(fn func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.runObserver = fn
}

// runSetChanged notifies the installed run observer.
func (b *Broker) runSetChanged() {
	b.mu.RLock()
	fn := b.runObserver
	b.mu.RUnlock()
	if fn != nil {
		fn()
	}
}

// RenameHandler is the authority a rename delegates to. It persists the name
// and returns the resolved run and the label before and after the write.
// asDefault marks a name the harness chose and not a person, which the
// authority makes unique instead of refusing. The broker installs one only
// when a supervisor owns it; a broker without one falls back to the caller's
// own record.
type RenameHandler func(callerRunID, sessionID, name string, asDefault bool) (messaging.RenameResult, error)

// SetRenameHandler installs the authority POST /rename delegates to.
func (b *Broker) SetRenameHandler(fn RenameHandler) {
	b.renameMu.Lock()
	defer b.renameMu.Unlock()
	b.renameHandler = fn
}

func (b *Broker) renameAuthority() RenameHandler {
	b.renameMu.RLock()
	defer b.renameMu.RUnlock()
	return b.renameHandler
}

func (b *Broker) seam() messaging.Seam {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.messenger == nil {
		return localMessenger{broker: b}
	}
	return b.messenger
}

// Last reads one run's recorded last turn through the messaging seam: this
// broker's own record for a run it holds, the parent's for one it does not.
func (b *Broker) Last(ctx context.Context, runID string) (messaging.PeerLast, error) {
	return b.seam().Last(ctx, runID)
}

// MessengerTransport returns the in-process transport over the broker's ask
// store whose ask, reply and peer operations enter the messenger seam at call
// time. A messenger installed after this transport was built is still reached.
func (b *Broker) MessengerTransport() messaging.Transport {
	return inprocess.NewRouted(b.store, b.seam)
}

// MakeToken returns a random opaque credential via the shared hex generator.
// It panics if crypto/rand fails, matching its use as an infallible helper.
func MakeToken() string {
	credential, err := token.NewHex(16)
	if err != nil {
		panic(fmt.Sprintf("crypto/rand: %v", err))
	}
	return credential
}

const defaultListenAddr = "127.0.0.1:0"

// Start binds the broker to an ephemeral loopback port.
func (b *Broker) Start() error {
	return b.StartOn(defaultListenAddr)
}

// StartOn binds the broker to addr. An empty addr keeps Start's default: an
// ephemeral loopback port. The listener's actual address, including the port
// the kernel assigned, is what Addr reports.
func (b *Broker) StartOn(addr string) error {
	if addr == "" {
		addr = defaultListenAddr
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	// The resolver accepts aliases for the wildcard that a lexical check on
	// addr never sees, so the refusal follows the bound address.
	if tcpAddr, ok := l.Addr().(*net.TCPAddr); ok && tcpAddr.IP.IsUnspecified() {
		_ = l.Close()
		return fmt.Errorf("broker address %q is a wildcard bind (%s); bind a concrete interface address (e.g. 127.0.0.1:8787 or 192.0.2.10:8787) because children on this host are told to reach the bound address, which a wildcard does not name", addr, tcpAddr)
	}
	b.mu.Lock()
	if err := b.groups.Load(); err != nil {
		b.mu.Unlock()
		_ = l.Close()
		return fmt.Errorf("load broker groups: %w", err)
	}
	b.listener = l
	b.mu.Unlock()

	router := http.NewServeMux()
	b.registerGroupRoutes(router)
	router.HandleFunc("/health", b.handleHealth)
	router.HandleFunc("/register", b.withMethod("POST", b.handleRegister))
	router.HandleFunc("/retire", b.withMethod("POST", b.withAuth(b.handleRetirePeer)))
	router.HandleFunc("/attach", b.withMethod("POST", b.handleAttach))
	router.HandleFunc("/operator/attach", b.withMethod("POST", b.handleOperatorAttach))
	router.HandleFunc("/heartbeat", b.withMethod("POST", b.withAuth(b.handleHeartbeat)))
	router.HandleFunc("/push-control", b.withMethod("POST", b.withAuth(b.handlePushControl)))
	router.HandleFunc("/poll-control", b.withMethod("POST", b.withAuth(b.handlePollControl)))
	router.HandleFunc("/report", b.withMethod("POST", b.withAuth(b.handleReport)))
	router.HandleFunc("/finish", b.withMethod("POST", b.withAuth(b.handleFinish)))
	router.HandleFunc("/reply", b.withMethod("POST", b.withAuth(b.handleReply)))
	router.HandleFunc("/send", b.withMethod("POST", b.withAuth(b.withPeerAdmission(b.handleSend))))
	router.HandleFunc("/wait_reply", b.withMethod("POST", b.withAuth(b.handleWaitReply)))
	router.HandleFunc("/cancel_message", b.withMethod("POST", b.withAuth(b.handleCancelMessage)))
	router.HandleFunc("/sessions", b.withMethod("GET", b.withReadAuth(b.handleSessions)))
	router.HandleFunc("/rename", b.withMethod("POST", b.withAuth(b.handleRename)))
	router.HandleFunc("/working_on", b.withMethod("POST", b.withAuth(b.handleWorkingOn)))
	router.HandleFunc("/session_name", b.withMethod("POST", b.withAuth(b.handleSessionName)))
	router.HandleFunc("/last_message", b.routeLastMessage)
	router.HandleFunc("/permission_request", b.withMethod("POST", b.withAuth(b.handlePermissionRequest)))
	router.HandleFunc("/permission", b.withMethod("POST", b.withAuth(b.handlePermission)))
	router.HandleFunc("/parent/register", b.withMethod("POST", b.handleParentRegister))
	router.HandleFunc("/parent/deregister", b.withMethod("POST", b.handleParentDeregister))
	router.HandleFunc("/relay", b.withMethod("POST", b.withAuth(b.handleRelay)))
	b.mu.RLock()
	extraRoutes := append([]brokerRoute(nil), b.extraRoutes...)
	b.mu.RUnlock()
	for _, route := range extraRoutes {
		router.Handle(route.pattern, route.handler)
	}

	b.server = &http.Server{
		Handler:      router,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: b.writeTimeout, // /wait_reply extends its own deadline via http.NewResponseController
	}
	go func() {
		_ = b.server.Serve(l)
	}()

	pruneCtx, pruneCancel := context.WithCancel(context.Background())
	b.pruneMu.Lock()
	b.pruneStop = pruneCancel
	b.pruneMu.Unlock()
	go b.store.RunPruneLoop(pruneCtx)
	go b.runPeerLeaseLoop(pruneCtx)

	return nil
}

func (b *Broker) Addr() string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.listener == nil {
		return ""
	}
	return b.listener.Addr().String()
}

// URL reports the http base this broker's peers address it at, or "" while it
// is not listening. It is the one spelling of that address: the supervisor's
// broker links and the launch environment a peer child joins by both read it
// here, so neither can drift into a bare scheme or a different host form.
func (b *Broker) URL() string {
	return messaging.BrokerURL(b.Addr())
}

func (b *Broker) Stop() error {
	b.pruneMu.Lock()
	if b.pruneStop != nil {
		b.pruneStop()
		b.pruneStop = nil
	}
	b.pruneMu.Unlock()
	var err error
	if b.server != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err = b.server.Shutdown(ctx)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	flushErr := b.groups.Stop(ctx)
	b.store.Reset()
	return errors.Join(err, flushErr)
}

// --- HTTP helpers ---

func (b *Broker) withMethod(method string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != method {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		next(w, r)
	}
}

// authenticatedCaller reports the run ID withAuth verified, which travels on
// the messaging leaf's caller-run key so a handler never has to trust the
// request body for the caller's identity and one key serves every reader.
func authenticatedCaller(r *http.Request) string {
	caller, _ := messaging.CallerRun(r.Context())
	return caller
}

// bearerAuthorized reports whether the request's Authorization header presents
// the expected Bearer credential.
func bearerAuthorized(r *http.Request, expected string) bool {
	auth := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(auth, prefix) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(strings.TrimSpace(auth[len(prefix):])), []byte(expected)) == 1
}

// operatorContextKey carries an authenticated operator identity through a
// request. It is unexported so only this package can mark a request.
type operatorContextKey struct{}

type operatorCall struct {
	label string
	node  string
}

const operatorLabelHeader = "X-Avenor-Operator-Label"

// operatorSenderID is the non-routeable sender identity recorded on operator
// group posts. Run registration and minting refuse it, and it is distinct from
// ordinary run IDs, so a live run named "operator" cannot collide with it.
const operatorSenderID = "operator:group"

func operatorCallFrom(ctx context.Context) (operatorCall, bool) {
	op, ok := ctx.Value(operatorContextKey{}).(operatorCall)
	return op, ok
}

func validOperatorLabel(label string) bool {
	return utf8.RuneCountInString(label) >= 1 && messaging.ValidGroupRole(label)
}

// withReadAuth allows the configured read-only observer or operator bearer
// token on the roster and last-turn read routes, and otherwise falls through to
// run auth.
func (b *Broker) withReadAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b.mu.RLock()
		observer := b.observerToken
		operator := b.operatorToken
		b.mu.RUnlock()
		if observer != "" && bearerAuthorized(r, observer) {
			next(w, r)
			return
		}
		if operator != "" && bearerAuthorized(r, operator) {
			next(w, r)
			return
		}
		b.withAuth(next)(w, r)
	}
}

// withOperatorAuth accepts the operator bearer token on group mutation routes,
// marking the request context with the operator identity, and otherwise falls
// through to run auth.
func (b *Broker) withOperatorAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b.mu.RLock()
		operator := b.operatorToken
		node := b.localNode
		b.mu.RUnlock()
		if operator != "" && bearerAuthorized(r, operator) {
			label := r.Header.Get(operatorLabelHeader)
			if label == "" {
				label = "operator"
			}
			if !validOperatorLabel(label) {
				writeCodedError(w, http.StatusBadRequest, "invalid operator label", "invalid-request")
				return
			}
			op := operatorCall{label: label, node: node}
			ctx := context.WithValue(r.Context(), operatorContextKey{}, op)
			next(w, r.WithContext(ctx))
			return
		}
		b.withAuth(next)(w, r)
	}
}

func (b *Broker) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Check global HTTP token for push-control
		if b.httpToken != "" && r.URL.Path == "/push-control" {
			if !bearerAuthorized(r, b.httpToken) {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			next(w, r)
			return
		}
		// Auth: credentials travel in the JSON body (POST) or, for GET, in
		// request headers, never in the URL.
		var cred struct {
			RunID string `json:"run_id"`
			Token string `json:"token"`
		}
		if r.Method == http.MethodGet {
			cred.RunID = r.Header.Get(messaging.HeaderRunID)
			cred.Token = r.Header.Get(messaging.HeaderRunToken)
		} else {
			const maxBody = 1 << 20 // 1 MiB
			limited := io.LimitReader(r.Body, maxBody+1)
			bodyBytes, err := io.ReadAll(limited)
			if err != nil {
				http.Error(w, "bad request", http.StatusBadRequest)
				return
			}
			if len(bodyBytes) > maxBody {
				http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
				return
			}
			if err := json.Unmarshal(bodyBytes, &cred); err != nil {
				http.Error(w, "bad request", http.StatusBadRequest)
				return
			}
			// Replace request body with a fresh reader containing the same bytes.
			r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
			if r.ContentLength > 0 {
				r.ContentLength = int64(len(bodyBytes))
			}
		}
		if cred.RunID == "" || cred.Token == "" {
			http.Error(w, "unauthorized: missing run_id or token", http.StatusUnauthorized)
			return
		}
		st, want, ok := b.runStateFor(cred.RunID)
		if !ok || subtle.ConstantTimeCompare([]byte(cred.Token), []byte(want)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		st.Mu.Lock()
		peerCode := st.peerUnavailableLocked(time.Now())
		st.Mu.Unlock()
		if peerCode != "" {
			writePeerGone(w, peerCode)
			return
		}
		// The authenticated run travels on the messaging leaf's caller-run key,
		// the one key the peer export and the router's own handlers read.
		ctx := messaging.WithCallerRun(r.Context(), cred.RunID)
		next(w, r.WithContext(ctx))
	}
}

// --- handlers ---

// withPeerAdmission holds a peer's activity lock for the length of a request that
// admits work into its inbox, so expirePeers cannot tombstone (and clear the
// queue of) a peer mid-request. It is composed into the route table rather than
// inferred there, because expirePeers' TryLock treats a held lock as proof the
// peer is serving: a route that needs this and does not have it silently loses
// the protection.
//
// It is composed inside withAuth, which is what makes the authenticated run
// known.
func (b *Broker) withPeerAdmission(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		st, _, ok := b.runStateFor(authenticatedCaller(r))
		if ok && st.peer {
			st.peerActivity.RLock()
			defer st.peerActivity.RUnlock()
		}
		next(w, r)
	}
}

func (b *Broker) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// handleRegister mints a run or retries a registration with its credential.
// Peer registrations acknowledge lease support; provisioned attach grants are
// minted only in process and never returned by this open route.
func (b *Broker) handleRegister(w http.ResponseWriter, r *http.Request) {
	var body struct {
		RunID     string `json:"run_id"`
		Token     string `json:"token"`
		Peer      bool   `json:"peer"`
		NodeToken string `json:"node_token"`
		Backend   string `json:"backend"`
		SessionID string `json:"session_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if body.RunID == "" {
		http.Error(w, "missing run_id", http.StatusBadRequest)
		return
	}
	if reservedRunID(body.RunID) {
		writeCodedError(w, http.StatusBadRequest, "run_id is reserved", "invalid-request")
		return
	}
	b.mu.RLock()
	nodeAuth := b.nodeAuth
	verifyNode := b.nodeTokenVerify
	b.mu.RUnlock()
	var nodeID, nodeLabel string
	if nodeAuth != nil || verifyNode != nil {
		presented := strings.TrimSpace(body.NodeToken)
		if presented == "" {
			presented = bearerToken(r)
		}
		var ok bool
		if presented != "" {
			if nodeAuth != nil {
				nodeLabel, ok = nodeAuth(presented)
			} else {
				ok = verifyNode(presented)
			}
		}
		if !ok {
			writeCodedError(w, http.StatusUnauthorized, "node enrollment credential required", "auth-rejected")
			return
		}
		nodeID = enrollmentID(presented)
	}
	localOrigin := nodeID == "" && isLoopbackRemoteAddr(r.RemoteAddr)
	if (body.Backend != "" || body.SessionID != "") && (!body.Peer || !messaging.ValidSessionID(body.Backend) || !messaging.ValidSessionID(body.SessionID)) {
		http.Error(w, "invalid native session", http.StatusBadRequest)
		return
	}

	b.mu.Lock()
	if st, exists := b.runs[body.RunID]; exists {
		if body.Token == "" || subtle.ConstantTimeCompare([]byte(body.Token), []byte(st.Token)) != 1 {
			b.mu.Unlock()
			http.Error(w, "run already registered", http.StatusConflict)
			return
		}
		st.Mu.Lock()
		if body.Peer != st.peer || st.nodeID != nodeID || (body.SessionID != "" && !st.matchesNativeLocked(body.Backend, body.SessionID)) {
			st.Mu.Unlock()
			b.mu.Unlock()
			writeCodedError(w, http.StatusConflict, "registration does not match this run", "registration-mismatch")
			return
		}
		if st.peerUnavailableLocked(time.Now()) != "" {
			st.Mu.Unlock()
			b.mu.Unlock()
			writeCodedError(w, http.StatusConflict, "peer identity cannot be registered again", "peer-retired")
			return
		}
		st.nodeLabel = nodeLabel
		st.localOrigin = localOrigin
		st.RegisteredAt = time.Now()
		st.LastSeen = time.Now()
		// A retry is a live peer saying hello again, so it renews like the first
		// hello did. Refresh only LastSeen and a lost response costs the session
		// its place in the mesh 60 seconds later, with a successful re-register on
		// the record.
		st.renewPeerLeaseLocked(time.Now())
		node := b.resolvedNodeLocked(st)
		st.Mu.Unlock()
		respToken := st.Token
		b.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		answer := map[string]any{"token": respToken, "run_id": st.RunID}
		if node != "" {
			answer["node"] = node
		}
		if body.Peer {
			answer["peer"] = true
			answer["lease_ms"] = peerLease.Milliseconds()
		}
		_ = json.NewEncoder(w).Encode(answer)
		return
	}
	token := body.Token
	if token == "" {
		token = MakeToken()
	}
	// No owner: whoever posted this chose the token, so the record is one no
	// supervisor can adopt for a launch it provisions (see EnsureRun).
	st := &RunState{
		RunID:               body.RunID,
		Token:               token,
		peer:                body.Peer,
		nodeID:              nodeID,
		nodeLabel:           nodeLabel,
		localOrigin:         localOrigin,
		RegisteredAt:        time.Now(),
		LastSeen:            time.Now(),
		Notify:              make(chan struct{}, 1),
		PermissionRequests:  make(map[string]*PermissionState),
		PermissionDecisions: make(map[string]string),
	}
	if body.SessionID != "" {
		st.Info = &SessionInfo{RunID: body.RunID, Backend: body.Backend, SessionID: body.SessionID}
	}
	st.renewPeerLeaseLocked(time.Now())
	st.Mu.Lock()
	node := b.resolvedNodeLocked(st)
	st.Mu.Unlock()
	b.runs[body.RunID] = st
	b.mu.Unlock()
	b.runSetChanged()

	w.Header().Set("Content-Type", "application/json")
	answer := map[string]any{"token": token, "run_id": st.RunID}
	if node != "" {
		answer["node"] = node
	}
	if body.Peer {
		answer["peer"] = true
		answer["lease_ms"] = peerLease.Milliseconds()
	}
	_ = json.NewEncoder(w).Encode(answer)
}

// handleAttach trades one launch's attach credential for its run's own
// credential, exactly once. It is the gate that keeps a run to one inbound
// consumer: a launch was handed the credential, and a second session holding
// the same environment — a nested harness spawned from the provisioned
// session's own shell — presents a consumed one and is refused. /register is no
// way around it either: it will not re-mint a run that already exists without
// that run's token, which the child never holds.
//
// The route is open like /register: the credential is the authentication, and
// it is worthless once spent. Nothing here trusts the body's run id beyond
// checking that it names the run the credential was minted for, which is why
// only the broker's own provisioning path can mint one (Broker.MintAttach).
func (b *Broker) handleAttach(w http.ResponseWriter, r *http.Request) {
	var body struct {
		RunID string `json:"run_id"`
		Token string `json:"token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if body.RunID == "" || body.Token == "" {
		http.Error(w, "missing run_id or token", http.StatusBadRequest)
		return
	}

	b.mu.Lock()
	if spent, ok := b.attachConsumed[body.RunID]; ok && spent == body.Token {
		b.mu.Unlock()
		writeJSONBody(w, http.StatusConflict, map[string]any{
			"code":  "attach-consumed",
			"error": "this launch's attach credential was already used: a run takes one inbound consumer, so another session cannot join it",
		})
		return
	}
	grantRun, ok := b.attachCreds[body.Token]
	if !ok || grantRun != body.RunID {
		b.mu.Unlock()
		http.Error(w, "unauthorized: unknown attach credential", http.StatusUnauthorized)
		return
	}
	st, ok := b.runs[body.RunID]
	if !ok {
		b.mu.Unlock()
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	// Spending the grant drops it outright and keeps only the one-credential
	// history the 409 above needs, so relaunches cannot accumulate dead grants.
	delete(b.attachCreds, body.Token)
	delete(b.attachByRun, body.RunID)
	b.attachConsumed[body.RunID] = body.Token
	st.Mu.Lock()
	node := b.resolvedNodeLocked(st)
	runToken := st.Token
	st.Mu.Unlock()
	b.mu.Unlock()
	answer := map[string]string{"run_id": body.RunID, "token": runToken}
	if node != "" {
		answer["node"] = node
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(answer)
}

// resolvedNodeLocked requires b.mu and st.Mu.
func (b *Broker) resolvedNodeLocked(st *RunState) string {
	if st.nodeLabel != "" {
		return st.nodeLabel
	}
	if st.localOrigin {
		return b.localNode
	}
	return ""
}

func (b *Broker) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Token     string `json:"token"`
		Backend   string `json:"backend"`
		Dir       string `json:"dir"`
		Repo      string `json:"repo"`
		SessionID string `json:"session_id"`
		Status    string `json:"status"`
		// PendingPermission rides the activity snapshot: a native harness
		// reports its permission wait the way a supervisor reports a child's.
		PendingPermission bool `json:"pending_permission"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if body.Status != "" {
		if (body.Status != "idle" && body.Status != "running" && body.Status != "ended") ||
			!messaging.ValidSessionID(body.SessionID) || !messaging.ValidSessionID(body.Backend) ||
			len(body.Repo) > 256 || strings.ContainsAny(body.Repo, "\x00\r\n") ||
			len(body.Dir) > 4096 || strings.ContainsAny(body.Dir, "\x00\r\n") {
			http.Error(w, "invalid session activity", http.StatusBadRequest)
			return
		}
	}
	var activity *RunActivity
	if body.Status != "" {
		activity = &RunActivity{
			Backend: body.Backend, Dir: body.Dir, Repo: body.Repo, SessionID: body.SessionID, Status: body.Status,
			PendingPermission: body.PendingPermission,
		}
	}
	code, peerCode := b.RecordHeartbeat(authenticatedCaller(r), body.Token, activity)
	switch code {
	case http.StatusUnauthorized:
		http.Error(w, "unauthorized", code)
		return
	case http.StatusForbidden:
		if peerCode == "registration-mismatch" {
			writeCodedError(w, code, "heartbeat native session does not match this run", peerCode)
			return
		}
		http.Error(w, "a supervised or adopted run's activity is published by its owner", code)
		return
	case http.StatusGone:
		writePeerGone(w, peerCode)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (b *Broker) handlePushControl(w http.ResponseWriter, r *http.Request) {
	var msg ControlMessage
	if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if msg.RunID == "" || msg.ID == "" || msg.Type == "" {
		http.Error(w, "missing fields", http.StatusBadRequest)
		return
	}

	b.mu.Lock()
	st, ok := b.runs[msg.RunID]
	b.mu.Unlock()
	if !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}

	st.Mu.Lock()
	if code := enqueueControlLocked(st, &msg, time.Now()); code != "" {
		st.Mu.Unlock()
		if err := enqueueError(code); errors.Is(err, messaging.ErrFenceCapacity) {
			writeSendError(w, err)
			return
		}
		writePeerGone(w, code)
		return
	}
	st.Mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]bool{"queued": true})
}

// Pi waits two seconds between long polls. Only repeated polls earn this gap.
const repollGap = 2500 * time.Millisecond

func (b *Broker) handlePollControl(w http.ResponseWriter, r *http.Request) {
	var body struct {
		RunID string `json:"run_id"`
		// AgentOnly drains the agent_message entries only. Control messages
		// stay queued for the consumers that act on them.
		AgentOnly bool `json:"agent_only"`
		// Limit caps the drained entries. The excess stays queued, so a
		// bounded poll loses nothing.
		Limit int `json:"limit"`
		// NoWait returns immediately with an empty list when no messages are
		// queued, so synchronous hook drains do not wait for the long-poll
		// timeout.
		NoWait bool `json:"nowait"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	b.mu.Lock()
	st, ok := b.runs[body.RunID]
	b.mu.Unlock()
	if !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}

	st.Mu.Lock()
	st.LastPolled = time.Now()
	if st.peer {
		if code := st.peerUnavailableLocked(time.Now()); code != "" {
			st.Mu.Unlock()
			writePeerGone(w, code)
			return
		}
	}
	// Two clients on one inbox would each take some of its messages.
	if st.peer || st.RunID == messaging.OperatorRunID {
		if st.peerPolling {
			st.Mu.Unlock()
			writeCodedError(w, http.StatusConflict, "another peer poll is active", "duplicate-consumer")
			return
		}
		st.peerPolling = true
		st.renewPeerLeaseLocked(time.Now())
		st.LastSeen = time.Now()
		defer func() { st.Mu.Lock(); st.peerPolling = false; st.Mu.Unlock() }()
	}
	if len(st.ControlQueue) == 0 && !body.NoWait {
		st.inboxConsumers++
		continuing := time.Since(st.lastLongPoll) <= repollGap
		notify := st.Notify
		st.Mu.Unlock()
		select {
		case <-notify:
		case <-time.After(b.pollTimeout):
		case <-r.Context().Done():
		}
		st.Mu.Lock()
		st.inboxConsumers--
		if r.Context().Err() != nil {
			st.Mu.Unlock()
			return
		}
		st.lastLongPoll = time.Now()
		st.continuousPoll = continuing
	}
	if code := st.peerUnavailableLocked(time.Now()); code != "" {
		st.Mu.Unlock()
		writePeerGone(w, code)
		return
	}
	msgs, queued := partitionDrained(st.ControlQueue, body.AgentOnly, body.Limit)
	for _, msg := range msgs {
		msg.markPickedUp()
	}
	st.ControlQueue = queued
	if len(st.ControlQueue) > 0 {
		st.signalLocked()
	}
	if len(msgs) > 0 {
		select {
		case <-st.Notify:
		default:
		}
	}
	st.Mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Avenor-Poll-Nowait", "1")
	_ = json.NewEncoder(w).Encode(msgs)
}

func (b *Broker) handleReport(w http.ResponseWriter, r *http.Request) {
	var rep Report
	if err := json.NewDecoder(r.Body).Decode(&rep); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	b.ingest(w, rep.RunID, func(st *RunState) { st.Reports = append(st.Reports, rep) })
}

func (b *Broker) handleFinish(w http.ResponseWriter, r *http.Request) {
	var fin Finish
	if err := json.NewDecoder(r.Body).Decode(&fin); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	b.ingest(w, fin.RunID, func(st *RunState) { st.Finishes = append(st.Finishes, fin) })
}

func (b *Broker) handleReply(w http.ResponseWriter, r *http.Request) {
	var rep Reply
	if err := json.NewDecoder(r.Body).Decode(&rep); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	b.ingest(w, rep.RunID, func(st *RunState) { st.Replies = append(st.Replies, rep) })
}

func (b *Broker) handlePermissionRequest(w http.ResponseWriter, r *http.Request) {
	var body struct {
		RunID     string `json:"run_id"`
		RequestID string `json:"request_id"`
		ToolName  string `json:"tool_name"`
		Desc      string `json:"description"`
		Preview   string `json:"input_preview"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	b.ingest(w, body.RunID, func(st *RunState) {
		st.PermissionRequests[body.RequestID] = &PermissionState{
			RequestID: body.RequestID,
			ToolName:  body.ToolName,
			Desc:      body.Desc,
			Preview:   body.Preview,
			CreatedAt: time.Now(),
		}
	})
}

func (b *Broker) handlePermission(w http.ResponseWriter, r *http.Request) {
	var body struct {
		RunID     string `json:"run_id"`
		RequestID string `json:"request_id"`
		Behavior  string `json:"behavior"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	b.ingest(w, body.RunID, func(st *RunState) {
		st.PermissionDecisions[body.RequestID] = body.Behavior
	})
}

// handleSend routes a message from one run to another. It supports
// fire-and-forget (no special fields), ask (expects_reply=true), and
// reply (reply_to is set).
func (b *Broker) handleSend(w http.ResponseWriter, r *http.Request) {
	// withAuth already read and replaced the body. Parse the full body
	// once to extract both credentials and send fields.
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	var fullBody struct {
		RunID        string          `json:"run_id"`
		Token        string          `json:"token"`
		FromRunID    string          `json:"from_run_id"`
		ToRunID      string          `json:"to_run_id"`
		Type         string          `json:"type"`
		Payload      json.RawMessage `json:"payload"`
		Generation   string          `json:"generation"`
		Sender       string          `json:"sender"`
		MessageID    string          `json:"message_id"`
		ReplyTo      string          `json:"reply_to"`
		ExpectsReply bool            `json:"expects_reply"`
	}
	if err := json.Unmarshal(bodyBytes, &fullBody); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if fullBody.FromRunID == "" || fullBody.Type == "" {
		writeCodedError(w, http.StatusBadRequest, "missing fields", "invalid-request")
		return
	}
	if fullBody.FromRunID != authenticatedCaller(r) {
		writeCodedError(w, http.StatusForbidden, "from_run_id does not match the authenticated run", "sender-mismatch")
		return
	}
	// Validate that the authenticated caller matches from_run_id's token.
	fromSt, fromToken, ok := b.runStateFor(fullBody.FromRunID)
	if !ok {
		writeCodedError(w, http.StatusNotFound, "from run not found", "invalid-request")
		return
	}
	if subtle.ConstantTimeCompare([]byte(fullBody.Token), []byte(fromToken)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	// The registered name is bound to the token that authenticated the run, so
	// no caller can announce itself as a different participant. A request that
	// names nobody takes the registered name.
	senderName := fromSt.displayName()
	if fullBody.Sender != "" && fullBody.Sender != senderName {
		writeCodedError(w, http.StatusForbidden, "sender does not match this run", "sender-mismatch")
		return
	}

	// The payload carries the routing a legacy sender writes; the envelope
	// carries the same routing for clients that keep the payload opaque. Both
	// are read, and only a pair that disagrees is refused.
	msgID := fullBody.MessageID
	replyTo := fullBody.ReplyTo
	expectsReply := fullBody.ExpectsReply
	if fullBody.Type == "agent_message" && len(fullBody.Payload) > 0 {
		var am AgentMessage
		if err := json.Unmarshal(fullBody.Payload, &am); err != nil {
			writeCodedError(w, http.StatusBadRequest, "payload is not an agent message", "invalid-request")
			return
		}
		if msgID, ok = mergedField(am.ID, fullBody.MessageID); !ok {
			writeCodedError(w, http.StatusBadRequest, "message id in payload and envelope disagree", "invalid-request")
			return
		}
		if replyTo, ok = mergedField(am.ReplyTo, fullBody.ReplyTo); !ok {
			writeCodedError(w, http.StatusBadRequest, "reply_to in payload and envelope disagree", "invalid-request")
			return
		}
		// The payload's sender is what the receiving surface prints above the body,
		// so it is held to the authenticated envelope the way the routing fields
		// are: a peer that could name another run here would be announcing itself
		// as that run in the one place a reader trusts.
		if _, ok := mergedField(am.FromRunID, fullBody.FromRunID); !ok {
			writeCodedError(w, http.StatusForbidden, "from_run_id in payload and envelope disagree", "sender-mismatch")
			return
		}
		expectsReply = expectsReply || am.ExpectsReply
	}

	// A reply to a tell names no target: the broker resolves the tell's sender
	// from the message id. Every other message needs one.
	if fullBody.ToRunID == "" && replyTo == "" {
		writeCodedError(w, http.StatusBadRequest, "missing fields", "invalid-request")
		return
	}

	// An expects_reply send without an id has nothing to wait on.
	if expectsReply && msgID == "" {
		writeCodedError(w, http.StatusBadRequest, "expects_reply requires a message id", "invalid-request")
		return
	}

	// A message with an id is admitted through the store — the ask edge an
	// expects_reply send allocates, the tell route a fire-and-forget message
	// records — so one send dance serves both. A reply takes the reply path
	// below; a message without an id is published directly.
	if msgID != "" && replyTo == "" {
		target := fullBody.ToRunID

		if !b.seam().Reachable(target) {
			writeCodedError(w, http.StatusNotFound, "to run not found", "target-unavailable")
			return
		}

		res, err := b.seam().Send(r.Context(), messaging.SendRequest{
			From:       messaging.Identity{RunID: fullBody.FromRunID, Sender: senderName},
			To:         messaging.Identity{RunID: target, Sender: target},
			MessageID:  msgID,
			Generation: fullBody.Generation,
			Body:       string(fullBody.Payload),
			NoReply:    !expectsReply,
			Legacy:     true,
		})
		if err != nil {
			writeSendError(w, err)
			return
		}
		if res.Outcome != messaging.OutcomeSent {
			writeJSONBody(w, http.StatusConflict, map[string]any{
				"error":   "message id withdrawn",
				"outcome": res.Outcome,
			})
			return
		}
		response := map[string]any{
			"queued":     true,
			"message_id": msgID,
			"outcome":    messaging.OutcomeSent,
		}
		if expectsReply {
			response["expects_reply"] = true
		}
		writeJSONBody(w, http.StatusOK, response)
		return
	}

	if replyTo != "" {
		// A reply that names the generation its edge was admitted under refuses a
		// replacement broker instead of degrading into a delivery nobody waits
		// for. A reply that names none keeps the legacy delivery fallback below.
		if fullBody.Generation != "" && fullBody.Generation != b.store.Generation() {
			writeCodedError(w, http.StatusConflict, "generation mismatch", "generation-mismatch")
			return
		}
		// The asker is the reply's destination. A live edge is completed with
		// the reply; an absent edge falls back to fire-and-forget, which only
		// this layer can do because it owns the queues. The reply carries no
		// generation, so the seam looks the edge up in the store's current
		// generation.
		replied, err := b.seam().Reply(r.Context(), messaging.ReplyRequest{
			From:          messaging.Identity{RunID: fullBody.FromRunID},
			ToRunID:       fullBody.ToRunID,
			MessageID:     replyTo,
			CorrelationID: replyTo,
			Body:          string(fullBody.Payload),
		})
		if errors.Is(err, messaging.ErrNotAskTarget) {
			writeCodedError(w, http.StatusForbidden, "not the target of this ask", "not-ask-target")
			return
		}
		if err != nil {
			// Every other failure is a client input or store-capacity class the
			// wire table already classifies: duplicate ids, capacity, expiry.
			writeSendError(w, err)
			return
		}
		outcome := replied.Outcome
		if outcome == messaging.OutcomeEdgeAbsent {
			// A reply to a tell names no target: the broker resolved the sender
			// from the message id and found no route, so there is nowhere to
			// deliver it. Report the absence instead of a failed tell.
			if fullBody.ToRunID == "" {
				writeJSONBody(w, http.StatusOK, map[string]any{
					"queued":  false,
					"outcome": messaging.OutcomeEdgeAbsent,
				})
				return
			}
			// No live edge owns this ID, so the reply degrades to a delivery
			// rather than completing an edge the store already retired. The reply
			// carries its own id — the id it answers with .reply — and its route
			// is recorded before the delivery, so the recipient's answer finds a
			// route whether or not this broker relayed the original message.
			stamped, err := messaging.ReplyBody(fullBody.Payload, replyTo)
			if err != nil {
				writeSendError(w, err)
				return
			}
			if err := b.store.RecordTellRoute(messaging.ReplyID(replyTo), fullBody.FromRunID, fullBody.ToRunID, true); err != nil {
				writeSendError(w, err)
				return
			}
			err = b.seam().Tell(r.Context(), messaging.TellRequest{
				FromRunID:     fullBody.FromRunID,
				ToRunID:       fullBody.ToRunID,
				Kind:          fullBody.Type,
				Payload:       stamped,
				CorrelationID: messaging.ReplyID(replyTo),
			})
			if err != nil {
				// The delivery failed, so the route is retracted: a retried
				// reply is admitted instead of being refused for a message
				// that was never exposed.
				b.store.DeleteTellRoute(messaging.ReplyID(replyTo))
				writeCodedError(w, http.StatusNotFound, err.Error(), "invalid-request")
				return
			}
			writeJSONBody(w, http.StatusOK, map[string]any{
				"queued":  true,
				"note":    "reply_to edge not found, delivered as fire-and-forget",
				"outcome": messaging.OutcomeSent,
			})
			return
		}
		writeJSONBody(w, http.StatusOK, map[string]any{
			"queued":     true,
			"reply_to":   replyTo,
			"message_id": replyTo,
			"outcome":    outcome,
		})
		return
	}

	// Fire-and-forget without an id: deliver to the target's control queue. A
	// tell with a message id took the store branch above, where its reply
	// route was recorded.
	err = b.seam().Tell(r.Context(), messaging.TellRequest{
		FromRunID: fullBody.FromRunID,
		ToRunID:   fullBody.ToRunID,
		Kind:      fullBody.Type,
		Payload:   fullBody.Payload,
	})
	if err != nil {
		writeCodedError(w, http.StatusNotFound, err.Error(), "target-unavailable")
		return
	}
	writeJSONBody(w, http.StatusOK, map[string]any{
		"queued":  true,
		"outcome": messaging.OutcomeSent,
	})
}

// handleWaitReply long-polls for a reply to a previously sent ask.
// The caller must have previously sent a message with expects_reply=true
// via /send. The response blocks until a matching reply arrives or
// the ask timeout expires.
func (b *Broker) handleWaitReply(w http.ResponseWriter, r *http.Request) {
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	var fullBody struct {
		RunID        string `json:"run_id"`
		Token        string `json:"token"`
		WaitingFor   string `json:"waiting_for"`
		ReturnIfBusy bool   `json:"return_if_busy"`
		Generation   string `json:"generation"`
		TimeoutMS    int64  `json:"timeout_ms"`
	}
	if err := json.Unmarshal(bodyBytes, &fullBody); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if fullBody.WaitingFor == "" {
		writeCodedError(w, http.StatusBadRequest, "missing waiting_for", "invalid-request")
		return
	}

	b.mu.RLock()
	_, ok := b.runs[fullBody.RunID]
	b.mu.RUnlock()
	if !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}

	// The server-wide WriteTimeout would expire the socket's write deadline
	// before the bounded wait completes, dropping the reply after it was
	// consumed. Extend it to cover the wait plus response margin.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(askstore.DefaultAskTimeout + 30*time.Second))

	timeout := askstore.DefaultAskTimeout
	if fullBody.TimeoutMS > 0 {
		timeout = time.Duration(fullBody.TimeoutMS) * time.Millisecond
		if timeout > messaging.MaxWait {
			timeout = messaging.MaxWait
		}
	}

	res, err := b.seam().Wait(r.Context(), messaging.WaitRequest{
		Sender:       messaging.Identity{RunID: fullBody.RunID, Sender: fullBody.RunID},
		MessageID:    fullBody.WaitingFor,
		ReturnIfBusy: fullBody.ReturnIfBusy,
		Generation:   fullBody.Generation,
		Timeout:      timeout,
	})
	if err != nil {
		if errors.Is(err, messaging.ErrGenerationMismatch) {
			writeCodedError(w, http.StatusConflict, "generation mismatch", "generation-mismatch")
			return
		}
		if r.Context().Err() != nil {
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	switch res.Outcome {
	case messaging.OutcomeReplied:
		if res.Reply == nil {
			writeCodedError(w, http.StatusNotFound, "no pending ask for this message id", "invalid-request")
			return
		}
		writeJSONBody(w, http.StatusOK, map[string]any{
			"message_id":  fullBody.WaitingFor,
			"from_run_id": res.Reply.FromRunID,
			"sender":      res.Reply.Sender,
			"kind":        res.Reply.Kind,
			"payload":     res.Reply.Payload,
			"outcome":     messaging.OutcomeReplied,
		})
	case messaging.OutcomeSent:
		writeJSONBody(w, http.StatusOK, map[string]any{"outcome": res.Outcome, "message_id": fullBody.WaitingFor})
	case messaging.OutcomeTimedOut:
		body := map[string]any{
			"timeout":    true,
			"message_id": fullBody.WaitingFor,
			"outcome":    messaging.OutcomeTimedOut,
		}
		if res.PickedUp != nil {
			body["picked_up"] = *res.PickedUp
		}
		if res.TargetStatus != "" {
			body["target_status"] = res.TargetStatus
		}
		writeJSONBody(w, http.StatusGatewayTimeout, body)
	case messaging.OutcomeWithdrawn:
		writeJSONBody(w, http.StatusOK, map[string]any{
			"cancelled":  true,
			"message_id": fullBody.WaitingFor,
			"outcome":    messaging.OutcomeWithdrawn,
		})
	case messaging.OutcomeLost:
		writeJSONBody(w, http.StatusGone, map[string]any{
			"lost":       true,
			"message_id": fullBody.WaitingFor,
			"outcome":    messaging.OutcomeLost,
		})
	case messaging.OutcomeEdgeAbsent:
		writeJSONBody(w, http.StatusNotFound, map[string]any{
			"error":   "no pending ask for this message id",
			"outcome": messaging.OutcomeEdgeAbsent,
		})
	case messaging.OutcomePossiblyPending:
		// The waiter's connection ended; nothing can be written.
	}
}

func (b *Broker) handleCancelMessage(w http.ResponseWriter, r *http.Request) {
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	var fullBody struct {
		RunID           string `json:"run_id"`
		Token           string `json:"token"`
		CancelMessageID string `json:"cancel_message_id"`
		Generation      string `json:"generation"`
	}
	if err := json.Unmarshal(bodyBytes, &fullBody); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if fullBody.CancelMessageID == "" {
		writeCodedError(w, http.StatusBadRequest, "missing cancel_message_id", "invalid-request")
		return
	}

	b.mu.RLock()
	_, ok := b.runs[fullBody.RunID]
	b.mu.RUnlock()
	if !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}

	res, err := b.seam().Withdraw(r.Context(), messaging.WithdrawRequest{
		Sender:     messaging.Identity{RunID: fullBody.RunID, Sender: fullBody.RunID},
		MessageID:  fullBody.CancelMessageID,
		Generation: fullBody.Generation,
	})
	if err != nil {
		if res.Outcome == messaging.OutcomeReplied {
			// The handoff failed, not the ask. The wire code's default
			// outcome would classify an answered ask as unsent.
			code := messaging.WireCodeFor(err)
			writeJSONBody(w, messaging.WireStatusFor(code), map[string]any{
				"error":   err.Error(),
				"code":    code,
				"outcome": res.Outcome,
				"fence":   fenceBody(res.Fence),
			})
			return
		}
		if errors.Is(err, messaging.ErrGenerationMismatch) {
			writeCodedError(w, http.StatusConflict, "generation mismatch", "generation-mismatch")
			return
		}
		if errors.Is(err, messaging.ErrFenceCapacity) {
			writeCodedError(w, http.StatusServiceUnavailable, "ask capacity exhausted", "fence-capacity")
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	switch res.Outcome {
	case messaging.OutcomeEdgeAbsent:
		writeJSONBody(w, http.StatusNotFound, map[string]any{
			"error":   "no pending ask for this message id",
			"outcome": messaging.OutcomeEdgeAbsent,
			"fence":   fenceBody(res.Fence),
		})
	default:
		// A live edge was consumed, or a reply already won the race; both
		// report the identifier as no longer pending.
		writeJSONBody(w, http.StatusOK, map[string]any{
			"cancelled":  true,
			"message_id": fullBody.CancelMessageID,
			"outcome":    res.Outcome,
			"fence":      fenceBody(res.Fence),
		})
	}
}

// handleSessions returns a list of all registered runs and their metadata.
// The generation and the messaging protocol marker let a shared client
// negotiate the local ask protocol before it sends anything. The peer list
// comes from the installed messenger, so a host that reaches peers the broker
// does not own lists them here too; a listing that messenger could not finish
// carries peers_error beside whatever it did return, so a partial list never
// reads as a complete one.
func (b *Broker) handleSessions(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	if query.Get("preflight") == "1" {
		writeJSONBody(w, http.StatusOK, map[string]any{"generation": b.store.Generation(), "messaging_protocol": messaging.ProtocolVersion})
		return
	}
	peers, listingErr := b.seam().Peers(r.Context(), messaging.PeersRequest{
		Target:     query.Get("target"),
		Generation: b.store.Generation(),
	})

	sessions := make([]SessionInfo, 0, len(peers.Peers))
	unreadable := 0
	for _, peer := range peers.Peers {
		// Every run arrives as an encoded session record: the local messenger
		// encodes its own snapshot, so this single listing needs no second
		// snapshot to prefer local records over remote ones.
		info := SessionInfo{RunID: peer.RunID}
		if len(peer.Session) > 0 {
			if err := json.Unmarshal(peer.Session, &info); err != nil {
				unreadable++
				continue
			}
		}
		if info.RunID == "" {
			info.RunID = peer.RunID
		}
		sessions = append(sessions, info)
	}

	body := map[string]any{
		"sessions":           sessions,
		"generation":         peers.Generation,
		"messaging_protocol": messaging.ProtocolVersion,
	}
	if peers.Conversations != nil {
		body["conversations"] = peers.Conversations
		if r.Header.Get(messaging.HeaderBranchListing) == "1" {
			stamps := make(map[string]int64)
			for _, p := range peers.Peers {
				if p.Source != nil && p.Source.LastMessageAt > 0 {
					stamps[p.RunID] = p.Source.LastMessageAt
				}
			}
			body["last_message_times"] = stamps
			if len(peers.BranchGroups) > 0 {
				body["branch_groups"] = peers.BranchGroups
			}
		}
	}
	if listingErr != nil || unreadable > 0 {
		body["peers_error"] = incompletePeerListing(unreadable)
	}
	writeJSONBody(w, http.StatusOK, body)
}

// incompletePeerListing is the reason a peer listing the broker could not
// complete carries on the wire. It names no detail of the failure: a seam's
// error can carry an absolute path or a remote endpoint, and the reason
// reaches every authenticated run and, through a client's tool result, a
// model's context.
func incompletePeerListing(unreadable int) string {
	if unreadable == 0 {
		return messaging.IncompletePeerListing
	}
	return fmt.Sprintf("%s: %d session records unreadable", messaging.IncompletePeerListing, unreadable)
}

// --- parent link ---

// authenticateParentLink verifies a parent-link request and returns the
// presented token and enrollment node label in one lookup. A broker with
// neither a static parent-link credential nor an installed verifier serves no
// parent routes.
func (b *Broker) authenticateParentLink(r *http.Request) (presented, nodeLabel string, ok bool) {
	b.mu.RLock()
	link := b.parentLink
	token := b.parentLinkToken
	nodeAuth := b.nodeAuth
	verify := b.parentLinkVerify
	b.mu.RUnlock()
	if link == nil {
		return "", "", false
	}
	presented = bearerToken(r)
	if presented == "" {
		return "", "", false
	}
	if nodeAuth != nil {
		if label, matched := nodeAuth(presented); matched {
			return presented, label, true
		}
	}
	if token != "" && subtle.ConstantTimeCompare([]byte(presented), []byte(token)) == 1 {
		return presented, "", true
	}
	if verify != nil && verify(presented) {
		return presented, "", true
	}
	return "", "", false
}

// parentLinkAuthorized reports whether a parent-link request may act.
func (b *Broker) parentLinkAuthorized(r *http.Request) bool {
	_, _, ok := b.authenticateParentLink(r)
	return ok
}

// handleParentRegister replaces a branch's runs and descendant summaries.
func (b *Broker) handleParentRegister(w http.ResponseWriter, r *http.Request) {
	link, _ := b.parentSeam()
	if link == nil {
		writeCodedError(w, http.StatusNotFound, "this broker has no parent link", "unsupported-operation")
		return
	}
	presented, nodeLabel, ok := b.authenticateParentLink(r)
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	const maxBody = 1 << 20 // 1 MiB
	bodyBytes, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if len(bodyBytes) > maxBody {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return
	}
	var body messaging.DescendantRegistration
	if err := json.Unmarshal(bodyBytes, &body); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if body.ChildID == "" || body.Endpoint == "" || body.Generation == "" {
		writeCodedError(w, http.StatusBadRequest, "child_id, endpoint and generation are required", "invalid-request")
		return
	}
	body.NodeID = enrollmentID(presented)
	body.Node = nodeLabel
	// The guard, the register and the apply of one registration run as one
	// critical section, so a concurrent registration cannot slip a retirement
	// between this guard's read and this register, nor between this register
	// and the records it applies.
	b.parentRegisterMu.Lock()
	defer b.parentRegisterMu.Unlock()
	for _, claim := range body.Runs {
		switch {
		case claim.RunID == "":
			writeCodedError(w, http.StatusBadRequest, "every claimed run needs a run_id", "invalid-request")
			return
		case reservedRunID(claim.RunID):
			writeCodedError(w, http.StatusBadRequest, "a claimed run_id is reserved", "invalid-request")
			return
		case claim.SummaryOnly && claim.Token != "":
			writeCodedError(w, http.StatusBadRequest, "summary-only claim cannot carry a token", "invalid-request")
			return
		case strings.Contains(claim.RunID, "@"):
			// A run ID carrying "@" reads as a branch-namespaced key, so a child
			// claiming one could forge another branch's supervisor identity.
			writeCodedError(w, http.StatusBadRequest, "a claimed run id cannot contain \"@\"", "invalid-request")
			return
		case b.GetRun(link.Key(body.ChildID, claim.RunID)) != nil && !link.Owns(link.Key(body.ChildID, claim.RunID)):
			// A record this broker minted itself under a claim key is not a child's
			// to take: the claim is refused whole so the record keeps its credential.
			writeCodedError(w, http.StatusConflict, "run already registered", "invalid-request")
			return
		}
	}
	claim, err := link.Register(body)
	if err != nil {
		writeCodedError(w, http.StatusConflict, err.Error(), "invalid-request")
		return
	}
	// Publish once after the whole registration lands, never on an idle refresh.
	changed := len(claim.Retired) > 0 || len(claim.Adopted) > 0
	for _, runID := range claim.Retired {
		b.DeleteRun(runID)
	}
	adopted := make(map[string]struct{}, len(claim.Adopted))
	for _, key := range claim.Adopted {
		adopted[key] = struct{}{}
	}
	for _, run := range claim.Runs {
		_, isNew := adopted[run.Key]
		run.BranchID, run.NodeID, run.Generation = body.ChildID, body.NodeID, body.Generation
		run.Node = body.Node
		if b.ownRun(run, isNew) {
			changed = true
		}
	}
	if changed {
		b.runSetChanged()
	}
	runKeys := make(map[string]string, len(claim.Runs))
	for _, run := range claim.Runs {
		if run.Key == run.RunID {
			continue
		}
		// The branch names the run the way this broker addresses it, so its own
		// upward operations authenticate as the run it registered.
		runKeys[run.RunID] = run.Key
	}
	response := map[string]any{
		"generation":         b.store.Generation(),
		"messaging_protocol": messaging.ProtocolVersion,
	}
	if len(runKeys) > 0 {
		response["run_keys"] = runKeys
	}
	writeJSONBody(w, http.StatusOK, response)
}

// handleParentDeregister retires one child broker's claim and the run records
// it owned, so a closed branch stops being a routing target. The branch sends
// the view of its registration its parent last accepted, and the retirement
// applies only while the registration still matches it: a same-identity
// replacement that re-registered while the deregistration was in flight keeps
// its claims and records.
func (b *Broker) handleParentDeregister(w http.ResponseWriter, r *http.Request) {
	link, _ := b.parentSeam()
	if link == nil {
		writeCodedError(w, http.StatusNotFound, "this broker has no parent link", "unsupported-operation")
		return
	}
	if !b.parentLinkAuthorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	const maxBody = 1 << 20 // 1 MiB
	bodyBytes, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if len(bodyBytes) > maxBody {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return
	}
	var body messaging.DescendantRegistration
	if err := json.Unmarshal(bodyBytes, &body); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if body.ChildID == "" {
		writeCodedError(w, http.StatusBadRequest, "child_id is required", "invalid-request")
		return
	}
	// The retirement runs under the registration critical section: retiring the
	// link's ownership between a concurrent registration's register and its
	// apply would leave that apply recreating records the link no longer owns,
	// and the next claim of those keys would be refused for good. A stale view
	// is still refused whole: the matching refusal below runs under this mutex
	// too, so a replacement that registered first keeps its claims and records.
	b.parentRegisterMu.Lock()
	defer b.parentRegisterMu.Unlock()
	body.NodeID = enrollmentID(bearerToken(r))
	retired, err := link.Deregister(body.ChildID, body)
	switch {
	case errors.Is(err, messaging.ErrGenerationMismatch):
		// The deregistration describes a registration this broker no longer
		// holds: a same-identity replacement registered while it was in flight,
		// and the replacement's claims and run records stay.
		writeCodedError(w, http.StatusConflict, err.Error(), "generation-mismatch")
		return
	case err != nil:
		writeCodedError(w, http.StatusNotFound, err.Error(), "target-unavailable")
		return
	}
	// Each retirement deletes the record only while the record still
	// authenticates with the credential its claim was registered with, so a
	// record a restarted run rotated is left to its owner.
	for runID, token := range retired {
		b.DeleteRunIfToken(runID, token)
	}
	if len(retired) > 0 {
		b.runSetChanged()
	}
	writeJSONBody(w, http.StatusOK, map[string]any{
		"deregistered": true,
		"runs":         len(retired),
	})
}

// handleRelay publishes an ancestor's ask into the queue of the run that owns
// it. It allocates no edge: the ancestor's ask store owns the one edge the
// cross-branch ask has, and this is the hop that carries the ask into the next
// queue. The reply route is recorded before the ask is exposed, so a consumer
// can never answer an ask whose route is not bound yet.
func (b *Broker) handleRelay(w http.ResponseWriter, r *http.Request) {
	link, _ := b.parentSeam()
	if link == nil {
		writeCodedError(w, http.StatusNotFound, "this broker has no parent link", "unsupported-operation")
		return
	}
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	var body struct {
		RunID          string          `json:"run_id"`
		Token          string          `json:"token"`
		FromRunID      string          `json:"from_run_id"`
		FromSender     string          `json:"from_sender"`
		ToRunID        string          `json:"to_run_id"`
		Type           string          `json:"type"`
		Payload        json.RawMessage `json:"payload"`
		MessageID      string          `json:"message_id"`
		Generation     string          `json:"generation"`
		EdgeGeneration string          `json:"edge_generation"`
		ExpectsReply   bool            `json:"expects_reply"`
	}
	if err := json.Unmarshal(bodyBytes, &body); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if authenticatedCaller(r) != body.ToRunID {
		writeCodedError(w, http.StatusForbidden, "relay target does not match the authenticated run", "not-ask-target")
		return
	}
	if body.FromRunID == "" || body.ToRunID == "" || body.Type == "" || body.MessageID == "" {
		writeCodedError(w, http.StatusBadRequest, "missing fields", "invalid-request")
		return
	}
	// A relay names the generation this broker pinned when it registered. A
	// different generation means the relay would land in a replacement broker, so
	// it is refused instead of replayed.
	if body.Generation != b.store.Generation() {
		writeCodedError(w, http.StatusConflict, "generation mismatch", "generation-mismatch")
		return
	}
	if body.ExpectsReply {
		if err := link.RecordRelay(messaging.RelayRoute{
			MessageID:      body.MessageID,
			AskerRunID:     body.FromRunID,
			EdgeGeneration: body.EdgeGeneration,
		}); err != nil {
			writeCodedError(w, http.StatusConflict, err.Error(), "invalid-request")
			return
		}
	} else if err := b.store.RecordTellRoute(body.MessageID, body.FromRunID, body.ToRunID, true); err != nil {
		// A relayed tell records the reply route before the message is exposed,
		// so a consumer can never answer a message whose route is not bound
		// yet. A refused route refuses the relay: the ancestor's sender then
		// sees not-sent instead of an answerable tell that cannot be answered.
		writeSendError(w, err)
		return
	}
	// The branch that owns the asker is the one that knows its display name,
	// so the relay carries the name it resolved; the receiving branch cannot
	// resolve a foreign run ID, and both branches compose through the same
	// sendTo path so they cannot diverge.
	sender := body.FromSender
	if sender == "" {
		sender = b.DisplayName(body.FromRunID)
	}
	if err := b.sendToAs(body.FromRunID, body.ToRunID, body.Type, body.Payload, body.MessageID, sender); err != nil {
		// The delivery failed, so the route is retracted: a retried relay is
		// admitted instead of being refused for a message that was never
		// exposed.
		b.store.DeleteTellRoute(body.MessageID)
		writeSendError(w, err)
		return
	}
	writeJSONBody(w, http.StatusOK, map[string]any{
		"queued":  true,
		"outcome": messaging.OutcomeSent,
	})
}

// renameRequest is the wire body /rename and /session_name share. withAuth
// authenticates the request from the run_id and token this body carries, so
// the run the body names is always the run that authenticated.
type renameRequest struct {
	RunID     string `json:"run_id"`
	Token     string `json:"token"`
	Name      string `json:"name"`
	SessionID string `json:"session_id"`
	// Default marks a name the harness chose, not a person: another run's
	// holding it makes the name unique with the run's tail instead of
	// refusing it. /rename only; /session_name ignores it.
	Default bool `json:"default"`
}

// decodeRenameCaller reads the shared body and returns it with the caller
// withAuth authenticated. It reports false after writing the error response
// for an unreadable or malformed body.
func decodeRenameCaller(w http.ResponseWriter, r *http.Request) (renameRequest, string, bool) {
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		writeCodedError(w, http.StatusBadRequest, "request body is unreadable", "invalid-request")
		return renameRequest{}, "", false
	}
	var body renameRequest
	if err := json.Unmarshal(bodyBytes, &body); err != nil {
		// /rename and /session_name share this decoder, so the error cannot name
		// an endpoint — and valid JSON with a wrongly typed field fails here too.
		writeCodedError(w, http.StatusBadRequest, "request body has invalid fields", "invalid-request")
		return renameRequest{}, "", false
	}
	return body, authenticatedCaller(r), true
}

// handleRename renames one run's display name. It rejects a malformed request
// and a body whose run_id is not the run withAuth authenticated, then delegates
// the decision: with a handler installed the supervisor's SessionRename decides
// every row; without one the broker can only rename the authenticated caller's
// own record.
func (b *Broker) handleRename(w http.ResponseWriter, r *http.Request) {
	body, caller, ok := decodeRenameCaller(w, r)
	if !ok {
		return
	}
	if body.RunID == "" {
		writeCodedError(w, http.StatusBadRequest, "run_id is required", "invalid-request")
		return
	}
	if body.Name == "" {
		writeCodedError(w, http.StatusBadRequest, "name is required", "invalid-request")
		return
	}

	// Replacing this block would let a caller act as another run: the body
	// only repeats who authenticated, and it must agree.
	if body.RunID != caller {
		writeCodedError(w, http.StatusForbidden, "run_id does not match this run", "not-permitted")
		return
	}

	handler := b.renameAuthority()
	if handler == nil {
		// Broker-only fallback: the authority is the broker's own registry, so
		// this path can never grant more than the caller's own record. The name
		// rule is the same one the handler applies.
		if !messaging.ValidSessionName(body.Name) {
			writeCodedError(w, http.StatusBadRequest, messaging.SessionNameRuleMessage(body.Name), "invalid-name")
			return
		}
		previous := b.DisplayName(caller)
		var err error
		if body.Default {
			_, err = b.RenameRunDefault(caller, body.Name)
		} else {
			err = b.RenameRun(caller, body.Name)
		}
		if err != nil {
			writeRenameError(w, err)
			return
		}
		writeJSONBody(w, http.StatusOK, map[string]any{
			"run_id":         caller,
			"label":          b.DisplayName(caller),
			"previous_label": previous,
		})
		return
	}

	result, err := handler(caller, body.SessionID, body.Name, body.Default)
	if err != nil {
		writeRenameError(w, err)
		return
	}
	writeJSONBody(w, http.StatusOK, map[string]any{
		"run_id":         result.RunID,
		"label":          result.Label,
		"previous_label": result.PreviousLabel,
	})
}

// handleWorkingOn publishes, replaces, or clears the authenticated caller's
// working-on blurb. A blurb is the one field a run publishes only about
// itself, so there is no session id and no authority: the run the body names
// must be the run that authenticated, and the broker's own record is the whole
// write path.
func (b *Broker) handleWorkingOn(w http.ResponseWriter, r *http.Request) {
	var body struct {
		RunID     string `json:"run_id"`
		Token     string `json:"token"`
		WorkingOn string `json:"working_on"`
	}
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil || json.Unmarshal(bodyBytes, &body) != nil {
		writeCodedError(w, http.StatusBadRequest, "request body has invalid fields", "invalid-request")
		return
	}
	if body.RunID == "" {
		writeCodedError(w, http.StatusBadRequest, "run_id is required", "invalid-request")
		return
	}
	// Replacing this check would let a caller write another run's blurb: the
	// body only repeats who authenticated, and it must agree.
	if body.RunID != authenticatedCaller(r) {
		writeCodedError(w, http.StatusForbidden, "run_id does not match this run", "not-permitted")
		return
	}
	result, err := b.SetWorkingOn(body.RunID, body.WorkingOn)
	if err != nil {
		switch {
		case errors.Is(err, ErrRunUnknown):
			writeCodedError(w, http.StatusNotFound, err.Error(), "target-unavailable")
		case errors.Is(err, ErrRunForeignBranch):
			writeCodedError(w, http.StatusForbidden, err.Error(), "not-permitted")
		default:
			writeCodedError(w, http.StatusBadRequest, err.Error(), "invalid-working-on")
		}
		return
	}
	writeJSONBody(w, http.StatusOK, map[string]any{
		"run_id":                result.RunID,
		"working_on":            result.WorkingOn,
		"working_on_updated_at": result.UpdatedAt,
	})
}

// writeRenameError answers a refused rename with the wire code its tool code
// names, so the broker-only fallback and the supervisor's authority classify
// the same refusal one way. An error with no tool code is a generic refusal.
func writeRenameError(w http.ResponseWriter, err error) {
	type toolCoder interface{ ToolCode() string }
	var coded toolCoder
	switch {
	case errors.Is(err, ErrRunUnknown):
		writeCodedError(w, http.StatusNotFound, err.Error(), "target-unavailable")
	case errors.Is(err, ErrRunForeignBranch):
		writeCodedError(w, http.StatusForbidden, err.Error(), "not-permitted")
	case errors.As(err, &coded) && coded.ToolCode() == "not_permitted":
		writeCodedError(w, http.StatusForbidden, err.Error(), "not-permitted")
	case errors.As(err, &coded) && coded.ToolCode() == "invalid_name":
		writeCodedError(w, http.StatusBadRequest, err.Error(), "invalid-name")
	case errors.As(err, &coded) && coded.ToolCode() == "unknown_target":
		writeCodedError(w, http.StatusNotFound, err.Error(), "unknown-target")
	case errors.As(err, &coded) && coded.ToolCode() == "ambiguous_name":
		writeCodedError(w, http.StatusConflict, err.Error(), "ambiguous-name")
	default:
		writeCodedError(w, http.StatusBadRequest, err.Error(), "invalid-request")
	}
}

// handleLastMessage reports any known run's recorded last turn, this broker's
// or its parent's. The target is not required to be the authenticated caller:
// this read is universally visible and side-effect free.
func (b *Broker) handleLastMessage(w http.ResponseWriter, r *http.Request) {
	target := r.URL.Query().Get("target")
	if target == "" {
		writeCodedError(w, http.StatusBadRequest, "target is required", "invalid-request")
		return
	}
	// The seam answers a run this broker holds from its own record, a tombstone
	// included (history, not participation; the reap is what ends this read), and
	// asks the parent for one it does not.
	ctx, cancel := context.WithTimeout(r.Context(), b.lastReadTimeout)
	defer cancel()
	record, err := b.seam().Last(ctx, target)
	switch {
	case errors.Is(err, messaging.ErrTargetUnavailable):
		writeCodedError(w, http.StatusNotFound, "run not found: "+target, "target-unavailable")
		return
	case err != nil:
		// The reason names no parent address or dial error: a client's tool result
		// carries it to a model.
		writeJSONBody(w, http.StatusBadGateway, map[string]any{"error": messaging.ErrRemoteReadFailed.Error()})
		return
	}
	writeJSONBody(w, http.StatusOK, map[string]any{
		"run_id":                 record.RunID,
		"label":                  record.Label,
		"has_record":             record.HasRecord,
		"final_output":           record.Text,
		"stop_reason":            record.StopReason,
		"final_output_truncated": record.Truncated,
		"at":                     record.At,
	})
}

// sessions returns a snapshot of the registered runs.
func (b *Broker) sessions() []SessionInfo {
	// Read the ask-store generation before taking b.mu/st.Mu so we never
	// invert the askstore.Store.mu -> b.mu -> st.Mu lock order.
	generation := b.store.Generation()

	b.mu.RLock()
	defer b.mu.RUnlock()

	seam := b.parentLink
	sessions := make([]SessionInfo, 0, len(b.runs))
	for _, st := range b.runs {
		// A descendant record is only a view of a registered child branch's
		// run. Once the branch no longer owns its key — including the window
		// between deregistration and record deletion — the row is gone.
		if st.descendant && seam != nil && !seam.Owns(st.RunID) {
			continue
		}
		st.Mu.Lock()
		if st.peerUnavailableLocked(time.Now()) != "" {
			st.Mu.Unlock()
			continue
		}
		var info SessionInfo
		if st.Info != nil {
			info = *st.Info
		}
		info.RunID = st.RunID
		info.Label = st.labelLocked()
		info.LastSeen = st.LastSeen.Unix()
		info.source = b.conversationSourceLocked(st, info, generation)
		st.Mu.Unlock()
		sessions = append(sessions, info)
	}
	return sessions
}

// runStateFor reports runID's record and the credential it authenticates with,
// both read under one lock. A replacement branch claim rotates the credential, so
// a reader that dropped the broker mutex between the lookup and the comparison
// would race the refresh and could authenticate against a credential that is
// already gone.
func (b *Broker) runStateFor(runID string) (*RunState, string, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	st, ok := b.runs[runID]
	if !ok {
		return nil, "", false
	}
	return st, st.Token, true
}

// runToken reports the credential this broker authenticates runID with.
func (b *Broker) runToken(runID string) (string, bool) {
	_, token, ok := b.runStateFor(runID)
	return token, ok
}

// summaryClaimID hides a namespaced key behind a branch-local ID. Use the
// same mapping for the run and every reference to it as a parent.
func summaryClaimID(key string) string {
	sum := sha256.Sum256([]byte(key))
	return fmt.Sprintf("desc:%x", sum[:16])
}

// activityClaimLocked selects the fields whose changes need immediate
// publication. LastSeen advances on idle heartbeats and rides the next refresh.
// The caller holds b.mu and st.Mu.
func (st *RunState) activityClaimLocked() messaging.RunClaim {
	claim := messaging.RunClaim{
		Label: st.labelLocked(), Kind: st.kindLocked(), SummaryOnly: st.summaryOnly,
		HarnessNamed: st.HarnessName != "" || st.claimedHarnessName,
	}
	if info := st.Info; info != nil {
		claim.WorkingOn, claim.WorkingOnAt = info.WorkingOn, info.WorkingOnAt
		claim.Backend, claim.Model = info.Backend, info.Model
		claim.Repo = info.Repo
		claim.Dir, claim.SessionID = info.Dir, info.SessionID
		claim.ParentRunID, claim.ParentLocal = info.ParentRunID, info.ParentLocal
		claim.Status, claim.PendingPermission = info.Status, info.PendingPermission
		claim.ActivityAt = info.ActivityAt
	}
	return claim
}

// ParentRunClaims publishes credentials only for this broker's own runs.
// A live adopted record contributes a tokenless summary instead.
func (b *Broker) ParentRunClaims() []messaging.RunClaim {
	b.mu.RLock()
	defer b.mu.RUnlock()
	now := time.Now()
	claims := make([]messaging.RunClaim, 0, len(b.runs))
	for runID, st := range b.runs {
		// Ignore retired descendants in the window before record deletion,
		// and never publish a credential while a branch owns the key.
		if seam := b.parentLink; seam != nil && seam.Owns(runID) != st.descendant {
			continue
		}
		st.Mu.Lock()
		if st.peerUnavailableLocked(now) != "" || (st.descendant && st.kindLocked() == "infrastructure") {
			st.Mu.Unlock()
			continue
		}
		claim := st.activityClaimLocked()
		claim.LastSeen = st.LastSeen.Unix()
		if st.descendant {
			claim.RunID = summaryClaimID(runID)
			claim.SummaryOnly = true
		} else {
			claim.RunID, claim.Token = runID, st.Token
			if st.LastMessage != nil {
				claim.LastMessageAt = st.LastMessage.At
			}
		}
		st.Mu.Unlock()
		if parent := b.runs[claim.ParentRunID]; parent != nil {
			claim.ParentLocal = true
			if parent.descendant {
				claim.ParentRunID = summaryClaimID(claim.ParentRunID)
			}
		}
		claims = append(claims, claim)
	}
	return claims
}

func (b *Broker) ingest(w http.ResponseWriter, runID string, fn func(*RunState)) {
	b.mu.Lock()
	st, ok := b.runs[runID]
	b.mu.Unlock()
	if !ok {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	st.Mu.Lock()
	fn(st)
	st.LastSeen = time.Now()
	st.Mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]bool{"ok": true})
}

// PollAgentMessages polls the broker for agent_message control messages destined
// to the given runID every 2 seconds. Each received message is wrapped with
// channelwrap and passed to onMessage. The goroutine exits when ctx is done.
func (b *Broker) PollAgentMessages(ctx context.Context, runID string, onMessage func(wrappedContent string)) {
	if st := b.GetRun(runID); st != nil {
		st.Mu.Lock()
		st.inboxConsumers++
		st.Mu.Unlock()
		defer func() { st.Mu.Lock(); st.inboxConsumers--; st.Mu.Unlock() }()
	}
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		b.pollAgentMessagesOnce(runID, onMessage)
	}
}

// pollAgentMessagesOnce tells runID's queued agent messages to onMessage and
// leaves every other control message queued for the consumers that act on it.
func (b *Broker) pollAgentMessagesOnce(runID string, onMessage func(wrappedContent string)) {
	st := b.GetRun(runID)
	if st == nil {
		return
	}
	st.Mu.Lock()
	agent, other := partitionDrained(st.ControlQueue, true, 0)
	msgs := make([]ControlMessage, 0, len(agent))
	for _, msg := range agent {
		msgs = append(msgs, *msg)
	}
	st.ControlQueue = other
	st.pollDeliveries += len(msgs)
	st.Mu.Unlock()
	defer func() {
		st.Mu.Lock()
		st.pollDeliveries -= len(msgs)
		st.Mu.Unlock()
	}()
	for _, msg := range msgs {
		var payload struct {
			Message string `json:"message"`
		}
		if err := json.Unmarshal(msg.Payload, &payload); err != nil || payload.Message == "" {
			continue
		}

		// Include from_run_id in the channel metadata so the
		// receiving agent knows which run sent the message.
		meta := map[string]string{"from_run_id": msg.FromRunID}
		if msg.FromRunID != "" {
			meta["from_run_id"] = msg.FromRunID
		}
		wrapped := channelwrap.ChannelWrap(payload.Message, channelwrap.AgentName("agent"), meta)
		msg.markPickedUp()
		onMessage(wrapped)
	}
}

// DrainAgentMessages returns and clears at most limit agent_message control
// messages queued for runID (asks / sends from peers). A non-positive limit
// drains every agent message. Other control messages, and the agent messages a
// limit leaves behind, stay queued in their original order.
func (b *Broker) DrainAgentMessages(runID string, limit int) ([]ControlMessage, error) {
	st := b.GetRun(runID)
	if st == nil {
		return nil, fmt.Errorf("run not found: %s", runID)
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()
	agent, rest := partitionDrained(st.ControlQueue, true, limit)
	st.ControlQueue = rest
	out := make([]ControlMessage, 0, len(agent))
	for _, msg := range agent {
		msg.markPickedUp()
		out = append(out, *msg)
	}
	return out, nil
}

func (msg *ControlMessage) markPickedUp() {
	if msg.pickedUp != nil {
		msg.pickedUp.Store(true)
	}
}

// partitionDrained splits a control queue into the entries a consumer drains
// and the entries that stay queued in their original order. agentOnly limits
// the drain to agent messages; a non-positive limit drains every eligible
// entry.
func partitionDrained(queue []*ControlMessage, agentOnly bool, limit int) (drained, queued []*ControlMessage) {
	for _, msg := range queue {
		if (!agentOnly || msg.Type == "agent_message") && (limit <= 0 || len(drained) < limit) {
			drained = append(drained, msg)
			continue
		}
		queued = append(queued, msg)
	}
	return drained, queued
}

func bearerToken(r *http.Request) string {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	return strings.TrimSpace(token)
}

func isLoopbackRemoteAddr(remoteAddr string) bool {
	if ap, err := netip.ParseAddrPort(remoteAddr); err == nil {
		return ap.Addr().Unmap().IsLoopback()
	}
	if ip, err := netip.ParseAddr(remoteAddr); err == nil {
		return ip.Unmap().IsLoopback()
	}
	return false
}

// enrollmentID binds a node to its issued credential, not its editable name.
func enrollmentID(credential string) string {
	return fmt.Sprintf("node:%x", sha256.Sum256([]byte("avenor/node/v1\x00"+credential)))
}

func (st *RunState) matchesNativeLocked(backend, session string) bool {
	return st.Info != nil && st.Info.Backend == backend && st.Info.SessionID == session
}

func (st *RunState) kindLocked() string {
	if st.conversationKind != "" {
		return st.conversationKind
	}
	if st.RunID == messaging.SupervisorRunID || st.RunID == messaging.OperatorRunID {
		return "infrastructure"
	}
	if st.peer || (!st.descendant && st.owner == "") {
		return "native"
	}
	return "child"
}

// BindNativeSession publishes the owner-confirmed native identity even when
// the harness has no activity stream.
func (b *Broker) BindNativeSession(runID, backend, session string) {
	generation := b.store.Generation()
	b.mu.RLock()
	st := b.runs[runID]
	if st == nil || !b.ownsRecord(st) {
		b.mu.RUnlock()
		return
	}
	st.Mu.Lock()
	old := b.groupSourceLocked(st, generation)
	st.conversationKind = "native"
	st.updateSessionInfoLocked(&SessionInfo{Backend: backend, SessionID: session})
	if current := b.groupSourceLocked(st, generation); old != nil && current != nil && old.ConversationID != current.ConversationID {
		b.groups.mu.Lock()
		b.groups.migrateLocked(old.ConversationID, current.ConversationID)
		b.groups.mu.Unlock()
	}
	st.Mu.Unlock()
	b.mu.RUnlock()
	b.runSetChanged()
}

// RunActivity is a run's published roster activity: the fields a run's owner
// reports about what it is doing right now. SetRunActivity and RecordHeartbeat
// are its two writers, both routed through setRunActivityLocked.
type RunActivity struct {
	Backend           string
	Dir               string
	Repo              string `json:"repo,omitempty"`
	SessionID         string
	ParentRunID       string
	Status            string
	PendingPermission bool
	ParentLocal       bool
}

func setRunActivityLocked(st *RunState, activity RunActivity) bool {
	if st.Info == nil {
		st.Info = &SessionInfo{RunID: st.RunID}
	}
	previousStatus, previousPending := st.Info.Status, st.Info.PendingPermission
	changed := st.Info.Backend != activity.Backend ||
		st.Info.Dir != activity.Dir || st.Info.Repo != activity.Repo ||
		st.Info.SessionID != activity.SessionID ||
		st.Info.ParentRunID != activity.ParentRunID ||
		st.Info.Status != activity.Status ||
		st.Info.PendingPermission != activity.PendingPermission ||
		st.Info.ParentLocal != activity.ParentLocal
	st.Info.Backend = activity.Backend
	st.Info.Dir = activity.Dir
	st.Info.Repo = activity.Repo
	st.Info.SessionID = activity.SessionID
	st.Info.ParentRunID = activity.ParentRunID
	st.Info.Status = activity.Status
	st.Info.PendingPermission = activity.PendingPermission
	st.Info.ParentLocal = activity.ParentLocal
	if st.Info.Status != previousStatus || st.Info.PendingPermission != previousPending {
		st.Info.ActivityAt = time.Now().Unix()
	}
	return changed
}

// SetRunActivity replaces the activity fields of runID when token authenticates
// that run, and notifies the run observer when the record actually changed.
func (b *Broker) SetRunActivity(runID, token string, activity RunActivity) bool {
	b.mu.RLock()
	st := b.runs[runID]
	if st == nil || token == "" || subtle.ConstantTimeCompare([]byte(token), []byte(st.Token)) != 1 {
		b.mu.RUnlock()
		return false
	}
	st.Mu.Lock()
	st.conversationKind = "child"
	changed := setRunActivityLocked(st, activity)
	st.Mu.Unlock()
	b.mu.RUnlock()
	if changed {
		b.runSetChanged()
	}
	return true
}

// RecordHeartbeat renews runID's peer lease and records activity when it is
// non-nil. It reports the HTTP outcome for the /heartbeat handler: 200 ok,
// 401 bad credential, 403 for a supervised or adopted run (empty code) or a
// native session mismatch ("registration-mismatch"), 410 peer-gone.
func (b *Broker) RecordHeartbeat(runID, token string, activity *RunActivity) (status int, peerCode string) {
	b.mu.RLock()
	st := b.runs[runID]
	if st == nil || token == "" || subtle.ConstantTimeCompare([]byte(token), []byte(st.Token)) != 1 {
		b.mu.RUnlock()
		return http.StatusUnauthorized, ""
	}
	// A supervised child's activity is its supervisor's to publish, and an
	// adopted descendant's is its branch's. A peer this broker minted for a
	// native conversation is the conversation's own to report.
	if activity != nil && ((st.owner != "" && !st.peer) || st.descendant) {
		b.mu.RUnlock()
		return http.StatusForbidden, ""
	}
	st.Mu.Lock()
	if code := st.peerUnavailableLocked(time.Now()); code != "" {
		st.Mu.Unlock()
		b.mu.RUnlock()
		return http.StatusGone, code
	}
	if activity != nil && st.peer && st.Info != nil && st.Info.SessionID != "" && !st.matchesNativeLocked(activity.Backend, activity.SessionID) {
		st.Mu.Unlock()
		b.mu.RUnlock()
		return http.StatusForbidden, "registration-mismatch"
	}
	st.LastSeen = time.Now()
	st.renewPeerLeaseLocked(time.Now())
	changed := false
	if activity != nil {
		changed = setRunActivityLocked(st, *activity)
	}
	st.Mu.Unlock()
	b.mu.RUnlock()
	if changed {
		b.runSetChanged()
	}
	return http.StatusOK, ""
}

// UpdateSessionInfo patches the metadata for a registered run field by field:
// every non-empty incoming field wins, an empty field never clears, and RunID
// is always stamped. Label is deliberately not patchable: it
// is owned by CreateRun/EnsureRun/RenameRun, so a later metadata write can
// never undo a rename. The harness-supplied name is a separate field for the
// same reason and is only reachable through SetHarnessName.
func (b *Broker) UpdateSessionInfo(runID string, info *SessionInfo) {
	st := b.GetRun(runID)
	if st == nil {
		return
	}
	st.updateSessionInfo(info)
}

// UpdateSessionInfoIfToken patches only the generation the caller owns.
func (b *Broker) UpdateSessionInfoIfToken(runID, token string, info *SessionInfo) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if st := b.runs[runID]; token != "" && st != nil && subtle.ConstantTimeCompare([]byte(token), []byte(st.Token)) == 1 {
		st.updateSessionInfo(info)
	}
}

func (st *RunState) updateSessionInfo(info *SessionInfo) {
	st.Mu.Lock()
	defer st.Mu.Unlock()
	st.updateSessionInfoLocked(info)
}

func (st *RunState) updateSessionInfoLocked(info *SessionInfo) {
	if st.Info == nil {
		st.Info = &SessionInfo{}
	}
	if info != nil {
		if info.Kind != "" {
			st.Info.Kind = info.Kind
		}
		if info.Backend != "" {
			st.Info.Backend = info.Backend
		}
		if info.Model != "" {
			st.Info.Model = info.Model
		}
		if info.Repo != "" {
			st.Info.Repo = info.Repo
		}
		if info.Dir != "" {
			st.Info.Dir = info.Dir
		}
		if info.SessionID != "" {
			st.Info.SessionID = info.SessionID
		}
		if info.Status != "" {
			st.Info.Status = info.Status
		}
	}
	st.Info.RunID = st.RunID
}

// handleSessionName records a run's harness-supplied session name. The caller
// names itself by construction: withAuth authenticates the request from the
// same run_id field this body carries, so the credential and the named run
// always agree, and a run naming another run cannot authenticate at all.
// An empty name clears the harness name so the run falls back to its model-set
// name.
func (b *Broker) handleSessionName(w http.ResponseWriter, r *http.Request) {
	body, caller, ok := decodeRenameCaller(w, r)
	if !ok {
		return
	}
	if body.RunID != caller {
		writeCodedError(w, http.StatusForbidden, "run_id does not match this run", "not-permitted")
		return
	}
	if body.Name != "" && !messaging.ValidSessionName(body.Name) {
		writeCodedError(w, http.StatusBadRequest, messaging.SessionNameRuleMessage(body.Name), "invalid-name")
		return
	}
	if err := b.SetHarnessName(caller, body.Name); err != nil {
		writeCodedError(w, http.StatusNotFound, err.Error(), "invalid-request")
		return
	}
	writeJSONBody(w, http.StatusOK, map[string]any{
		"run_id": caller,
		"label":  b.DisplayName(caller),
	})
}

// --- accessors ---

// Reachable reports whether runID can still take part: the record exists and its
// peer identity is neither retired nor expired. It is the question a routing
// boundary asks about a target it did not authenticate as, and a tombstone is a
// known run that can no longer answer yes.
func (b *Broker) Reachable(runID string) bool {
	st := b.GetRun(runID)
	if st == nil {
		return false
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()
	return st.peerUnavailableLocked(time.Now()) == ""
}

// CanReach reports whether runID can be reached from this broker, either as a
// live local run or through an installed parent/child messenger link. A local
// tombstone (retired or expired) answers false and is never forwarded.
func (b *Broker) CanReach(runID string) bool {
	if b.GetRun(runID) != nil {
		return b.Reachable(runID)
	}
	return b.seam().Reachable(runID)
}

// Tell delivers a fire-and-forget message through the broker's active
// messenger seam, routing locally or across a parent link as configured.
func (b *Broker) Tell(ctx context.Context, req messaging.TellRequest) error {
	return b.seam().Tell(ctx, req)
}

// OwnedReachableToken reports the token of a run this broker minted whose
// peer identity is neither retired nor expired. It is the non-minting lookup
// a bind boundary answers credentials from: a record minted by another writer
// reads as unavailable. Ownership, lease and token are read under one lock
// hold.
func (b *Broker) OwnedReachableToken(runID string) (string, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	st, ok := b.runs[runID]
	if !ok || !b.ownsRecord(st) {
		return "", false
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()
	if st.peerUnavailableLocked(time.Now()) != "" {
		return "", false
	}
	return st.Token, true
}

// GetRun returns runID's record, including the tombstone a retired or expired
// peer leaves behind. Whether that identity may still be reached is a separate
// question, asked at the boundary that routes to it
// (see RunState.peerUnavailableLocked), so a reader that only needs the record
// never has to know about leases.
func (b *Broker) GetRun(runID string) *RunState {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.runs[runID]
}

// LastPolled returns the last authenticated control poll and whether the run exists.
func (b *Broker) LastPolled(runID string) (time.Time, bool) {
	if b == nil {
		return time.Time{}, false
	}
	st := b.GetRun(runID)
	if st == nil {
		return time.Time{}, false
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()
	return st.LastPolled, true
}

// CreateRun registers a new run under name, the display label its peers see.
// An empty name registers the run under its run ID. It returns the run token.
func (b *Broker) CreateRun(runID, name string) (string, error) {
	if reservedRunID(runID) {
		return "", fmt.Errorf("run id %q is reserved", runID)
	}
	b.mu.Lock()
	if _, exists := b.runs[runID]; exists {
		b.mu.Unlock()
		return "", fmt.Errorf("run already registered")
	}
	st := b.newRunState(runID, name)
	b.runs[runID] = st
	token := st.Token
	b.mu.Unlock()
	b.runSetChanged()
	return token, nil
}

// EnsureRun registers a new run under name if one does not already exist for
// the given runID. An empty name registers the run under its run ID, and an
// existing run keeps the name it already has. Returns the run's token (existing
// or newly created) and whether the run was newly created.
//
// Adoption is what the ownership rule protects: a record this broker's own
// supervisor minted is adopted with its credential, which is what lets a resume
// or a relaunch of an existing run keep the identity it already has. A record a
// different writer minted — the open `/register` route above all, whose caller
// chose the token — is refused with ErrRunNotOwned, because adopting it would
// hand that writer the credential of the run this supervisor is provisioning
// and let it act as that run. Records do not outlive the broker today, so the
// owner this compares against is the supervisor's stable identity
// (SetIdentity), not the process: a successor that comes back under the same
// identity adopts its predecessor's records instead of refusing them.
func (b *Broker) EnsureRun(runID, name string) (string, bool, error) {
	return b.ensureRun(runID, name, false)
}

// EnsurePeerRun registers a peer-kind run under runID if one does not already
// exist, minted and owned exactly as EnsureRun mints one, with its lease
// running from creation. An existing run keeps its credential and its kind;
// the ownership rule is EnsureRun's, shared through one mint path. The lease
// is what backs a conversation this supervisor binds: a record whose consumer
// stops answering is expired, tombstoned and reaped by the broker's own peer
// lifecycle instead of living forever.
func (b *Broker) EnsurePeerRun(runID string) (string, bool, error) {
	return b.ensureRun(runID, "", true)
}

// ensureRun is the one mint path behind EnsureRun and EnsurePeerRun: the
// caller names the record kind, and the adoption rule and the broker lock are
// written once.
func (b *Broker) ensureRun(runID, name string, peer bool) (string, bool, error) {
	if reservedRunID(runID) {
		return "", false, fmt.Errorf("run id %q is reserved", runID)
	}
	b.mu.Lock()
	if st, exists := b.runs[runID]; exists {
		token := st.Token
		owned := b.ownsRecord(st)
		b.mu.Unlock()
		if !owned {
			return "", false, ErrRunNotOwned
		}
		return token, false, nil
	}
	st := b.newRunState(runID, name)
	if peer {
		st.peer = true
		st.renewPeerLeaseLocked(time.Now())
	}
	b.runs[runID] = st
	token := st.Token
	b.mu.Unlock()
	b.runSetChanged()
	return token, true, nil
}

// MintAttach mints the one-shot attach credential a launch hands its child.
// The grant replaces any still-pending one for the run: a run has one live
// launch, and a resume or a retry is a fresh launch with a fresh credential, so
// a credential left behind by an earlier launch can no longer join. It reports
// false for a run this broker does not hold — nothing would authenticate the
// attach that followed — and for a record this broker did not mint, whose
// credential belongs to whoever registered it: an attach grant there would hand
// that writer the run, which is the substitution the ownership rule exists to
// refuse. EnsureRun refuses that record first, so this is the second gate.
//
// This is the in-process provisioning seam: the provider calls it for the child
// it is about to start, and it is the only way a grant is minted. No HTTP route
// mints one — `/register` would rotate the grant already placed in a running
// child's environment, and nothing reads a grant out of that answer anyway.
func (b *Broker) MintAttach(runID string) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st, ok := b.runs[runID]
	if !ok || !b.ownsRecord(st) {
		return "", false
	}
	credential := MakeToken()
	if prior, ok := b.attachByRun[runID]; ok {
		delete(b.attachCreds, prior)
	}
	b.attachCreds[credential] = runID
	b.attachByRun[runID] = credential
	return credential, true
}

// attachForget drops every grant a removed run leaves behind, including the
// spent-credential history its last launch left. The caller holds the broker
// lock.
func (b *Broker) attachForget(runID string) {
	if pending, ok := b.attachByRun[runID]; ok {
		delete(b.attachCreds, pending)
		delete(b.attachByRun, runID)
	}
	delete(b.attachConsumed, runID)
}

// ownRun adopts a run a registered child broker owns, under the run ID this
// broker addresses it by. The record keeps the credential that branch
// authenticates the run with, so a forwarded ask and a relay into that branch
// use the one credential the run already has; a replacement branch presents a
// rotated credential, and the record follows the claim it accepted so both
// directions keep authenticating. A record the register guard already saw but
// that was minted by this broker between the guard and the register — a claim
// the link did not already own — keeps its own credential: it is not the
// child's to take. Rotating the credential does not make the record this
// broker's to provision from: a record the open `/register` route created keeps
// its missing owner, because no launch of this supervisor's should carry a
// credential its claimant still holds.
func (b *Broker) ownRun(claim messaging.ClaimedRun, newlyAdopted bool) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	st, exists := b.runs[claim.Key]
	if !exists {
		st = b.newRunState(claim.Key, claim.Label)
		st.descendant = true
		b.runs[claim.Key] = st
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()
	before := st.activityClaimLocked()
	st.summaryOnly = claim.SummaryOnly
	if claim.SummaryOnly {
		st.Token = ""
		st.descendant = true
	} else if (!exists || !newlyAdopted) && claim.Token != "" {
		st.Token = claim.Token
	}
	if claim.Label != "" {
		st.setLabelLocked(claim.Key, claim.Label)
	}
	// The owning branch's record is the only authority for the run's blurb —
	// a direct write here is refused as foreign-branch — so every claim
	// adopts what it publishes, a clear included.
	st.nodeID = claim.NodeID
	st.nodeLabel = claim.Node
	st.localOrigin = false
	st.branchID = claim.BranchID
	switch claim.Kind {
	case "native", "child", "infrastructure":
		st.conversationKind = claim.Kind
	default:
		st.conversationKind = ""
	}
	// Legacy claims use the descendant default in kindLocked. Recognize the
	// reserved supervisor ID here, before using the namespaced record ID.
	if st.conversationKind == "" && claim.RunID == messaging.SupervisorRunID {
		st.conversationKind = "infrastructure"
	}
	st.claimedLastMessageAt = claim.LastMessageAt
	st.claimedHarnessName = claim.HarnessNamed
	st.claimedGeneration = claim.Generation
	if claim.LastSeen > 0 {
		st.LastSeen = time.Unix(claim.LastSeen, 0)
	}
	st.Info.WorkingOn = claim.WorkingOn
	st.Info.WorkingOnAt = claim.WorkingOnAt
	st.Info.Backend = claim.Backend
	st.Info.Model = claim.Model
	st.Info.Dir = claim.Dir
	st.Info.Repo = claim.Repo
	st.Info.SessionID = claim.SessionID
	st.Info.ParentRunID = claim.ParentRunID
	st.Info.Status = claim.Status
	st.Info.PendingPermission = claim.PendingPermission
	st.Info.ActivityAt = claim.ActivityAt
	return before != st.activityClaimLocked()
}

// newRunState builds the record for a run this broker mints, stamped with the
// identity that makes it this supervisor's own (see ownsRecord). The caller
// holds the broker lock.
func (b *Broker) newRunState(runID, name string) *RunState {
	if name == "" {
		name = runID
	}
	return &RunState{
		RunID:               runID,
		owner:               b.identity,
		localOrigin:         true,
		Token:               MakeToken(),
		LastSeen:            time.Now(),
		Notify:              make(chan struct{}, 1),
		PermissionRequests:  make(map[string]*PermissionState),
		PermissionDecisions: make(map[string]string),
		Info:                &SessionInfo{RunID: runID, Label: name},
	}
}

// DisplayName reports the name peers see for runID: the harness-supplied
// session name, else the model-set or launch name, else the run ID. This is the
// one reader of the resolved display name.
func (b *Broker) DisplayName(runID string) string { return b.displayName(runID) }

// MatchLabel returns every run whose display name is exactly label, sorted by
// run ID so the caller can tell an ambiguous label from a unique one instead of
// the broker guessing. A record the broker holds only for a registered child's
// claim is never matched: the name belongs to the branch that owns the run. A
// tombstone is never matched either, so resolving by name and resolving by id
// answer the same runs.
func (b *Broker) MatchLabel(label string) []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	now := time.Now()
	matches := make([]string, 0, 1)
	for runID, st := range b.runs {
		if st.descendant {
			continue
		}
		st.Mu.Lock()
		matched := st.labelLocked() == label && st.peerUnavailableLocked(now) == ""
		st.Mu.Unlock()
		if matched {
			matches = append(matches, runID)
		}
	}
	sort.Strings(matches)
	return matches
}

// SetLastAgentMessage records runID's most recent completed turn. It always
// writes a record, even for empty text, so "no completed turn" stays distinct
// from "a turn with no final text". Truncated is the producer's fact, and the
// safety-net bound also sets it when it shortens the text: a cut record is a
// preview regardless of what the producer claimed.
func (b *Broker) SetLastAgentMessage(runID, text, stopReason string, truncated bool) error {
	st := b.GetRun(runID)
	if st == nil {
		return fmt.Errorf("run not found: %s", runID)
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()
	setLastAgentMessageLocked(st, text, stopReason, truncated)
	return nil
}

func setLastAgentMessageLocked(st *RunState, text, stopReason string, truncated bool) {
	bounded := events.BoundedFinalOutput(text)
	if bounded != text {
		truncated = true
	}
	st.LastMessage = &LastAgentMessage{
		RunID:      st.RunID,
		Text:       bounded,
		StopReason: stopReason,
		Truncated:  truncated,
		At:         time.Now().UnixMilli(),
	}
}

// LastAgentMessage returns runID's recorded last turn. ok is false when no turn
// was ever recorded; the returned record still carries the run's real identity
// so a caller never renders an empty id. Label is the run's current display
// name, read here rather than snapshotted at write time, so a rename is always
// reflected.
func (b *Broker) LastAgentMessage(runID string) (LastAgentMessage, bool) {
	st := b.GetRun(runID)
	if st == nil {
		return LastAgentMessage{RunID: runID, Label: b.DisplayName(runID)}, false
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()
	label := st.labelLocked()
	if st.LastMessage == nil {
		return LastAgentMessage{RunID: runID, Label: label}, false
	}
	record := *st.LastMessage
	record.Label = label
	return record, true
}

// SetHarnessName records the user-defined session name the harness supplied for
// runID, or clears it when name is empty. It writes only the harness half of the
// label, so a model rename is neither clobbered by it nor able to hide it: the
// harness name is what peers see until the harness clears it. An observer set
// through SetHarnessNameObserver is called after the write with the run's
// resolved name, so a host that keeps its own copy of the label follows the
// write it did not perform.
func (b *Broker) SetHarnessName(runID, name string) error {
	st := b.GetRun(runID)
	if st == nil {
		return fmt.Errorf("run not found: %s", runID)
	}
	st.Mu.Lock()
	st.HarnessName = name
	st.Mu.Unlock()
	// The label is what a host publishes about this run, so a harness session
	// name is a run-set change the way a rename is.
	b.runSetChanged()
	b.harnessNameChanged(runID, name)
	return nil
}

// SetHarnessNameObserver sets the callback SetHarnessName calls after it writes
// a harness session name (or clears one). Nil leaves the write local to the
// broker.
func (b *Broker) SetHarnessNameObserver(fn func(runID, name string)) {
	b.harnessNameMu.Lock()
	defer b.harnessNameMu.Unlock()
	b.harnessNameObserver = fn
}

func (b *Broker) harnessNameChanged(runID, name string) {
	b.harnessNameMu.RLock()
	fn := b.harnessNameObserver
	b.harnessNameMu.RUnlock()
	if fn != nil {
		fn(runID, name)
	}
}

// LockWarmAdmission holds the run queue stable until the returned function is
// called. Pending messages block admission only for providers that inject
// them automatically; explicit inbox consumers keep their unread messages.
// A successful release publishes the requested label after admission has completed.
func (b *Broker) LockWarmAdmission(runID, name string, injectsMessages bool) (func(bool), error) {
	st := b.GetRun(runID)
	if st == nil {
		if name != "" {
			return nil, fmt.Errorf("run not found: %s", runID)
		}
		return func(bool) {}, nil
	}
	b.mu.RLock()
	descendant := st.descendant
	b.mu.RUnlock()
	st.Mu.Lock()
	if injectsMessages && (len(st.ControlQueue) != 0 || st.pollDeliveries != 0) {
		st.Mu.Unlock()
		return nil, fmt.Errorf("runtime %q has pending broker messages", runID)
	}
	if name != "" && st.HarnessName != "" && st.HarnessName != name {
		st.Mu.Unlock()
		return nil, fmt.Errorf("cannot rename runtime %s: harness name %q takes precedence", runID, st.HarnessName)
	}
	if name != "" && descendant {
		st.Mu.Unlock()
		return nil, fmt.Errorf("run %s is owned by a child broker", runID)
	}
	return func(commit bool) {
		if commit {
			st.LastMessage = nil
		}
		if commit && name != "" {
			st.setLabelLocked(runID, name)
		}
		st.Mu.Unlock()
		if commit && name != "" {
			b.runSetChanged()
		}
	}, nil
}

// RenameRun changes the model-set display name for runID. An empty name resets
// the run to its run ID. A harness-supplied name, if any, still wins.
func (b *Broker) RenameRun(runID, name string) error {
	_, err := b.renameRun(runID, name, false)
	return err
}

// RenameRunDefault renames a run to a name the harness chose and not a person:
// when another run wears the name, it is followed by the run's tail (and a
// counter in the rare case that is worn too) instead of being refused. The
// name is chosen and written under one hold of labelMu, so two runs that choose
// the same default at once get two different names. It returns the name
// written.
func (b *Broker) RenameRunDefault(runID, name string) (string, error) {
	return b.renameRun(runID, name, true)
}

func (b *Broker) renameRun(runID, name string, asDefault bool) (string, error) {
	st := b.GetRun(runID)
	if st == nil {
		return "", fmt.Errorf("%w: %s", ErrRunUnknown, runID)
	}
	b.mu.RLock()
	descendant := st.descendant
	b.mu.RUnlock()
	if descendant {
		// The run's display name belongs to the branch that owns it; a rename
		// written to this broker's copy would be reverted by the next claim.
		return "", fmt.Errorf("%w: %s", ErrRunForeignBranch, runID)
	}
	if name == "" {
		name = runID
	}
	b.labelMu.Lock()
	defer b.labelMu.Unlock()
	st.Mu.Lock()
	current := st.labelLocked()
	st.Mu.Unlock()
	// A run keeps the name it already wears, even when an unchecked writer left
	// another run wearing it too.
	if name != runID && name != current {
		holder := b.labelHolder(name, runID)
		switch {
		case holder == "":
		case asDefault:
			unique, ok := b.uniqueDefault(name, runID)
			if !ok {
				return "", &LabelTakenError{Label: name, HolderRunID: holder}
			}
			name = unique
		default:
			return "", &LabelTakenError{Label: name, HolderRunID: holder}
		}
	}
	st.Mu.Lock()
	st.setLabelLocked(runID, name)
	st.Mu.Unlock()
	// The label is what a host publishes about this run, so a rename is a
	// run-set change even though the set itself did not change.
	b.runSetChanged()
	return name, nil
}

// uniqueDefault is label followed by the run's tail, and then by a counter
// before the tail while the result is worn too. The caller holds labelMu.
func (b *Broker) uniqueDefault(label, runID string) (string, bool) {
	for i := 1; i <= 9; i++ {
		base := label
		if i > 1 {
			base = label + "-" + strconv.Itoa(i)
		}
		candidate := messaging.LabelWithRunTail(base, runID)
		if candidate == "" || !messaging.ValidSessionName(candidate) {
			continue
		}
		if b.labelHolder(candidate, runID) == "" {
			return candidate, true
		}
	}
	return "", false
}

// ErrRunUnknown reports a run id this broker holds no record for.
var ErrRunUnknown = errors.New("run not found")

// ErrRunForeignBranch reports a record this broker only adopted for a child
// broker's claim; the branch that owns it answers writes to it. Both write
// verbs — rename and working-on — wrap these two sentinels, so their
// endpoints classify the same condition with the same wire code.
var ErrRunForeignBranch = errors.New("run is owned by a child broker")

// SetWorkingOn publishes, replaces, or clears runID's working-on blurb. An
// empty text clears it. The blurb is the one field a run publishes about
// itself, so every caller that reaches this writer has already proved the run
// it names is its own; the endpoint and the supervisor's authority both own
// that rule. A run the broker holds no record for wraps ErrRunUnknown, and a
// record another branch owns wraps ErrRunForeignBranch, so the endpoint can
// classify the refusal instead of lumping it in with a refused blurb.
func (b *Broker) SetWorkingOn(runID, text string) (messaging.WorkingOnResult, error) {
	st := b.GetRun(runID)
	if st == nil {
		return messaging.WorkingOnResult{}, fmt.Errorf("%w: %s", ErrRunUnknown, runID)
	}
	b.mu.RLock()
	descendant := st.descendant
	b.mu.RUnlock()
	if descendant {
		// The run's blurb belongs to the branch that owns it; a write to this
		// broker's copy would be reverted by the next claim.
		return messaging.WorkingOnResult{}, fmt.Errorf("%w: %s", ErrRunForeignBranch, runID)
	}
	cleaned, ok := messaging.CleanWorkingOn(text)
	if !ok {
		return messaging.WorkingOnResult{}, fmt.Errorf("%s", messaging.WorkingOnRuleMessage(text))
	}
	now := time.Now().Unix()
	st.Mu.Lock()
	if st.Info == nil {
		st.Info = &SessionInfo{RunID: runID}
	}
	st.Info.WorkingOn = cleaned
	st.Info.WorkingOnAt = now
	updatedAt := now
	if cleaned == "" {
		// A cleared blurb carries no stamp: the record shows none, so the
		// result reports none either.
		st.Info.WorkingOnAt = 0
		updatedAt = 0
	}
	st.Mu.Unlock()
	// The blurb is what a host publishes about this run, so a publish is a
	// run-set change the same way a rename is.
	b.runSetChanged()
	return messaging.WorkingOnResult{RunID: runID, WorkingOn: cleaned, UpdatedAt: updatedAt}, nil
}

// DeleteRun removes a run from the broker. Safe to call even if it does not exist.
func (b *Broker) DeleteRun(runID string) {
	b.mu.Lock()
	st, ok := b.runs[runID]
	var descendant bool
	if ok {
		descendant = st.descendant
		delete(b.runs, runID)
		b.attachForget(runID)
	}
	b.mu.Unlock()
	if !ok {
		return
	}
	b.recordRemoved(runID, descendant, st)
	b.pruneRetiredConversationGroups(st)
}

// recordRemoved drops what a deleted record leaves behind: the run's ask edges,
// and the run-set change a host publishes. It runs after the record left the
// broker, outside the broker mutex. Registration handlers publish descendant
// changes once per batch rather than once per record.
func (b *Broker) recordRemoved(runID string, descendant bool, st *RunState) {
	// No owner is left to wait for or cancel this run's asks, and asks
	// addressed to it can never be answered.
	b.store.RemoveRunOf(runID, any(st))
	if !descendant {
		b.runSetChanged()
	}
}

// DeleteRunIfToken removes a run from the broker only while it still
// authenticates with token, and reports whether it did. A relay that could not
// reach a branch retires the record it failed on, but a replacement branch may
// have registered with a fresh credential while the refusal was in flight; that
// record belongs to the healthy replacement and survives.
func (b *Broker) DeleteRunIfToken(runID, token string) bool {
	b.mu.Lock()
	st, ok := b.runs[runID]
	if !ok || subtle.ConstantTimeCompare([]byte(token), []byte(st.Token)) != 1 {
		b.mu.Unlock()
		return false
	}
	descendant := st.descendant
	delete(b.runs, runID)
	// A removal takes the run's grants with it, on this path exactly as on
	// DeleteRun: a record retired by a relay fails its token check first, and a
	// leaked grant would outlive the run it belongs to.
	b.attachForget(runID)
	b.mu.Unlock()
	b.recordRemoved(runID, descendant, st)
	b.pruneRetiredConversationGroups(st)
	return true
}

func (b *Broker) RunCount() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.runs)
}

func (b *Broker) FinishCount(runID string) int {
	st := b.GetRun(runID)
	if st == nil {
		return 0
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()
	return len(st.Finishes)
}

func (b *Broker) LastFinishStatus(runID string) string {
	st := b.GetRun(runID)
	if st == nil {
		return ""
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()
	if len(st.Finishes) == 0 {
		return ""
	}
	return st.Finishes[len(st.Finishes)-1].Status
}

// Reset clears all run state.
func (b *Broker) Reset() {
	b.mu.Lock()
	b.runs = make(map[string]*RunState)
	b.mu.Unlock()
	b.store.Reset()
	b.runSetChanged()
}

// brokerBackend adapts Broker queues and sessions to askstore.Backend.
type brokerBackend struct {
	broker *Broker
}

// RecipientHandle implements askstore.RecipientBinder: it identifies the run
// record that owns target now, so a late delivery cannot reach another run that
// later registered the same ID.
func (x brokerBackend) RecipientHandle(target string) any { return x.broker.GetRun(target) }

func (x brokerBackend) Publish(target string, msg messaging.InboundMessage) (func(), error) {
	// A run a registered child broker owns has no queue here. The parent's ask
	// store still admits the one edge the cross-branch ask owns; the relay that
	// reaches the child's queue runs after admission returns, so no publication
	// performs network I/O under the store's lock and nothing is queued locally
	// for a withdrawal to retract.
	if link, _ := x.broker.parentSeam(); link != nil && link.Owns(target) {
		return func() {}, nil
	}
	st := x.broker.GetRun(target)
	if st == nil {
		return nil, messaging.ErrTargetUnavailable
	}
	if msg.Recipient != nil && msg.Recipient != any(st) {
		return nil, messaging.ErrTargetUnavailable
	}
	queued := &ControlMessage{
		pickedUp:  msg.PickedUp,
		ID:        msg.MessageID,
		Type:      msg.Kind,
		RunID:     target,
		FromRunID: msg.FromRunID,
		// Stamp the sender's current display name here, server side, so the
		// in-process and HTTP transports agree and a rename always reaches the
		// peer. A surface sends an empty Sender by contract.
		Sender:    x.broker.DisplayName(msg.FromRunID),
		Payload:   msg.Payload,
		CreatedAt: time.Now(),
	}
	st.Mu.Lock()
	if code := enqueueControlLocked(st, queued, time.Now()); code != "" {
		st.Mu.Unlock()
		return nil, enqueueError(code)
	}
	st.Mu.Unlock()
	return func() {
		st.Mu.Lock()
		defer st.Mu.Unlock()
		for i, existing := range st.ControlQueue {
			if existing == queued {
				st.ControlQueue = append(st.ControlQueue[:i], st.ControlQueue[i+1:]...)
				return
			}
		}
	}, nil
}

func (x brokerBackend) Receive(sender string, limit int) ([]messaging.InboundMessage, error) {
	msgs, err := x.broker.DrainAgentMessages(sender, limit)
	if err != nil {
		return nil, err
	}
	out := make([]messaging.InboundMessage, 0, len(msgs))
	for _, msg := range msgs {
		var am AgentMessage
		_ = json.Unmarshal(msg.Payload, &am)
		sender := msg.Sender
		if sender == "" {
			sender = am.From
		}
		// The payload id stays authoritative, and the envelope id fills in when
		// the payload carries none: a surface that queues its correlation id on
		// the envelope only (the Pi host tell) still names the id a reply
		// correlates against.
		messageID := am.ID
		if messageID == "" {
			messageID = msg.ID
		}
		out = append(out, messaging.InboundMessage{
			MessageID: messageID,
			FromRunID: msg.FromRunID,
			Sender:    sender,
			Kind:      msg.Type,
			Payload:   msg.Payload,
		})
	}
	return out, nil
}

func (x brokerBackend) Peers() ([]messaging.Peer, error) {
	// The store's backend carries no request context; peers are a snapshot.
	res, err := x.broker.seam().Peers(context.Background(), messaging.PeersRequest{
		Generation: x.broker.store.Generation(),
	})
	return res.Peers, err
}

// localMessenger serves local messaging from the broker's own queues and ask
// store. It owns no state of its own, so a parent-aware messenger composes it
// for every target that is still local.
type localMessenger struct {
	broker *Broker
}

func (m localMessenger) Send(ctx context.Context, req messaging.SendRequest) (messaging.SendResult, error) {
	res, err := m.broker.store.Admit(ctx, askstore.AdmitRequestFrom(req, req.Legacy))
	return messaging.SendResult{Outcome: res.Outcome, MessageID: res.MessageID, Generation: res.Generation}, err
}

func (m localMessenger) Wait(ctx context.Context, req messaging.WaitRequest) (messaging.WaitResult, error) {
	b := m.broker
	key := m.key(req.Sender, req.MessageID, req.Generation)
	id, pickup := b.store.Delivery(key)
	target := b.GetRun(id)
	if target == nil {
		return b.store.Wait(ctx, key, req.Timeout)
	}
	var check func() bool
	if req.ReturnIfBusy {
		check = func() bool {
			if b.GetRun(id) != target || !b.hasInbox(key.Sender) {
				return false
			}
			target.Mu.Lock()
			defer target.Mu.Unlock()
			return !target.descendant && target.peerUnavailableLocked(time.Now()) == "" && target.Info != nil && target.Info.Status == "running"
		}
	}
	res, err := b.store.WaitIfBusy(ctx, key, req.Timeout, check)
	if err != nil || res.Outcome != messaging.OutcomeTimedOut {
		return res, err
	}
	if b.GetRun(id) != target {
		return res, nil
	}
	target.Mu.Lock()
	defer target.Mu.Unlock()
	if target.Info != nil && target.Info.Status != "unknown" {
		res.TargetStatus = target.Info.Status
	}
	if target.descendant || pickup == nil {
		return res, nil
	}
	if pickup.Load() {
		res.PickedUp = new(true)
	} else {
		for _, msg := range target.ControlQueue {
			if msg.pickedUp == pickup {
				res.PickedUp = new(false)
				break
			}
		}
	}
	return res, nil
}

func (b *Broker) hasInbox(id string) bool {
	st := b.GetRun(id)
	if st == nil {
		return false
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()
	gap := 250 * time.Millisecond
	if st.continuousPoll {
		gap = repollGap
	}
	return !st.descendant && st.peerUnavailableLocked(time.Now()) == "" && (st.inboxConsumers > 0 || time.Since(st.lastLongPoll) <= gap)
}

func (m localMessenger) Withdraw(ctx context.Context, req messaging.WithdrawRequest) (messaging.WithdrawResult, error) {
	return m.broker.store.Withdraw(m.key(req.Sender, req.MessageID, req.Generation))
}

func (m localMessenger) Reply(ctx context.Context, req messaging.ReplyRequest) (messaging.SendResult, error) {
	// An empty body is no payload at all, which keeps the reply's stored
	// payload valid JSON on the wire.
	var payload json.RawMessage
	if req.Body != "" {
		payload = json.RawMessage(req.Body)
	}
	// Stamp the reply's correlation fields once, for both paths: the reply's
	// own route key and the id it answers. The ask path stores this payload on
	// the edge; the tell path delivers it.
	body, err := messaging.ReplyBody(payload, req.MessageID)
	if err != nil {
		return messaging.SendResult{Outcome: messaging.OutcomeNotSent, MessageID: req.MessageID, Generation: m.broker.store.Generation()}, err
	}
	key := m.key(messaging.Identity{RunID: req.ToRunID}, req.MessageID, m.broker.store.Generation())
	outcome, err := m.broker.store.Reply(ctx, key, req.From.RunID, body)
	if outcome == messaging.OutcomeReplied && err == nil {
		// The ask is answered. The store recorded the reply's own route, so the
		// asker can answer the answer, the same way a tell reply is routable.
		return messaging.SendResult{Outcome: outcome, MessageID: req.MessageID, Generation: m.broker.store.Generation()}, nil
	}
	if outcome != messaging.OutcomeEdgeAbsent || err != nil {
		return messaging.SendResult{Outcome: outcome, MessageID: req.MessageID, Generation: m.broker.store.Generation()}, err
	}
	// No ask edge. A reply to a tell is delivered to the tell's sender through
	// the seam, which relays across a branch boundary the way a tell does. The
	// reply carries its own route key — the original id with .reply — whose
	// route names the previous replier as its sender, which is what makes a
	// reply chain work. Only the tell's target may answer it.
	sender, target, ok := m.broker.store.TellRoute(req.MessageID)
	if !ok || target != req.From.RunID {
		return messaging.SendResult{Outcome: messaging.OutcomeEdgeAbsent, MessageID: req.MessageID, Generation: m.broker.store.Generation()}, nil
	}
	replyID := messaging.ReplyID(req.MessageID)
	// The reply's own route is recorded before the reply is exposed — the same
	// rule a relayed ask follows — so the recipient's answer always finds a
	// route. A repeat reply to the same tell resolves to the same route, so it
	// is idempotent: the answer is already delivered.
	if err := m.broker.store.RecordTellRoute(replyID, req.From.RunID, sender, true); err != nil {
		if errors.Is(err, messaging.ErrDuplicateMessageID) {
			if existingSender, existingTarget, ok := m.broker.store.TellRoute(replyID); ok &&
				existingSender == req.From.RunID && existingTarget == sender {
				return messaging.SendResult{Outcome: messaging.OutcomeSent, MessageID: req.MessageID, Generation: m.broker.store.Generation()}, nil
			}
		}
		return messaging.SendResult{Outcome: messaging.OutcomeNotSent, MessageID: req.MessageID, Generation: m.broker.store.Generation()}, err
	}
	if err := m.broker.seam().Tell(ctx, messaging.TellRequest{
		FromRunID: req.From.RunID,
		ToRunID:   sender,
		Kind:      "agent_message",
		Payload:   body,
		// The correlation id is the reply's own id, so the recipient's surface
		// renders a reply_to that names a message a route exists for.
		CorrelationID: replyID,
	}); err != nil {
		// The delivery failed, so the route is retracted: a retried reply is
		// admitted instead of being refused for a message that was never
		// exposed.
		m.broker.store.DeleteTellRoute(replyID)
		return messaging.SendResult{Outcome: messaging.OutcomeNotSent, MessageID: req.MessageID, Generation: m.broker.store.Generation()}, err
	}
	return messaging.SendResult{Outcome: messaging.OutcomeSent, MessageID: req.MessageID, Generation: m.broker.store.Generation()}, nil
}

func (m localMessenger) Tell(ctx context.Context, req messaging.TellRequest) error {
	return m.broker.SendTo(req.FromRunID, req.ToRunID, req.Kind, req.Payload, req.CorrelationID)
}

func (m localMessenger) Reachable(runID string) bool {
	return m.broker.Reachable(runID)
}

// Holds reports whether this broker holds a record for runID, whatever the
// run's peer lease says. A held target stays this broker's to answer or
// refuse. A send that names it is never forwarded to a parent.
func (m localMessenger) Holds(runID string) bool {
	return m.broker.GetRun(runID) != nil
}

// Last reads one run's recorded last turn from this broker. A tombstone still
// answers for the turn it holds: this reads history, where Reachable is the
// question for a target that has to take part.
func (m localMessenger) Last(_ context.Context, runID string) (messaging.PeerLast, error) {
	if m.broker.GetRun(runID) == nil {
		return messaging.PeerLast{}, fmt.Errorf("%w: run not found: %s", messaging.ErrTargetUnavailable, runID)
	}
	record, hasRecord := m.broker.LastAgentMessage(runID)
	return messaging.PeerLast{
		RunID:      record.RunID,
		Label:      record.Label,
		HasRecord:  hasRecord,
		Text:       record.Text,
		StopReason: record.StopReason,
		Truncated:  record.Truncated,
		At:         record.At,
	}, nil
}

func (m localMessenger) Receive(ctx context.Context, req messaging.ReceiveRequest) (messaging.ReceiveResult, error) {
	msgs, err := m.broker.store.Receive(req.Sender.RunID, messaging.ReceiveLimit(req.Limit))
	return messaging.ReceiveResult{Messages: msgs, Generation: m.broker.store.Generation()}, err
}

func (m localMessenger) Peers(ctx context.Context, req messaging.PeersRequest) (messaging.PeersResult, error) {
	sessions := m.broker.sessions()
	memberships := m.broker.groups.memberships()
	peers := make([]messaging.Peer, 0, len(sessions))
	for _, info := range sessions {
		if info.source != nil {
			info.source.Groups = memberships[info.source.ConversationID]
		}
		raw, err := json.Marshal(info)
		if err != nil {
			continue
		}
		peers = append(peers, messaging.Peer{RunID: info.RunID, Session: raw, Source: info.source})
	}
	return messaging.PeersResult{Peers: peers, Generation: m.broker.store.Generation(), Conversations: messaging.ProjectConversations(peers)}, nil
}

func (m localMessenger) Preflight(ctx context.Context) (messaging.PreflightResult, error) {
	return messaging.PreflightResult{Protocol: messaging.ProtocolVersion, Generation: m.broker.store.Generation()}, nil
}

// Close reports nothing to release: the local seam publishes into the broker's
// own store and queues, which the broker closes.
func (m localMessenger) Close() error { return nil }

func (m localMessenger) key(sender messaging.Identity, messageID, generation string) messaging.FenceKey {
	return messaging.FenceKey{Sender: sender.RunID, MessageID: messageID, Generation: generation}
}

// mergedField combines a payload field with its envelope counterpart: the
// payload is authoritative, the envelope fills a field the payload leaves
// empty, and two non-empty values that disagree report false.
func mergedField(payload, envelope string) (string, bool) {
	switch {
	case payload == "":
		return envelope, true
	case envelope == "" || payload == envelope:
		return payload, true
	}
	return "", false
}

// writeSendError maps a send failure to the local router's existing status
// codes and reports its protocol code plus outcome alongside.
func writeSendError(w http.ResponseWriter, err error) {
	code := messaging.WireCodeFor(err)
	switch {
	case errors.Is(err, messaging.ErrDuplicateMessageID):
		writeCodedError(w, http.StatusConflict, "message id already in use", code)
	case errors.Is(err, messaging.ErrMutualAsk):
		writeCodedError(w, http.StatusConflict, "mutual ask refused", code)
	case errors.Is(err, messaging.ErrGenerationMismatch):
		writeCodedError(w, http.StatusConflict, "generation mismatch", code)
	case errors.Is(err, messaging.ErrMessageIDExpired):
		writeCodedError(w, http.StatusConflict, "message id expired", code)
	case errors.Is(err, messaging.ErrFenceCapacity):
		writeCodedError(w, http.StatusServiceUnavailable, "ask capacity exhausted", code)
	case errors.Is(err, messaging.ErrTargetUnavailable):
		writeCodedError(w, http.StatusNotFound, "to run not found", code)
	case errors.Is(err, messaging.ErrInvalidRequest),
		errors.Is(err, messaging.ErrMalformedMessageID),
		errors.Is(err, messaging.ErrMessageIDHorizon):
		writeCodedError(w, http.StatusBadRequest, err.Error(), code)
	default:
		// An unclassified failure may still have admitted the ask, so report
		// the uncertainty instead of a code the client reads as not-sent.
		writeJSONBody(w, http.StatusInternalServerError, map[string]any{
			"error":   err.Error(),
			"outcome": messaging.OutcomePossiblyPending,
		})
	}
}

// writePeerGone refuses a request whose peer identity is retired or expired,
// carrying the reason as the protocol code.
func writePeerGone(w http.ResponseWriter, code string) {
	writeCodedError(w, http.StatusGone, "peer identity is no longer active", code)
}

// writeCodedError reports a messaging failure with the legacy message text and
// the protocol code class that classifies it.
func writeCodedError(w http.ResponseWriter, status int, message, code string) {
	writeJSONBody(w, status, map[string]any{
		"error":   message,
		"code":    code,
		"outcome": messaging.WireOutcomeFor(code),
	})
}

// fenceBody renders a withdrawal's fence acknowledgement on the wire.
func fenceBody(ack messaging.FenceAck) map[string]any {
	return map[string]any{
		"sender":     ack.Sender,
		"message_id": ack.MessageID,
		"generation": ack.Generation,
		"deadline":   ack.Deadline,
		"terminal":   ack.Terminal,
	}
}

func writeJSONBody(w http.ResponseWriter, status int, body map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// LabelTakenError reports a rename to a name another run already wears. It
// answers as an invalid name, the refusal every rename caller already handles,
// with its own message.
type LabelTakenError struct {
	Label       string
	HolderRunID string
}

func (e *LabelTakenError) Error() string {
	return fmt.Sprintf("the name %q is already held by %s", e.Label, e.HolderRunID)
}

// ToolCode is the router's refusal for a name that cannot be used.
func (e *LabelTakenError) ToolCode() string { return "invalid_name" }

// labelHolder returns the run, other than except, whose display name is label,
// or "". It differs from MatchLabel on purpose: MatchLabel finds the runs this
// broker routes a name to and so skips a run a child broker owns, while a name
// this broker lists must be unique across everything it lists, that run
// included. A run whose peer lease expired does not count, because it is not
// listed. The caller holds labelMu.
func (b *Broker) labelHolder(label, except string) string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	now := time.Now()
	holders := make([]string, 0, 1)
	for runID, st := range b.runs {
		if runID == except {
			continue
		}
		st.Mu.Lock()
		held := st.labelLocked() == label && st.peerUnavailableLocked(now) == ""
		st.Mu.Unlock()
		if held {
			holders = append(holders, runID)
		}
	}
	sort.Strings(holders)
	if len(holders) == 0 {
		return ""
	}
	return holders[0]
}
