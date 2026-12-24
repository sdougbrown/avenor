package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

const (
	// ProtocolVersion is the shared messaging protocol the client negotiates.
	ProtocolVersion = 1

	// MaxWait caps a single wait. It is not the acceptance-deadline horizon: an
	// asker's wait may end before the edge does, so an answer that arrives after
	// the wait still has a window to land.
	MaxWait = 10 * time.Minute

	// MaxAcceptanceHorizon is the window a minted ID's deadline spans: twice
	// the wait cap, so an ask keeps its edge for one more wait window after the
	// asker's own wait ends.
	MaxAcceptanceHorizon = 2 * MaxWait

	// ClockSkewAllowance is the clock skew a receiver tolerates past
	// MaxAcceptanceHorizon when validating a versioned message ID. Minters
	// encode now + MaxAcceptanceHorizon on their own clock, so this slack keeps
	// minor cross-host drift from rejecting freshly minted IDs.
	ClockSkewAllowance = 30 * time.Second

	// MaxIDValidity is the full window a versioned message ID can stay valid at
	// a receiver. ParseMsgID and route prunes share this bound so routes stay
	// alive while their IDs remain admissible.
	MaxIDValidity = MaxAcceptanceHorizon + ClockSkewAllowance

	// CleanupDeadline is the independent budget for transport cleanup.
	CleanupDeadline = 5 * time.Second
)

// Transport is the shared messaging surface every wire transport and the
// broker's own outbound seam answers. Every method takes the caller's
// authenticated identities and expected generation; no method reads ambient
// credentials or classifies a result from an HTTP status alone.
type Transport interface {
	// Send admits an ask and publishes it to its target.
	Send(ctx context.Context, req SendRequest) (SendResult, error)
	// Wait blocks for the reply to an ask this transport routed.
	Wait(ctx context.Context, req WaitRequest) (WaitResult, error)
	// Reply completes the ask edge MessageID names for ToRunID. An edge this
	// transport did not route reports OutcomeEdgeAbsent and the caller falls
	// back to Tell.
	Reply(ctx context.Context, req ReplyRequest) (SendResult, error)
	// Withdraw withdraws an ask this transport routed.
	Withdraw(ctx context.Context, req WithdrawRequest) (WithdrawResult, error)
	// Receive drains the messages queued for the caller.
	Receive(ctx context.Context, req ReceiveRequest) (ReceiveResult, error)
	// Peers lists the participants reachable from here. A listing the transport
	// could not finish returns the peers it did read beside its error, so a
	// partial listing never reads as a complete one.
	Peers(ctx context.Context, req PeersRequest) (PeersResult, error)
	Preflight(ctx context.Context) (PreflightResult, error)
	Close() error
}

// TellRequest is one fire-and-forget message a seam publishes to a target. It
// allocates no reply edge: a tell has no ask to answer.
type TellRequest struct {
	FromRunID     string
	ToRunID       string
	Kind          string
	Payload       json.RawMessage
	CorrelationID string
}

// Seam is the broker's outbound messaging surface: the shared Transport plus the
// two operations only a broker can answer. It is one interface with one shape
// per operation, so the broker's local implementation, a parent-aware host that
// replaces it, and a client-side transport cannot disagree about what a send, a
// reply or a peer listing looks like.
//
// Tell, Reachable and Holds stay here rather than on Transport: a client-side
// transport has no counterpart for any of them. A tell is a bare publication
// into a broker's queue. Reachability and record ownership are broker-local
// tests, so a wire client answers them only with a stub. Everything else,
// including the store-backed reads and Preflight, comes from Transport.
type Seam interface {
	Transport
	// Tell publishes a fire-and-forget message. It allocates no reply edge, so
	// it admits nothing and fences nothing.
	Tell(ctx context.Context, req TellRequest) error
	// Reachable reports whether runID can be reached from here.
	Reachable(runID string) bool
	// Holds reports whether this seam holds a record for runID, whatever the
	// run's peer lease says. A target the seam holds is the seam's to answer
	// or refuse; a forward never carries it past this broker.
	Holds(runID string) bool
	// Last reads one run's recorded last turn. A run this seam holds answers from
	// its own record, a tombstone included, because this reads history. A run it
	// does not hold is ErrTargetUnavailable here and is the parent's to answer on
	// a seam that has one.
	Last(ctx context.Context, runID string) (PeerLast, error)
}

// IncompletePeerListing is the reason a peer listing that could not be
// completed carries on the wire. It names no detail of the failure: a seam's
// error can carry an absolute path or a remote endpoint, and the reason
// reaches every authenticated run and, through a client's tool result, a
// model's context. Every publisher of a peer listing uses this reason.
const IncompletePeerListing = "the broker could not read every peer"

// ErrIncompleteListing reports a peer listing that could not be completed. It
// is a client's own classification of the listing's own reason, so it never
// crosses the wire as an error code.
var ErrIncompleteListing = errors.New("messaging: peer listing is incomplete")

// Typed error classes. Transports report facts through these; callers map them
// to an Outcome and never parse response text.
var (
	ErrAuthRejected         = errors.New("messaging: credentials rejected")
	ErrInvalidRequest       = errors.New("messaging: invalid request")
	ErrGenerationMismatch   = errors.New("messaging: generation mismatch")
	ErrUnsupportedProtocol  = errors.New("messaging: unsupported protocol")
	ErrMalformedMessageID   = errors.New("messaging: malformed message id")
	ErrMessageIDExpired     = errors.New("messaging: message id expired")
	ErrMessageIDHorizon     = errors.New("messaging: message id deadline beyond horizon")
	ErrDuplicateMessageID   = errors.New("messaging: message id already in use")
	ErrMutualAsk            = errors.New("messaging: mutual ask refused")
	ErrFenceCapacity        = errors.New("messaging: fence capacity exhausted")
	ErrSenderMismatch       = errors.New("messaging: sender does not match this run")
	ErrNotAskSender         = errors.New("messaging: not the sender of this ask")
	ErrNotAskTarget         = errors.New("messaging: not the target of this ask")
	ErrTargetUnavailable    = errors.New("messaging: target unavailable")
	ErrTransportClosed      = errors.New("messaging: transport closed")
	ErrUnsupportedOperation = errors.New("messaging: operation unsupported by this transport")
)

// ErrRemoteReadFailed reports a read the broker holding the run could not
// answer: the parent or the child branch that owns the run was unreachable or
// failed. It does not classify as ErrTargetUnavailable, so a caller never reads
// an outage as a run nobody holds. Its text names no broker address and is the
// reason every layer reports.
var ErrRemoteReadFailed = errors.New("the broker holding the run could not answer the read")

// LastReadTimeout bounds one read of a run's last turn at the surface that
// serves it. The read is local and instant unless the run lives on another
// broker, so a broker that never answers must fail the read quickly instead of
// holding the caller open for every hop's own request timeout.
const LastReadTimeout = 5 * time.Second
