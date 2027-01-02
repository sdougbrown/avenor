package messaging

import "github.com/sdougbrown/avenor/internal/runstate"

// CallerKind names who invoked a tool: the control socket's owner connection or
// a broker-authenticated run.
type CallerKind string

const (
	CallerOwner  CallerKind = "owner"
	CallerBroker CallerKind = "broker"
)

// SupervisorRunID is the broker run id of the supervisor session. The owner
// connection on the control socket acts as this run, so a reserved-alias or
// supervisor-only path matches this value.
const SupervisorRunID = "supervisor"

// OperatorRunID is the broker run id of the human operator. Only a broker
// holding an operator credential mints it, so a message from this run is the
// operator's own.
const OperatorRunID = "operator"

// Caller names who invoked a tool. RunID is the broker/runtime id the caller
// acts as; the Go host's owner caller passes the literal "supervisor", which is
// the supervisor session's broker run id.
type Caller struct {
	Kind  CallerKind // owner | broker
	RunID string     // broker/runtime id of the caller; the Go host owner passes the literal "supervisor"
}

// Surface names the model-facing surface that invoked the tool.
type Surface string

const (
	SurfaceMCP          Surface = "mcp"
	SurfaceChanneltools Surface = "channeltools"
	SurfaceSidecar      Surface = "sidecar"
	SurfacePiHost       Surface = "pi-host"
	SurfacePiChild      Surface = "pi-child"
	SurfaceDSHHost      Surface = "dsh-host"
	SurfaceDSHChild     Surface = "dsh-child"
	SurfaceOpenCode     Surface = "opencode"
	// SurfaceMCPTS stays in the wire contract so asks recorded by the
	// retired JavaScript MCP server can still resolve.
	SurfaceMCPTS Surface = "mcp-ts"
	// SurfaceFeed identifies the broker-backed feed surface.
	SurfaceFeed Surface = "feed"
)

// ResolutionMatch reports how a resolver matched the addressed target.
type ResolutionMatch string

const (
	MatchUnique    ResolutionMatch = "unique"
	MatchAmbiguous ResolutionMatch = "ambiguous"
	MatchNone      ResolutionMatch = "none"
)

// Resolution is the resolved target of one tool call. RunID is the only id a
// transport accepts; PublicRunID is the host-surface id when the surface has
// one.
type Resolution struct {
	RunID       string          // broker/runtime id; the only id transports accept
	PublicRunID string          // host-surface run id; empty on child surfaces
	Match       ResolutionMatch // unique | ambiguous | none
	Label       string          // the target's resolved display name: harness-supplied name, else model-set/launch label (SessionInfo.Label), else its run id
	Candidates  []string        // run ids for an ambiguous label; empty when unique or none
	// Conversation supplies operation-specific destinations. A nil destination
	// on a projected match never falls back to a raw run.
	Conversation *Conversation
}

// RunFacts are the runtime facts the route table reads.
type RunFacts struct {
	RunID     string
	Status    runstate.RuntimeStatus
	Phase     runstate.Phase
	Live      bool // a turn is in flight: !runstate.IsTurnComplete(Status, Phase)
	Resumable bool // a resumable sentinel status, or a live session id exists
}

// ResumeRequest continues a prior run in a new one. Target is the resolved
// broker/runtime id; RunID, SentinelFile and EventLog are minted by the calling
// provider, not by the router.
type ResumeRequest struct {
	RunID          string // new public run id, minted by the calling provider
	Target         string // prior run: the RESOLVED broker/runtime id
	Message        string
	Label          string
	IdempotencyKey string
	SentinelFile   string // path the provider minted for the new run
	EventLog       string // path the provider minted for the new run
	// MCP marks a resume an MCP surface originated. The supervisor gates the
	// launch such a resume re-execs; the control socket's owner connection,
	// which a trusted caller drives directly, is trusted instead.
	MCP bool
}

// ResumeResult reports the new run a resume produced.
type ResumeResult struct {
	RunID        string // echoes ResumeRequest.RunID
	Label        string
	RuntimeID    string // new runtime id, rt_N
	SessionID    string
	SentinelFile string
	OnEvent      string
}

// RenameRequest renames one run's display name. An empty SessionID means the
// caller's own run for a broker caller and the supervisor session for the owner.
type RenameRequest struct {
	SessionID string
	Name      string // the new display name; becomes SessionInfo.Label
}

// RenameResult reports the one resolved display name before and after the
// write. The rename writes the model-set half — the request's Name becomes
// SessionInfo.Label — but the name peers see is the resolved display name:
// the harness's own session name wins whenever the harness supplied one, the
// model-set label is the fallback, and a run with neither carries its run ID.
// Label and PreviousLabel report that resolution the way /sessions, /send's
// sender and the resolution ladder read it: through the broker's resolution,
// never Info.Label directly.
type RenameResult struct {
	RunID         string // resolved broker/runtime id
	Label         string // the resolved display name after the rename
	PreviousLabel string // the resolved display name before the rename
}

// WorkingOnRequest publishes, replaces, or clears the caller's own working-on
// blurb. There is no session id: a blurb is the one thing a peer can publish
// only about itself, so the write path resolves nothing.
type WorkingOnRequest struct {
	WorkingOn string // the blurb; empty clears it
}

// WorkingOnResult reports the blurb after the write. UpdatedAt is unix seconds
// the write stamped, so a caller can tell a fresh blurb from an old one; zero
// on a cleared blurb.
type WorkingOnResult struct {
	RunID     string
	WorkingOn string
	UpdatedAt int64 `json:"working_on_updated_at"`
}

// MessageBindRequest binds one native host conversation to a broker-owned run.
// The trusted host adapter supplies the host and the native session id; the
// supervisor maps that pair to exactly one run it owns and returns the run's
// messaging credentials. The bind grants messaging credentials only; it never
// attaches, replaces or rotates a receiver.
type MessageBindRequest struct {
	Host      string // native host, e.g. pi or opencode
	SessionID string // native conversation id on that host
}

// MessageBindResult reports the bound conversation's messaging credentials.
// Created is true only when the bind minted a new broker run; a reuse-only
// binding such as the pi host's reports the existing run with created false.
type MessageBindResult struct {
	BrokerURL  string
	RunID      string
	RunToken   string
	Generation string
	Created    bool
}

// BindSemantics names how the bind policy maps one native host's conversations
// to broker runs.
type BindSemantics string

const (
	// BindReusesSupervisorRun binds the host's one conversation to the
	// supervisor's own broker run. That run is the host's whole inbox, so a
	// second conversation of the host is refused instead of retargeted, and a
	// lost run fails closed rather than reminting.
	BindReusesSupervisorRun BindSemantics = "reuse_supervisor_run"
	// BindMintsPerConversation mints one broker-owned run per native
	// conversation, so each conversation has its own inbox and a dead binding
	// is reclaimed and reminted under the broker's own peer lifecycle.
	BindMintsPerConversation BindSemantics = "mint_per_conversation"
)

// BindHost is everything the bind policy says about one native host: how its
// conversations map to broker runs, and the backend that runs them.
type BindHost struct {
	// Semantics maps the host's conversations to broker runs.
	Semantics BindSemantics
	// Backend is the backend the host's own conversations run, so a child
	// spawned from one starts on the same harness, the way the host's own
	// tooling spawns.
	Backend string
}

// bindHosts is the one bind policy: every native host message_bind serves,
// with how that host's conversations map to broker runs and the harness that
// runs them. A host absent here is refused rather than guessed at, by the
// supervisor that owns the mapping and by any surface that would declare a
// conversation binding.
var bindHosts = map[string]BindHost{
	"pi":       {Semantics: BindReusesSupervisorRun, Backend: "pi"},
	"opencode": {Semantics: BindMintsPerConversation, Backend: "opencode-acp"},
	"poo":      {Semantics: BindMintsPerConversation, Backend: "poo"},
	// A DeepSeek Harness host runs many sessions in one process, so each
	// session binds its own conversation and inbox rather than sharing the
	// supervisor's single run the way pi does.
	"dsh": {Semantics: BindMintsPerConversation, Backend: "dsh"},
}

// BindHostSemantics returns how the bind policy serves host, and whether it
// serves it at all.
func BindHostSemantics(host string) (BindSemantics, bool) {
	entry, ok := bindHosts[host]
	return entry.Semantics, ok
}

// BindHostBackend returns the backend a host's conversations run on, and
// whether the host names one.
func BindHostBackend(host string) (string, bool) {
	entry, ok := bindHosts[host]
	return entry.Backend, ok
}

// PeerRecord is one peers `list` entry: either a projected Conversation from
// the broker or a legacy SessionInfo row. There is no name key — Label is the
// display name, so the list is also the rename's read path. Legacy rows omit
// last_seen, while projected Conversation rows embed conversation_id, run_ids,
// tell_target, last_message_target, activity_at, and last_seen.
type PeerRecord struct {
	*Conversation
	RunID             string   `json:"run_id"`
	Node              string   `json:"node,omitempty"`
	Label             string   `json:"label,omitempty"`
	Kind              string   `json:"kind,omitempty"` // "supervisor" | "agent", from the broker's SessionInfo
	Status            string   `json:"status,omitempty"`
	Backend           string   `json:"backend,omitempty"`
	Model             string   `json:"model,omitempty"`
	Dir               string   `json:"dir,omitempty"`
	Repo              string   `json:"repo,omitempty"`
	SessionID         string   `json:"session_id,omitempty"`
	ParentRunID       string   `json:"parent_run_id,omitempty"`
	PendingPermission bool     `json:"pending_permission,omitempty"`
	Groups            []string `json:"groups,omitempty"`
	// WorkingOn is the peer's self-published blurb: what it is working on, in
	// its own words. Empty when the peer published none, which is the normal
	// state; discovery reads it as a search hint, never as presence.
	WorkingOn string `json:"working_on,omitempty"`
	// WorkingOnAt is unix seconds the peer last published the blurb, so a
	// reader can tell fresh work from stale; zero when unset.
	WorkingOnAt int64 `json:"working_on_updated_at,omitempty"`
	// Self is set by the router, never by the transport: the record is the
	// caller's own session, the same run the reserved `self` alias resolves to.
	Self bool `json:"self,omitempty"`
}

// PeerLast is one peer's most recent completed turn, as the peers `last` action
// reports it. Text is already bounded by the producer.
type PeerLast struct {
	RunID      string // broker/runtime id of the target
	Label      string // target session label, else the run id
	HasRecord  bool   // false = no completed turn recorded for this run
	Text       string // empty when the turn produced no final text
	StopReason string // verbatim from the producer
	Truncated  bool   // Text hit the bound
	At         int64  // unix seconds the turn was recorded; zero when unknown
}
