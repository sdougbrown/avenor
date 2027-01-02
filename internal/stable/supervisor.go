package stable

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/sdougbrown/avenor/internal/admission"
	"github.com/sdougbrown/avenor/internal/appdir"
	"github.com/sdougbrown/avenor/internal/backendlaunch"
	"github.com/sdougbrown/avenor/internal/brokeradmin"
	"github.com/sdougbrown/avenor/internal/cli"
	"github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/diagnote"
	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/looprunner"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/parentlink"
	"github.com/sdougbrown/avenor/internal/permission"
	"github.com/sdougbrown/avenor/internal/phaseconfig"
	"github.com/sdougbrown/avenor/internal/rosterconfig"
	"github.com/sdougbrown/avenor/internal/runstate"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
	"github.com/sdougbrown/avenor/internal/runtime/factory"
	"github.com/sdougbrown/avenor/internal/spawnselection"
	"github.com/sdougbrown/avenor/internal/teamrunner"
	"github.com/sdougbrown/avenor/internal/token"
	"github.com/sdougbrown/avenor/internal/workflow"
	"github.com/sdougbrown/avenor/internal/workflowcontroller"
)

type Config struct {
	ControlSocket          string
	TombstoneFile          string
	HTTPDebug              string
	MaxRuntimes            int
	IdleTimeout            time.Duration
	ShutdownTimeout        time.Duration
	PermissionClaimTimeout time.Duration
	ChildQuestionTimeout   time.Duration

	// ParkedRuntimeTimeout reaps a runtime parked after a successful turn.
	// A parked runtime holds a live backend process for follow-up prompts but
	// does not count against MaxRuntimes. Zero disables reaping: parked
	// runtimes are kept until the supervisor shuts down or they are canceled.
	ParkedRuntimeTimeout time.Duration

	// MaxTreeBudget is the inherited descendant budget capacity for a root
	// supervisor tree. It bounds the total concurrent runtimes across the
	// whole tree, including nested supervisors. Zero uses
	// admission.DefaultTreeBudget. Ignored when TreeBudgetFile is set (a
	// nested supervisor joins an existing tree rather than creating one).
	MaxTreeBudget int

	// IdempotencyCapacity bounds the in-memory spawn idempotency store:
	// completed entries plus distinct in-flight reservations. Zero or negative
	// uses DefaultIdempotencyCapacity.
	IdempotencyCapacity int

	// TreeBudgetFile is the path of an existing tree budget to join. When
	// empty, the supervisor is a root and creates a new budget file in
	// Avenor-owned runtime state. When set, the supervisor opens the existing
	// file as a nested participant sharing the root's capacity.
	TreeBudgetFile string

	// WorkflowRoot is the durable workflow-store root. When empty it defaults
	// to $XDG_STATE_HOME/avenor/workflows (or $HOME/.avenor/workflows). The
	// workflow manager creates the directory lazily on first workflow use.
	WorkflowRoot string

	// WorkflowAdapterDir is the host-owned directory of trusted external-gate
	// adapter manifests. When empty it defaults to
	// $XDG_CONFIG_HOME/avenor/workflow-adapters (or
	// $HOME/.config/avenor/workflow-adapters).
	WorkflowAdapterDir string

	// WorkflowControllerDir is the host-owned directory of controller
	// definition files ({"controller_id", "max_inflight", "desired_state"}).
	// At startup the supervisor reconciles each definition into its controller
	// store: a new definition creates the controller, a changed one updates it
	// with a recorded event, and a controller whose file was removed is left
	// alone — never deleted. When empty it defaults to
	// $XDG_CONFIG_HOME/avenor/workflow-controllers (or
	// $HOME/.config/avenor/workflow-controllers).
	WorkflowControllerDir string

	// WorkflowLeaseSweepInterval is the cadence of the supervisor's live
	// workflow lease-expiry sweep (Manager.ExpireStaleLeases): an activation
	// whose lease stopped being heartbeated while the supervisor is running
	// is expired within one interval and its node re-dispatched, without a
	// restart. Zero disables the sweep: leases then expire only on restart
	// recovery. The CLI flag defaults to DefaultLeaseSweepInterval.
	WorkflowLeaseSweepInterval time.Duration

	// Stderr is the writer diagnostics and sentinel-write failures are
	// reported to. Nil means s.stderrWriter(). Tests inject a pipe to capture
	// output without touching the process-global s.stderrWriter(), which leaked
	// runChild goroutines would otherwise race against.
	Stderr io.Writer

	// MCPLaunchWrapperPolicy gates wrapper selection on the spawn_mcp verb.
	// The operator's raw allowlist and named wrappers are independent. Trusted
	// spawns on the spawn verb continue to accept raw argv without this policy.
	MCPLaunchWrapperPolicy *MCPLaunchWrapperPolicy

	// BrokerParentURL is the http:// address of the parent broker this
	// supervisor's broker registers its runs with. An ask that no run in this
	// branch can answer is forwarded to the parent, which owns the one edge the
	// cross-branch ask has and routes it to the descendant that owns the
	// target. Empty means this supervisor is a root: its broker behaves exactly
	// as a standalone local broker.
	BrokerParentURL          string
	BrokerGroupsSnapshotPath string

	// BrokerParentToken is the credential the parent link uses in both
	// directions: it is presented to the parent broker and required from the
	// child brokers that register with this one's broker. Empty leaves this
	// broker's parent routes unserved: without a credential to check, a
	// registration from any caller on this machine could replace a live branch's
	// claim wholesale.
	BrokerParentToken string

	// BrokerParentRefresh is how often an idle parent link re-publishes this
	// branch's run set when no activity change fires one. Zero uses the
	// parentlink package's default interval.
	BrokerParentRefresh time.Duration

	// BrokerAddr is the broker's bind address; empty uses ephemeral loopback.
	// Children on this host connect to this address, so wildcards are refused.
	// BrokerURLPath locates its published URL.
	BrokerAddr string

	// BrokerAdvertiseURL is the URL off-host peers reach this broker on when it
	// is not the bound address: a TLS terminator or NAT publishes the broker
	// under another host, port or scheme. It is what the broker registers with
	// its parent and what BrokerURLPath records; same-host children keep using
	// the bound address. Empty advertises the bound address. A value that is not
	// a reachable http or https base URL fails startup.
	BrokerAdvertiseURL string

	// BrokerObserverToken enables read-only GET /sessions and GET /last_message
	// with a bearer credential that is not a run. It creates no peer record.
	BrokerObserverToken string

	// BrokerOperatorToken enables group posts, summaries and closes with a
	// bearer credential that is not a run. It creates no peer record.
	BrokerOperatorToken string

	// BrokerAdminToken and BrokerLinkStatePath enable the hub's enrollment
	// endpoints and persist the per-branch link credentials accepted on the
	// parent routes. Both are set together by `avenor broker run`.
	BrokerAdminToken    string
	BrokerLinkStatePath string

	// WorkingDir is the directory the supervisor derives its default display
	// label from when it registers its own run. Empty uses the process
	// working directory.
	WorkingDir string

	// hostname overrides the machine name used for local node metadata in tests.
	hostname string
}

// DefaultLeaseSweepInterval is the default live lease-expiry cadence: a
// third of workflow.DefaultLeaseTTL, so a dead lease is always detected
// well within one TTL window.
const DefaultLeaseSweepInterval = workflow.DefaultLeaseTTL / 3

// Supervisor flag defaults shared by `avenor stable` and the broker profile
// runner so the two paths cannot drift.
const (
	DefaultMaxRuntimes         = 16
	DefaultIdempotencyCapacity = 1024
	DefaultShutdownTimeout     = 10 * time.Second
	DefaultParkedTimeout       = 30 * time.Minute
)

type SpawnParams struct {
	Prompt       string `json:"prompt,omitempty"`
	PromptFile   string `json:"prompt_file,omitempty"`
	Dir          string `json:"dir"`
	Agent        string `json:"agent,omitempty"`
	AgentProfile string `json:"agent_profile,omitempty"`
	Label        string `json:"label,omitempty"`
	Model        string `json:"model,omitempty"`
	Thinking     string `json:"thinking,omitempty"`
	// PersistSessions opts this runtime's backend session into a persisted
	// store where the backend supports it (pi: a session directory instead
	// of --no-session). Nil inherits the supervisor's AVENOR_PI_SESSIONS
	// environment; true and false force the choice for this run.
	PersistSessions *bool `json:"persist_sessions,omitempty"`
	Messaging       *bool `json:"messaging,omitempty"`
	// Delegation gives a poo child its own avenor_spawn, avenor_status,
	// avenor_await, avenor_result, avenor_prompt, avenor_cancel and
	// avenor_answer_permission tools on this supervisor, addressed as the
	// child's own run. It requires messaging and is off by default, so a leaf
	// child never receives a way to spawn. Nil leaves the choice to the
	// selected roster entry and then to that default. True and false force it,
	// so an explicit refusal overrides a delegating entry.
	Delegation *bool  `json:"delegation,omitempty"`
	ServerURL  string `json:"server_url,omitempty"`
	Backend    string `json:"backend,omitempty"`
	// Park decides whether a successful turn parks the runtime for a
	// follow-up prompt, holding its backend process until a prompt arrives
	// or the supervisor's parked timeout reaps it. Nil parks (the default);
	// false ends the run when its turn succeeds, releasing the backend
	// immediately. A prompt accepted before the run ended still runs as its
	// next turn; once it has ended, only a resume, which starts a new
	// runtime, continues its session.
	Park *bool `json:"park,omitempty"`
	// LaunchWrapper is an opaque argv prefix placed in front of the backend
	// process command at launch. Avenor does not interpret it; empty or
	// absent means the backend is launched unwrapped. Probes and helper
	// processes are never wrapped.
	LaunchWrapper []string `json:"launch_wrapper,omitempty"`
	// Placement is consumed by spawn_mcp before identity resolution.
	// Keeping the raw value distinguishes omission from an explicit null.
	Placement         json.RawMessage `json:"placement,omitempty"`
	OnEvent           string          `json:"on_event,omitempty"`
	SentinelFile      string          `json:"sentinel_file,omitempty"`
	PermissionHandler string          `json:"permission_handler,omitempty"`
	AutoApprove       bool            `json:"auto_approve,omitempty"`
	// PermissionDecider routes this runtime's permission requests to a
	// deciding agent (the resolved permission policy's decider) instead of a
	// local resolver: no file permission handler is derived, and a pending
	// request spawns the decider run, which answers through the control
	// plane or defers (leaving the request pending for a human). Mutually
	// exclusive with AutoApprove.
	PermissionDecider *workflow.PermissionDecider `json:"permission_decider,omitempty"`
	// PermissionModelDecider resolves this runtime's permission requests
	// with a direct model call avenor itself makes: no runtime is spawned,
	// no file permission handler is derived, and an allow/reject answer is
	// applied through the control plane while a defer (or any failed or
	// unparseable call) leaves the request pending for a human. Mutually
	// exclusive with AutoApprove and PermissionDecider.
	PermissionModelDecider *workflow.PermissionModelDecider `json:"permission_model_decider,omitempty"`
	Timeout                int                              `json:"timeout,omitempty"`
	MaxRetries             int                              `json:"max_retries,omitempty"`
	LoopFile               string                           `json:"loop_file,omitempty"`
	TeamFile               string                           `json:"team_file,omitempty"`
	RosterFile             string                           `json:"roster_file,omitempty"`
	RosterEntry            string                           `json:"roster_entry,omitempty"`
	SessionID              string                           `json:"session_id,omitempty"`
	ParentID               string                           `json:"parent_id,omitempty"`     // runtime ID of the parent agent
	ParentRunID            string                           `json:"parent_run_id,omitempty"` // broker run ID of the parent, for channel messaging
	// ParentPeer marks ParentRunID as a hook-bound peer verified by the MCP
	// server rather than a supervisor-owned conversation binding. The supervisor
	// routes child lifecycle notifications to it when reachable without claiming
	// ownership of its broker record.
	ParentPeer bool `json:"parent_peer,omitempty"`
	// ParentBrokerURL is the broker base URL recorded for a hook-bound peer
	// parent. The supervisor verifies it against its own broker or configured
	// parentlink broker before attaching parent lifecycle notifications.
	ParentBrokerURL string `json:"parent_broker_url,omitempty"`
	// IdempotencyKey makes a retried spawn return the stored result of the
	// first spawn under the same key instead of starting a second runtime.
	// Empty disables idempotency.
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	// LabelDerived marks Label as a per-attempt generated value (an MCP run
	// ID) rather than a semantic parameter; derived labels are excluded from
	// the idempotency parameter hash.
	LabelDerived bool `json:"label_derived,omitempty"`
	// Workflow execution identity attached to this run. Populated by the
	// workflow direct-run executor; the supervisor attaches its own identity
	// and callers cannot spoof it.
	WorkflowID   string `json:"workflow_id,omitempty"`
	NodeID       string `json:"node_id,omitempty"`
	ActivationID string `json:"activation_id,omitempty"`
	AttemptID    string `json:"attempt_id,omitempty"`
	// workflowTerminate is the workflow attempt's termination callback. It is
	// installed on the runtime at construction, before the runtime can run,
	// so a runtime that finishes before its executor returns still records
	// its terminal fact. Set only by workflow executors.
	workflowTerminate func(child *childRuntime, status workflow.AttemptStatus, stopReason, errorText string)
	// attemptStart marks a workflow attempt's runtime start. It carries no JSON
	// tag and is set only by spawnForAttempt, so it scopes the workflow-canceled
	// authority check to attempt starts rather than to any spawn that
	// happens to carry workflow identity.
	attemptStart bool
	// permissionDeciderRun marks the spawn as a supervisor-spawned permission
	// decider for one pending request. It carries no JSON tag and is set only
	// by spawnPermissionDecider, so a caller-supplied label cannot make an
	// ordinary runtime end after its first turn.
	permissionDeciderRun bool
	// permissionDeciderSlotKey is the decider concurrency-slot key reserved
	// for this run at routing. It carries no JSON tag and is set only by
	// spawnPermissionDecider, from the same key the slot was acquired with,
	// so teardown releases the run's own slot even if another runtime wears
	// the same label.
	permissionDeciderSlotKey string
	// launch is the executable identity the selected backend resolved from its
	// roster entry before any provider existed. It carries no JSON tag: it is
	// derived, never caller-supplied, and must not enter the spawn wire shape or
	// the idempotency parameter hash.
	launch backendlaunch.Spec
	// launchInput is the launch fields the selected roster entry declares, also
	// derived rather than caller-supplied: it lets a caller-gated surface tell a
	// configured launch from the one a backend resolves for itself.
	launchInput backendlaunch.Input
	// gated is the identity an MCP gate resolved and approved for this spawn. A
	// spawn carrying it starts with that identity instead of loading the roster
	// file a second time, so a rewrite between the gate and the exec cannot
	// change the launch. Derived rather than caller-supplied, and without a JSON
	// tag, so it never enters the spawn wire shape or the idempotency hash.
	gated *mcpLaunchDecision
	// resume carries the parameters only the resume path sets (resume.go).
	// The nested struct carries no JSON tag and json.Marshal skips unexported
	// fields, so none of it affects the idempotency parameter hash; each field
	// is documented on resumeSpawn.
	resume resumeSpawn
	// boundParent marks ParentRunID as the launch-declared conversation binding
	// an MCP surface forwarded, so the spawn requires a live binding of this
	// supervisor instead of adopting a record by that id. It carries no JSON tag
	// and is set only by SpawnMCP.
	boundParent bool
}

// resumeSpawn groups the spawn parameters only the resume path sets. Folding
// them into one struct keeps SpawnParams reading as one idea: everything
// outside resume is a spawn a caller can request directly.
//
// The struct is unexported and carries no JSON tag, so it never enters the
// idempotency parameter hash or the spawn wire shape.
type resumeSpawn struct {
	// runID is the public run id a resume's surface minted. The spawn result
	// echoes it, which is how a keyed replay reports the first run's id
	// instead of the retry's.
	runID string
	// labelReservation makes the spawn reserve Label even without an
	// idempotency key, matching the reservation a keyed spawn gets.
	labelReservation bool
	// implicitLabel permits the warm arm to keep the existing harness name.
	// A cold continuation uses its own follow-up label to avoid ambiguity
	// with the completed runtime's broker record.
	implicitLabel bool
	// mcpOrigin marks a resume an MCP surface drove. The cold arm gates the
	// inherited launch such a resume re-execs; a trusted caller's resume does
	// not pay for the extra read.
	mcpOrigin   bool
	messagingOn *bool
}

// parkAfterTurn reports whether a successful turn parks this run for a
// follow-up prompt. An omitted Park parks; an explicit false ends the run when
// its turn succeeds.
func (p SpawnParams) parkAfterTurn() bool { return p.Park == nil || *p.Park }

type SpawnResult struct {
	RuntimeID string `json:"runtime_id"`
	// RunID is the public run id the surface supplied, internal to the resume
	// path; it is not part of the spawn wire shape.
	RunID        string `json:"-"`
	Label        string `json:"-"`
	SessionID    string `json:"session_id"`
	OnEvent      string `json:"on_event"`
	SentinelFile string `json:"sentinel_file"`
	BrokerURL    string `json:"broker_url,omitempty"`
	// ParentToken is a broker run token minted for the parent run's channel
	// messaging: it authorizes against the parent run's broker, not the parent
	// broker server. The parent-link credential is a different secret —
	// stable.Config.BrokerParentToken / AVENOR_PARENT_BROKER_TOKEN — and must
	// never be plumbed through the spawn path in its place.
	ParentToken string `json:"parent_token,omitempty"`
	// ParentWarning explains why a hook-bound peer parent could not be attached
	// for lifecycle pushes (broker mismatch or unreachable/stale peer).
	ParentWarning string `json:"parent_warning,omitempty"`
	// AnswerToken is the credential for answering this run's pending
	// permission request. It is minted at spawn and returned only here, so the
	// run that spawned it holds the proof and a sibling does not: the parent
	// run id every sibling shares cannot serve, because they all know it.
	AnswerToken string `json:"answer_token,omitempty"`
	// CancelToken is the credential for cancelling this run: the same minted
	// secret, so the run that spawned it holds the only proof the supervisor
	// accepts and a sibling holding the parent run id cannot cancel it.
	CancelToken string `json:"cancel_token,omitempty"`
	// PromptToken is the credential for prompting this run: the same minted
	// secret, so only the spawner can steer, queue, or interrupt the child.
	PromptToken      string `json:"prompt_token,omitempty"`
	Agent            string `json:"agent,omitempty"`
	AgentProfile     string `json:"agent_profile,omitempty"`
	Model            string `json:"model,omitempty"`
	Backend          string `json:"backend,omitempty"`
	RosterFile       string `json:"roster_file,omitempty"`
	RosterEntry      string `json:"roster_entry,omitempty"`
	EffectiveAgent   string `json:"effective_agent,omitempty"`
	EffectiveModel   string `json:"effective_model,omitempty"`
	EffectiveBackend string `json:"effective_backend,omitempty"`
}

type permissionProviderLifecycle struct {
	provider                   runtime.Provider
	sessionID                  string
	answerCtx                  context.Context
	cancelAnswers              context.CancelFunc
	providerCalls              *cli.ProviderLifecycle
	turn                       *cli.ProviderTurn
	closing                    bool
	directAnswers              int
	directAnswersDone          chan struct{}
	permissionReservations     int
	permissionReservationsDone chan struct{}
}

type permissionProviderBinding struct {
	lifecycle *permissionProviderLifecycle
	turn      *cli.ProviderTurn
	sessionID string
	writer    *runtimeFanoutWriter
}

type directPermissionReservation struct {
	child     *childRuntime
	lifecycle *permissionProviderLifecycle
	turn      *cli.ProviderTurn
	sessionID string
	ctx       context.Context
	writer    *runtimeFanoutWriter
}

type childRuntime struct {
	id string
	// label is the display name the run was launched under. It is written
	// before the runtime is published and never rewritten: event metadata,
	// provider label environment and launch provenance describe the launch.
	label string
	// displayName is the run's current display name, the one messaging peers
	// see. A spawn sets it, applySessionName rewrites it, and the broker's
	// harness-name observer rewrites it — each under s.controlMu -> child.mu,
	// the locks List, RuntimeStatus and labelHolderLocked read it under.
	displayName      string
	agent            string
	agentProfile     string
	model            string
	thinking         string
	backend          string
	launchWrapper    []string
	launch           backendlaunch.Spec
	rosterFile       string
	rosterEntry      string
	effectiveBackend string
	effectiveAgent   string
	effectiveModel   string
	// persistedSessions records whether this runtime launched with a
	// persisted session store: the resume gate reads it so a persisted run
	// stays resumable even when the environment has since dropped the
	// opt-in.
	persistedSessions bool
	// persistChoice is the spawn request's tri-state persisted-session
	// choice (nil inherits the environment): phase attempts layer their
	// entry's choice under it — rosterconfig.MergePersistChoice — instead of
	// re-deriving from the resolved record, which is pinned to the run's
	// backend and would force a phase-selected pi attempt under a non-pi
	// run.
	persistChoice   *bool
	messagingChoice *bool
	messagingOn     bool
	// delegation records the spawn's opt-in to nested delegation tools. A
	// resume continues it, so a continued delegating run can still spawn.
	delegation bool
	// noPark records a spawn's opt-out of parking (park:false): a successful
	// turn ends the run instead of holding its backend for a follow-up
	// prompt. The zero value parks, so a run parks unless its spawn asked
	// otherwise. Immutable after construction.
	noPark   bool
	roster   *rosterconfig.Config
	parentID string // runtime ID of the parent agent, empty for top-level
	// parentRunID is the broker run ID of the spawning parent (conversation
	// binding, hook-bound peer, or nested parent runtime) that receives child
	// lifecycle notifications. Immutable after Spawn sets it; Spawn writes it
	// after publication, under child.mu, because status readers reach it from
	// the moment the child is registered.
	parentRunID string
	// parentLocal records that parentRunID belongs to this branch's own broker,
	// so its claim upward namespaces the parent even after the parent leaves
	// the live listing. Immutable after Spawn sets it.
	parentLocal       bool
	parentNotePending bool
	// notifiedTurnEnd, notifiedTerminal, and lastNotifiedPermID deduplicate
	// parent lifecycle pushes across parked turns, teardown, and repeated
	// permission events. Protected by child.mu.
	notifiedTurnEnd    bool
	notifiedTerminal   bool
	lastNotifiedPermID string
	// answerToken is this run's own permission-answer credential: a secret
	// minted at spawn and handed to the spawner alone, so answering an ask is
	// held to the run that created it rather than to an id its siblings share.
	answerToken        string
	children           []string // runtime IDs spawned by this runtime
	startedAt          int64
	provider           runtime.Provider
	session            runtime.Session
	eventWriter        cli.EventSink
	fileHandler        *permission.FileHandler
	derivedFileHandler bool
	autoApprove        bool
	permClaimTimeout   time.Duration
	// permissionDecider carries the resolved permission policy's decider;
	// nil means the runtime uses the ordinary permission resolver behavior.
	permissionDecider *workflow.PermissionDecider
	// modelDecider carries the resolved direct-model decider; nil means no
	// direct-model resolution. Mutually exclusive with permissionDecider.
	modelDecider *workflow.PermissionModelDecider
	// modelDeciderKey is the resolved API key for modelDecider's provider,
	// resolved once at spawn and held only here, in supervisor memory: it
	// never enters the pinned selection, snapshots, or status surfaces.
	modelDeciderKey string
	// task and taskFile carry the spawn prompt for the direct-model
	// permission decider's prompt context: what the node was dispatched to
	// do, so the decision can judge whether the request plainly serves it.
	task     string
	taskFile string
	// modelDeciderCalls counts the direct-model decision calls this runtime
	// has made; past maxModelDeciderCallsPerRuntime further requests stay
	// pending for a human, so a worker in a permission-gated loop cannot
	// generate unbounded billable calls.
	modelDeciderCalls int
	// routedPermissionRequests records request IDs whose pending permission
	// request already spawned a decider run, so a repeated request event
	// cannot spawn a second decider for the same request.
	routedPermissionRequests map[string]struct{}
	// permissionDeciderFailures counts failed decider spawns per request ID.
	// Past maxPermissionDeciderSpawnFailures the request keeps its routed
	// mark: no further spawns fire and the request stays pending for a human.
	permissionDeciderFailures map[string]int
	// permissionDeciderExhausted is surfaced in runtime status once any
	// request on this runtime exhausted its decider retries (harness decider
	// spawns or direct-model decision calls).
	permissionDeciderExhausted bool
	runID                      string
	dir                        string
	repo                       string
	onEvent                    string
	sentinelFile               string
	lifecycleCtx               context.Context
	cancelFn                   func()
	interruptFn                func()
	done                       chan struct{}
	doneOnce                   sync.Once
	runDoneOnce                sync.Once
	// runDone closes after the run goroutine finishes provider teardown and
	// post-completion work, including capacity release, or on rollback when
	// no run goroutine started. Cold resume waits for it before opening the
	// same session in another provider; tests join it before checking cleanup.
	runDone           chan struct{}
	exitCode          int
	promptCh          chan struct{}
	promptQueue       []string
	warmResumePending bool
	promptClaimed     bool
	// turnWaiters are wait_turn callers blocked on the runtime's next
	// running→idle transition. Each waiter registers a channel under child.mu;
	// settleTurnLocked closes them when the active turn settles, so a settle
	// can never be missed by a waiter that registered before it.
	turnWaiters []chan struct{}
	// lastStopReason mirrors the stop_reason of the most recent session.end
	// observed on this runtime's event path (runtimeFanoutWriter.writeLocked).
	lastStopReason string
	// lastErrorText mirrors the message of the most recent prompt error event
	// on the same path, bounded at capture. It is the provider error excerpt a
	// workflow attempt records beside its stop reason.
	lastErrorText string
	latestSeq     int64
	usage         map[string]any
	// finalOutput is a bounded status preview; fullFinalOutput is returned
	// only through the explicit result control method. Those two outlive the
	// turn that wrote them; turnOutputReported says the turn now settling is
	// the one that reported an output, so a notice never presents an earlier
	// turn's reply as this turn's result.
	finalOutput          string
	finalOutputTruncated bool
	fullFinalOutput      string
	turnOutputReported   bool
	// Per-runtime status mirror of control.Snapshot fields. Updated from the
	// event fanout so RuntimeStatus can surface phase, phase_label, and
	// pending_permission without consulting the shared ControlState (which
	// reflects only the most recent event across ALL runtimes).
	phase      runstate.Phase
	phaseLabel string
	// unknownPhases gates the one-line-per-value diagnostics for raw phase
	// values the fanout could not parse. The gate serializes its own state
	// with its internal lock; its Admit decisions are made inside
	// writeLocked's child.mu critical section (every writeLocked caller also
	// holds writeMu), next to the status mirror update it deduplicates. The
	// diagnostic is logged after every lock is released.
	unknownPhases     diagnote.Gate
	pendingPermission bool
	permission        map[string]any
	// runEnds records the sessions that already published a run-level terminal
	// end, so a run publishes at most one per session.
	runEnds       map[string]struct{}
	directAttempt *sessionAttempt
	// turnMu serializes this runtime's turn-bound work: warm admission
	// (admitWarmResume) and any turn-bound operation that holds the same
	// lock. It is per-runtime so a slow turn-bound operation on one
	// runtime cannot block another runtime's admission. It anchors the one
	// lock order shared across the supervisor, outermost to innermost:
	//
	//	child.turnMu -> child.writeMu -> s.controlMu -> child.mu -> broker st.Mu
	//
	// Every path that takes more than one of these locks takes them in that
	// order; admitWarmResume references this comment instead of restating it.
	turnMu sync.Mutex
	// idleWatchCancel and idleWatchDone are owned by the direct run goroutine.
	idleWatchCancel context.CancelFunc
	idleWatchDone   <-chan struct{}
	// The unprompted window is one parked period between attempts. It owns the
	// resolvers started for asks Avenor did not prompt, and the claims those
	// resolvers prepared, so the attempt that follows can end them before its
	// own claim path runs. Every field below is guarded by unpromptedMu.
	unpromptedMu     sync.Mutex
	unpromptedCtx    context.Context
	unpromptedCancel context.CancelFunc
	unpromptedClosed bool
	unpromptedCalls  sync.WaitGroup
	unpromptedClaims map[string]struct{}
	// lc is the closed lifecycle state owned by the pure machine
	// (runtime_lifecycle.go) and committed field by field by the adapter
	// (runtime_lifecycle_apply.go). Read it through the field-specific
	// predicates under the locks each reader already holds.
	lc                 lifecycleState
	mu                 sync.Mutex
	writeMu            sync.Mutex
	fanoutWriter       *runtimeFanoutWriter
	providerLifecycle  *permissionProviderLifecycle
	brokerToken        string // broker token for this run (mirrors StartOptions.BrokerToken)
	parentNotifyMu     sync.Mutex
	parentNotifyClosed bool
	parentNotifyWG     sync.WaitGroup

	directAnswers     int
	directAnswersDone chan struct{}

	// workflow execution identity. Populated by the workflow direct-run executor;
	// the supervisor attaches its own identity and callers cannot spoof it.
	workflowID   string
	nodeID       string
	activationID string
	attemptID    string
	// workflowMarkerLabel is the terminal marker label a loop or team child
	// stashed before exiting (the aggregate run result does not otherwise
	// reach the termination path). Empty for direct runs and marker-less
	// loop/team exits.
	workflowMarkerLabel string
	// permissionDeciderRun marks this runtime as a supervisor-spawned
	// permission decider: its single turn is terminal and teardown releases
	// its decider slot and scratch directory. Only decider spawns set it.
	permissionDeciderRun bool
	// permissionDeciderSlotKey is the decider concurrency-slot key this run
	// reserved, recorded so teardown releases exactly that reservation. It
	// equals the decider's label today; the permissionDeciderRun flag, not
	// this key, keeps an ordinary runtime with a decider's label from
	// releasing a slot. Empty for ordinary runs.
	permissionDeciderSlotKey string
	// onWorkflowTerminate records the terminal workflow attempt fact before the
	// child's runtime state is cleaned up. Nil for non-workflow direct runs.
	onWorkflowTerminate func(status workflow.AttemptStatus, stopReason, errorText string)

	// treeToken is the current tree-budget admission token held by this runtime.
	// It is non-empty while the runtime is actively executing a turn and empty
	// while parked between turns. Managed by runChild; released by complete()
	// as a safety net for terminal failure paths.
	treeToken string
	// treeBudgetRelease returns a token to the tree budget. Set by spawn when
	// admission is active. Nil in degraded mode (no tree budget).
	treeBudgetRelease func(token string)
}

type effectiveIdentity struct {
	Backend      string
	Agent        string
	Model        string
	AgentProfile string
	RosterFile   string
	RosterEntry  string
	// LaunchWrapper is the wrapper argv the owning process was launched
	// behind. It is part of the ownership record so a resume cannot hand a
	// session to a differently wrapped backend.
	LaunchWrapper []string
	// Launch is the executable identity the backend resolved from its roster
	// entry. It is part of the ownership record so a resume that resolves to a
	// different binary, args or settings path is rejected.
	Launch backendlaunch.Spec
}

type sessionIdentityEntry struct {
	identity effectiveIdentity
}

// sessionAttempt is the ownership token for one provider/session attempt.
// Ownership is deliberately independent of childRuntime.provider/session: team
// phases run in parallel and the child fields are only an aggregate status
// view, not an authority boundary.
type sessionAttempt struct {
	provider             runtime.Provider
	identity             effectiveIdentity
	provisionalID        string
	authoritativeID      string
	resumeID             string
	provisionalWasMapped bool
	rejected             bool
}

type workflowSession struct {
	SessionID string
	Identity  effectiveIdentity
	Sequence  uint64
}

type workflowSessionTracker struct {
	mu       sync.Mutex
	sequence uint64
	byPhase  map[string]workflowSession
}

func newWorkflowSessionTracker() *workflowSessionTracker {
	return &workflowSessionTracker{byPhase: make(map[string]workflowSession)}
}

func (t *workflowSessionTracker) remember(phaseName, sessionID string, identity effectiveIdentity) {
	if sessionID == "" {
		return
	}
	t.mu.Lock()
	t.sequence++
	t.byPhase[phaseName] = workflowSession{SessionID: sessionID, Identity: identity, Sequence: t.sequence}
	t.mu.Unlock()
}

func (t *workflowSessionTracker) latest() (workflowSession, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var latest workflowSession
	for _, session := range t.byPhase {
		if session.Sequence > latest.Sequence {
			latest = session
		}
	}
	return latest, latest.Sequence != 0
}

func (t *workflowSessionTracker) final(groups ...[]phaseconfig.Phase) (workflowSession, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, phases := range groups {
		for i := len(phases) - 1; i >= 0; i-- {
			if session, ok := t.byPhase[phases[i].Name]; ok {
				return session, true
			}
		}
	}
	return workflowSession{}, false
}

type pendingChildQuestion struct {
	requestID string
	timer     *time.Timer
}

type handledChildQuestion struct {
	requestID string
	at        time.Time
}

// testHooks holds test-only seams used by tests to deterministically
// interleave commands with the supervisor's read windows. Every hook must be
// set before the goroutine that reads it starts (the workflow startup
// barrier or the loop's launch): the goroutines read hook fields without
// locking, and the set happens before the launching goroutine statement.
type testHooks struct {
	// controllerStatusPreNextPoll, when non-nil (set by tests), runs after
	// the controller record is read but before the next-poll re-read so a
	// test can corrupt the snapshot inside that window deterministically.
	// nil in production.
	controllerStatusPreNextPoll func()
	// afterBeginDispatch, when non-nil (set by tests), runs in
	// dispatchWorkflowNode after the attempt intent is committed and before the
	// executor starts the attempt's runtime, with the committed attempt ID, so a
	// test can interleave a workflow command into that window deterministically.
	// nil in production.
	afterBeginDispatch func(attemptID string)
	// beforeAttemptRegistration, when non-nil (set by tests), runs in
	// spawnReserved for a workflow attempt after every dispatch-side step and
	// immediately before the registration critical section that publishes the
	// child and reads its instance status, so a test can interleave a workflow
	// command into that window deterministically. nil in production.
	beforeAttemptRegistration func(attemptID string)
	// insideAttemptRegistration, when non-nil (set by tests), runs in
	// spawnReserved for a workflow attempt while the registration lock is held.
	// The refusal reads run outside the lock, so a test commits a cancel here
	// to pin the gap coverage: the commit is invisible to both reads and must
	// be caught by the post-publication re-read (or, after it, by the cancel
	// surface's own snapshot finding the published child). nil in production.
	insideAttemptRegistration func(attemptID string)
	// afterAttemptSpawn, when non-nil (set by tests), runs in a workflow
	// executor right after the attempt's runtime is spawned, with its runtime
	// ID, so a test can let the runtime finish before Dispatch returns.
	afterAttemptSpawn func(runtimeID string)
	// completeAutoPre, when non-nil (set by tests), runs immediately before
	// the supervisor issues a node's auto-completion command. A non-nil error
	// stands in for that command failing. nil in production.
	completeAutoPre func() error
	// leaseSweepPost, when non-nil (set by tests), runs after every live
	// lease-expiry sweep tick with its summary. nil in production.
	leaseSweepPost func(summary workflow.LeaseExpirySummary)
	// leaseSweepTick, when non-nil (set by tests), replaces the sweep loop's
	// real ticker: the loop waits on this channel instead, so a test steps
	// sweeps explicitly and no tick ever fires on its own. nil in production.
	leaseSweepTick <-chan time.Time
	// leaseSweepLoopStart, when non-nil (set by tests), runs in
	// startLeaseSweepLoop immediately before the loop goroutine launches, so a
	// test can assert structurally that no loop was started. nil in production.
	leaseSweepLoopStart func()
	// workflowNow, when non-nil (set by tests before the workflow startup
	// barrier), becomes the workflow manager's lease-liveness clock (lease
	// claims, heartbeat renewals, and stale-lease sweeps). nil in production.
	workflowNow func() time.Time
	// lifecycleTransitionFailure, when non-nil (set by tests), is consulted by
	// the lifecycle transaction before the machine validates a signal: a true
	// return rejects the transition exactly like an illegal one (unchanged
	// state, no effects), so a test can drive the fault fail-safe at a chosen
	// site. nil in production.
	lifecycleTransitionFailure func(site signalKind) bool
	// directCleanupPost, when non-nil (set by tests before the goroutine that
	// runs the cleanup starts), runs inside a delivered direct answer's cleanup
	// after the request state is removed and before the claim is resolved. The
	// cleanup's control lock is held and the router lock is not. nil in
	// production.
	directCleanupPost func()
	// warmAdmissionAfterReservation runs after artifact reservation and
	// before the admission locks, so a test can send a broker message that
	// the pending check must catch. Set before admission; nil in production.
	warmAdmissionAfterReservation func()
	// warmResumePermissionHandler, when non-nil (set by tests before the
	// admission call), replaces the derived permission handler parse during
	// warm-resume artifact reservation so a test can force the pre-install
	// validation failure. nil in production.
	warmResumePermissionHandler func(sentinel string) (*permission.FileHandler, error)
}

type Supervisor struct {
	config  Config
	runID   string
	control *control.ControlServer
	// idempotency gates retried spawns on their idempotency key so a retry
	// never starts a second runtime.
	idempotency *idempotencyStore
	// workflowOnce runs the startup barrier exactly once and publishes its
	// retained results below; reads after workflowOnce.Do are safe.
	workflowOnce        sync.Once
	workflowMgr         *workflow.Manager
	workflowBarrierErr  error
	workflowControllers *workflowcontroller.ControllerStore
	// workflowAdapters is the immutable adapter manifest registry loaded at
	// startup and on every enable; nil when no directory loaded (every
	// adapter reports unavailable).
	workflowAdapters atomic.Pointer[workflowcontroller.AdapterRegistry]
	// controllerLoopsMu guards controllerLoops and loopsStopped: one
	// leader-loop handle per enabled controller id in this process.
	controllerLoopsMu sync.Mutex
	controllerLoops   map[string]*controllerLoop
	loopsStopped      bool
	// workflowControllerMu serializes the enable/disable handler bodies so the
	// in-process loop state always matches the last persisted desired state.
	workflowControllerMu sync.Mutex
	// controllerRenewInterval is the leader loop's renew cadence; defaults to
	// workflowcontroller.RenewInterval.
	controllerRenewInterval time.Duration
	// candidateRefreshMu guards lastCandidateRebuild and
	// candidateRefreshWindow: the supervisor-wide share of candidate-index
	// rebuilds across every controller's runner deps. candidateRefreshWindow
	// matches the runner's anti-entropy interval so a tick's N enabled
	// controllers cause one catalog scan instead of N.
	candidateRefreshMu     sync.Mutex
	lastCandidateRebuild   time.Time
	candidateRefreshWindow time.Duration
	// candidateRebuilds counts every candidate-index rebuild performed by
	// stableRunnerDeps.Refresh (test instrumentation).
	candidateRebuilds atomic.Int64
	// lifecycleErrors counts every illegal lifecycle transition reported by
	// the lifecycle machine; it must be zero after teardown.
	lifecycleErrors atomic.Int64
	// controllerPollBaseDelay is the interval before a parked gate's first
	// adapter poll; defaults to 30s. Tests shorten it.
	controllerPollBaseDelay time.Duration
	// testHooks holds seams set only by tests. nil in production; tests set
	// them on the instance they drive to make concurrent commands land
	// deterministically inside read–commit windows.
	testHooks testHooks
	// leaseSweepMu guards leaseSweepStop, leaseSweepDone, and
	// leaseSweepStopped: the single live lease-expiry sweep goroutine started
	// once the workflow startup barrier succeeds and stopped on shutdown. Once
	// stopped, the sweep never starts again, so a lazy barrier that completes
	// during shutdown cannot launch a loop the shutdown join already passed.
	leaseSweepMu      sync.Mutex
	leaseSweepStop    chan struct{}
	leaseSweepDone    chan struct{}
	leaseSweepStopped bool
	// errWriter is the diagnostics writer: Config.Stderr when set, else the
	// process stderr. Set once at construction and only read afterwards, so
	// goroutines can use it without synchronization.
	errWriter io.Writer
	state     *control.ControlState
	controlMu sync.Mutex
	runtimes  map[string]*childRuntime
	nextID    int
	// outstandingReservations counts admission reservations that hold a local
	// slot but have not yet converted into a registered runtime. Guarded by
	// controlMu; the local capacity limit is enforced against active runtimes
	// plus this count.
	outstandingReservations int
	shuttingDown            bool
	shutdownCh              chan struct{}
	shutdownChOnce          sync.Once
	// heartbeatMu guards heartbeats, the registry of live executor lease
	// heartbeat goroutines stopped on supervisor shutdown.
	heartbeatMu     sync.Mutex
	heartbeats      map[*leaseHeartbeat]struct{}
	runtimeActivity chan struct{}
	// runtimeActivityAt is the last spawn or completion, in Unix nanoseconds.
	// The idle timer measures its window from it rather than from the moment
	// the loop happens to observe the last runtime end.
	runtimeActivityAt atomic.Int64
	childQuestionSeq  int
	pendingQuestions  map[string]pendingChildQuestion // child runtime ID -> pending question
	handledQuestions  map[string]handledChildQuestion // child runtime ID -> latest reserved or handled request
	// childQuestionTimeout is the deadline for a parent to answer a child's
	// question before the child is prompted to continue on its own.
	childQuestionTimeout          time.Duration
	childQuestionTimeoutDefaulted bool
	httpServer                    *control.HTTPDebugServer
	// permissions owns supervisor-level permission routing state, decider
	// accounting and the provider bindings direct answers target.
	permissions         *permissionRouter
	httpServers         map[string]*managedHTTPServer // dir → ready server
	httpStarting        map[string]struct{}           // dirs with a start in flight
	httpShutdownStarted bool
	httpServerMu        sync.Mutex
	httpServerCond      *sync.Cond
	fileSnapshots       map[string][]string // runtimeID → pre-run file list for output detection
	fileSnapMu          sync.Mutex
	broker              *broker.Broker
	// brokerIdentity is this supervisor's stable identity, which the broker mints
	// run records under: the control socket path plus this host, so a restart
	// comes back as the same supervisor and adopts the records its predecessor
	// minted. It is the same value the parent link registers as its branch ID.
	brokerIdentity string
	// brokerStartErr is the error the broker bind produced at construction. An
	// explicitly configured BrokerAddr makes it fatal in Run; the default bind
	// stays optional.
	brokerStartErr error
	// brokerStopOnce makes broker, messaging and parent-link teardown run once,
	// whether Run exits through shutdown or through a startup failure.
	brokerStopOnce sync.Once
	// brokerURLPath and brokerURLValue are the discovery record Run published
	// and the URL it holds, so shutdown removes only this supervisor's record.
	brokerURLPath  string
	brokerURLValue string
	// brokerAdvertisedURL is Config.BrokerAdvertiseURL in canonical form, or
	// empty when the bound address is what gets advertised. brokerURLErr is the
	// first operator-supplied URL a peer could not post to (the advertise URL,
	// then the parent URL); Run treats it as fatal, because falling back to a
	// substituted address would register and publish one the operator replaced
	// on purpose.
	brokerAdvertisedURL string
	brokerURLErr        error
	// messaging is the supervisor's own transport over the broker's ask store.
	// It is the only transport the supervisor closes, and it never outlives
	// the broker.
	messaging messaging.Transport
	// messageBinds is the one authority on which broker run each bound
	// conversation (host + native session pair) acts as.
	messageBindMu  sync.Mutex
	messageBinds   map[messageBindKey]string
	mintBoundRunID func() string
	// parentLink is the broker hierarchy this supervisor participates in, nil
	// when no parent broker is configured. parentLinkStop cancels its
	// re-registration loop on shutdown, before the claim is retracted.
	parentLink     *parentlink.Messenger
	parentLinkStop context.CancelFunc
	// brokerHub installs the parent link even before any branch enrolls.
	brokerHub                    bool
	brokerRunID                  string
	brokerToken                  string
	brokerRunMu                  sync.Mutex
	newProviderFunc              func(startOpts runtime.StartOptions, backend string) (runtime.Provider, error)
	sessionIdentityMu            sync.RWMutex
	sessionIdentities            map[string]sessionIdentityEntry
	sessionOwners                map[string]*sessionAttempt
	beforeChildWriterCloseWait   func()
	beforeChildProviderCloseWait func()
	afterShutdownAdmissionClosed func()

	// Tree-scoped admission controller. Nil when the budget could not be
	// created or opened (degraded mode: only the local MaxRuntimes limit is
	// enforced). Protected by treeBudgetMu for the reaper goroutine.
	treeBudgetMu   sync.Mutex
	treeBudget     *admission.Budget
	treeBudgetErr  string // non-empty when the optional budget is unavailable
	reaperStop     chan struct{}
	reaperDone     chan struct{}
	reaperInterval time.Duration
	// Artifact retention keeps this supervisor's run directory fresh and prunes
	// stale ones. artifactPruneInterval is the tick, shortened by tests;
	// artifactRetentionStop and artifactRetentionDone join the goroutine Run
	// starts and stops.
	artifactPruneInterval time.Duration
	artifactRetentionStop chan struct{}
	artifactRetentionDone chan struct{}
	// Retention reports a broken root once and a denied path once: the prune runs
	// hourly, so the same failure would otherwise repeat forever.
	artifactRootWarn       sync.Once
	artifactPermissionMu   sync.Mutex
	artifactPermissionWarn map[string]struct{}
	// capacityMu guards capacityCh, a broadcast channel closed (and replaced) on
	// every tree-budget release so callers waiting for capacity can retry. It
	// does not schedule or prioritize work.
	capacityMu sync.Mutex
	capacityCh chan struct{}
	// capacitySubMu guards capacitySubs, a coalescing fan-out of buffered(1)
	// wake channels notified on every capacity change.
	capacitySubMu sync.Mutex
	capacitySubs  []chan struct{}
}

func NewSupervisor(cfg Config) *Supervisor {
	runID := cli.GenerateRunID()
	state := control.NewState(runID, "", 0)
	// The owner capability is generated before the control server is built so
	// construction, not the first mutation, fixes who may control this process.
	owner, err := control.GenerateOwnerCapability()
	if err != nil {
		panic("avenor: failed to generate owner capability: " + err.Error())
	}
	sup := &Supervisor{
		config:                  cfg,
		runID:                   runID,
		state:                   state,
		control:                 control.NewServer(state, owner),
		idempotency:             newIdempotencyStore(cfg.IdempotencyCapacity),
		runtimes:                map[string]*childRuntime{},
		controllerLoops:         map[string]*controllerLoop{},
		controllerRenewInterval: workflowcontroller.RenewInterval,
		candidateRefreshWindow:  workflowcontroller.DefaultAntiEntropy,
		shutdownCh:              make(chan struct{}),
		runtimeActivity:         make(chan struct{}, 1),
		pendingQuestions:        map[string]pendingChildQuestion{},
		handledQuestions:        map[string]handledChildQuestion{},
		childQuestionTimeout:    cfg.ChildQuestionTimeout,
		reaperInterval:          5 * time.Second,
		artifactPruneInterval:   time.Hour,
		artifactPermissionWarn:  map[string]struct{}{},
		httpServers:             map[string]*managedHTTPServer{},
		httpStarting:            map[string]struct{}{},
		fileSnapshots:           map[string][]string{},
		sessionIdentities:       map[string]sessionIdentityEntry{},
		sessionOwners:           map[string]*sessionAttempt{},
		heartbeats:              map[*leaseHeartbeat]struct{}{},
		errWriter:               cfg.Stderr,
	}
	sup.broker = broker.New("")
	switch {
	case cfg.BrokerParentURL != "":
		sup.broker.ConfigureGroups(broker.GroupRoleLinkedBranch, "")
	case cfg.BrokerGroupsSnapshotPath != "":
		sup.broker.ConfigureGroups(broker.GroupRoleHub, cfg.BrokerGroupsSnapshotPath)
	}
	sup.brokerIdentity = parentlink.LocalBranchID(cfg.ControlSocket)
	sup.broker.SetIdentity(sup.brokerIdentity)
	sup.brokerAdvertisedURL, sup.brokerURLErr = messaging.ParseBrokerURL(cfg.BrokerAdvertiseURL)
	if sup.brokerURLErr != nil {
		sup.brokerURLErr = fmt.Errorf("broker advertise URL: %w", sup.brokerURLErr)
	}
	// The parent URL is parsed here, not at relay time, so a typo surfaces as a
	// start_failed with the offending value instead of a branch that silently
	// never registers with its parent. Empty stays allowed: no parent URL means
	// a standalone broker.
	if _, err := messaging.ParseBrokerURL(cfg.BrokerParentURL); err != nil && sup.brokerURLErr == nil {
		sup.brokerURLErr = fmt.Errorf("broker parent URL: %w", err)
	}
	sup.broker.SetLocalNode(shortHost(sup.hostname()))
	if cfg.BrokerObserverToken != "" {
		sup.broker.SetObserverToken(cfg.BrokerObserverToken)
	}
	if cfg.BrokerOperatorToken != "" {
		sup.broker.SetOperatorToken(cfg.BrokerOperatorToken)
	}
	if cfg.BrokerAdminToken != "" || cfg.BrokerLinkStatePath != "" {
		auth, err := sup.configureBrokerEnrollment(cfg.BrokerAdminToken, cfg.BrokerLinkStatePath)
		if err != nil && sup.brokerURLErr == nil {
			sup.brokerURLErr = err
		}
		if err == nil {
			sup.broker.SetNodeAuthenticator(auth)
			sup.brokerHub = true
		}
	}
	if sup.brokerURLErr == nil && sup.startBroker(cfg.BrokerAddr) {
		sup.messageBinds = make(map[messageBindKey]string)
		sup.mintBoundRunID = func() string { return uuid.New().String() }
		// Register the supervisor run eagerly so sub-agents can target it for
		// asks before the host performs any outbound broker call. Without this,
		// a child asking its parent first would fail "to run not found".
		sup.registerBrokerRun()
		// Both the in-process transport and the HTTP router read this store,
		// so an ask the supervisor makes is the same ask a child can answer
		// over HTTP. The transport enters the broker's messaging seam at call
		// time, so a messenger installed after this point is still reached.
		sup.messaging = sup.broker.MessengerTransport()
		// POST /rename decides nothing itself: it forwards the authenticated
		// caller and the optional target to the one authority.
		sup.broker.SetRenameHandler(func(callerRunID, sessionID, name string, asDefault bool) (messaging.RenameResult, error) {
			return sup.sessionRename(messaging.Caller{Kind: messaging.CallerBroker, RunID: callerRunID}, sessionID, name, asDefault)
		})
		// The harness writes a session name straight to the broker's own label
		// half. The runtime copy follows it under the same locks /rename writes
		// under, so status and label reservation read the resolved name the
		// broker does however the name was set.
		sup.broker.SetHarnessNameObserver(func(runID, name string) {
			sup.controlMu.Lock()
			defer sup.controlMu.Unlock()
			if child := sup.runtimes[runID]; child != nil {
				child.mu.Lock()
				child.displayName = sup.broker.DisplayName(runID)
				child.mu.Unlock()
			}
		})
		// A value Run rejects must not seed a link that would retry its
		// registration against a parent that refuses it.
		if sup.ephemeralAdvertiseRefusal() == "" {
			sup.installParentLink()
		}
	}
	sup.httpServerCond = sync.NewCond(&sup.httpServerMu)
	sup.capacityCh = make(chan struct{})
	if sup.childQuestionTimeout <= 0 {
		sup.childQuestionTimeout = 120 * time.Second
		sup.childQuestionTimeoutDefaulted = true
	}
	sup.control.SetStableHandler(sup)
	sup.control.SetWorkflowHandler(lazyWorkflowHandler{sup})
	sup.control.SetWorkflowControllerHandler(sup)
	sup.newProviderFunc = factory.NewProvider
	sup.permissions = newPermissionRouter(supervisorPermissionHost{sup: sup}, sup.control, &sup.testHooks)
	sup.initTreeBudget()
	return sup
}

// startBroker reports whether the broker is serving. Run treats an explicit
// bind failure as fatal, but permits local runs without the default broker.
func (s *Supervisor) startBroker(addr string) bool {
	if err := s.broker.StartOn(addr); err != nil {
		s.brokerStartErr = err
		return false
	}
	return true
}

// stopBroker tears down the broker and the transports built on it, exactly once
// however Run exits. The parent link stops first so a branch retracts its claim
// before its broker stops serving.
func (s *Supervisor) stopBroker() {
	s.brokerStopOnce.Do(func() {
		if s.parentLinkStop != nil {
			s.parentLinkStop()
		}
		if s.parentLink != nil {
			_ = s.parentLink.Close()
		}
		if s.broker != nil {
			if err := s.broker.Stop(); err != nil {
				fmt.Fprintf(s.stderrWriter(), "avenor stable: stop broker: %v\n", err)
			}
		}
		if s.messaging != nil {
			_ = s.messaging.Close()
		}
	})
}

// stderrWriter returns the writer supervisor diagnostics are reported to:
// Config.Stderr when set, else the process stderr.
func (s *Supervisor) stderrWriter() io.Writer {
	if s.errWriter != nil {
		return s.errWriter
	}
	return os.Stderr
}
func (s *Supervisor) Run() (exitCode int) {
	// NewSupervisor initializes root admission before the control socket is
	// bound. Close it on every exit, including a control-server start failure.
	defer s.closeTreeBudget()
	// A startup failure after NewSupervisor must not leave the broker listener,
	// its prune loop, or the parent link running.
	defer s.stopBroker()

	// Operators must be able to tell the effective child question timeout
	// and whether it was explicitly configured or defaulted.
	source := "configured"
	if s.childQuestionTimeoutDefaulted {
		source = "default"
	}
	fmt.Fprintf(s.stderrWriter(), "avenor stable: child question timeout %s (%s)\n", s.childQuestionTimeout, source)

	var reason string
	defer func() {
		if r := recover(); r != nil {
			s.writeTombstone("crashed")
			panic(r)
		}
		if reason != "" {
			s.writeTombstone(reason)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if s.brokerURLErr != nil {
		fmt.Fprintf(s.stderrWriter(), "avenor stable: %v\n", s.brokerURLErr)
		reason = "start_failed"
		return 1
	}

	// An advertised URL only makes sense over a listener the operator named:
	// an ephemeral bind chooses a port the advertised URL hides, so a TLS
	// terminator could not be pointed at it and a parent relay could not back
	// it. Refuse the combination the way a wildcard bind is refused.
	if refusal := s.ephemeralAdvertiseRefusal(); refusal != "" {
		fmt.Fprintf(s.stderrWriter(), "avenor stable: %s; set a concrete --broker-addr (e.g. 127.0.0.1:8787) together with --broker-advertise-url or %s\n", refusal, token.EnvBrokerAdvertiseURL)
		reason = "start_failed"
		return 1
	}

	if s.brokerStartErr != nil {
		if s.config.BrokerAddr != "" {
			// The operator asked for this listener: a silent fallback to no
			// broker would leave the published hub URL missing or stale.
			fmt.Fprintf(s.stderrWriter(), "avenor stable: %v\n", s.brokerStartErr)
			reason = "start_failed"
			return 1
		}
		fmt.Fprintf(s.stderrWriter(), "avenor stable: broker unavailable; broker messaging disabled: %v\n", s.brokerStartErr)
	}

	if err := s.control.Start(s.config.ControlSocket); err != nil {
		fmt.Fprintf(s.stderrWriter(), "avenor stable: start control server: %v\n", err)
		reason = "start_failed"
		return 1
	}
	defer func() {
		if err := s.control.Stop(); err != nil {
			fmt.Fprintf(s.stderrWriter(), "avenor stable: stop control server: %v\n", err)
			if exitCode == 0 {
				exitCode = 1
			}
		}
	}()

	// Only the owner of the control socket may publish its broker's address, so
	// a competing supervisor cannot advertise over a live one.
	if err := s.publishBrokerURL(); err != nil {
		fmt.Fprintf(s.stderrWriter(), "avenor stable: %v\n", err)
		reason = "start_failed"
		return 1
	}
	defer s.removeBrokerURL()

	if s.config.HTTPDebug != "" {
		var err error
		s.httpServer, err = control.NewHTTPDebugServer(s.config.HTTPDebug, s.control)
		if err != nil {
			fmt.Fprintf(s.stderrWriter(), "avenor stable: start http debug: %v\n", err)
			reason = "start_failed"
			return 1
		}
		s.httpServer.SetStableAdapter(s)
		if err := s.httpServer.Start(); err != nil {
			fmt.Fprintf(s.stderrWriter(), "avenor stable: start http debug: %v\n", err)
			reason = "start_failed"
			return 1
		}
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = s.httpServer.Stop(shutdownCtx)
		}()
	}

	// lastActivity anchors the idle window before the first runtime acts.
	lastActivity := time.Now()

	s.startReaper()
	defer s.stopReaper()
	defer s.stopControllerLoops()

	// Artifact retention keeps this supervisor's run directory fresh and prunes
	// the run directories of supervisors that are gone. The first pass runs off
	// the startup path so a large tree never delays the control socket.
	s.startArtifactRetention()
	defer s.stopArtifactRetention()

	// Exactly-once startup barrier: when durable workflow or controller state
	// already exists, recover it before any leader activity; otherwise the
	// barrier runs lazily on the first workflow RPC or controller command.
	if root := resolveWorkflowRoot(s.config.WorkflowRoot); hasExistingWorkflowState(root) {
		s.workflowOnce.Do(s.runWorkflowStartupBarrier)
	}

	for {
		if at := s.lastRuntimeActivity(); at.After(lastActivity) {
			lastActivity = at
		}
		idleCh := idleCheck(s.config.IdleTimeout, s.liveRuntimeCount(), lastActivity)
		select {
		case <-ctx.Done():
			reason = "signal"
			return s.shutdown("graceful")
		case <-s.shutdownCh:
			reason = "shutdown"
			return s.shutdown("graceful")
		case <-idleCh:
			// The timer may have fired in the same iteration that a spawn or a
			// completion made pending: only a supervisor that is still idle
			// expires.
			if s.liveRuntimeCount() > 0 || s.lastRuntimeActivity().After(lastActivity) {
				continue
			}
			reason = "idle"
			return s.shutdown("graceful")
		case <-s.runtimeActivity:
			continue
		}
	}
}

// initTreeBudget creates or joins the tree-scoped admission budget. A root
// supervisor (TreeBudgetFile empty) creates a new budget file in
// Avenor-owned runtime state. A nested supervisor (TreeBudgetFile set) opens
// the existing file to share the root's capacity. Failure is non-fatal: the
// supervisor continues with only its local MaxRuntimes limit enforced.
func (s *Supervisor) initTreeBudget() {
	path := s.config.TreeBudgetFile
	var (
		budget *admission.Budget
		err    error
	)
	if path == "" {
		budget, err = admission.CreateRootInRuntimeState(s.config.MaxTreeBudget)
	} else {
		budget, err = admission.Open(path)
	}
	if err != nil {
		action := "create"
		if path != "" {
			action = "join"
		}
		message := fmt.Sprintf("%s tree budget: %v", action, err)
		s.treeBudgetMu.Lock()
		s.treeBudgetErr = message
		s.treeBudgetMu.Unlock()
		// Admission is optional: preserve the local per-supervisor limit when
		// cross-process coordination state is unavailable, but make the weaker
		// guarantee visible through stderr and tree_budget status.
		fmt.Fprintf(s.stderrWriter(), "avenor stable: tree budget unavailable; using degraded local-only mode: %s\n", message)
		return
	}
	budget.AddNotifier(s.signalCapacityChange)
	s.treeBudgetMu.Lock()
	s.treeBudget = budget
	s.treeBudgetErr = ""
	s.treeBudgetMu.Unlock()
}

// closeTreeBudget closes the active budget. Closing a root also removes its
// Avenor-owned runtime-state file; nested supervisors only release their file
// handle. It is safe to call repeatedly.
func (s *Supervisor) closeTreeBudget() {
	s.treeBudgetMu.Lock()
	budget := s.treeBudget
	s.treeBudget = nil
	s.treeBudgetMu.Unlock()
	if budget != nil {
		_ = budget.Close()
	}
	s.signalCapacityChange()
}

// TreeBudgetPath returns the path of the tree budget file, or empty when no
// budget is active. The root command entry point sets AVENOR_TREE_BUDGET to
// this value so descendant processes inherit the tree identity.
func (s *Supervisor) TreeBudgetPath() string {
	s.treeBudgetMu.Lock()
	defer s.treeBudgetMu.Unlock()
	if s.treeBudget == nil {
		return ""
	}
	return s.treeBudget.Path()
}

// TreeBudgetStatus implements control.StableHandler and returns a
// diagnostic snapshot of the optional tree-scoped admission budget.
func (s *Supervisor) TreeBudgetStatus() any {
	s.treeBudgetMu.Lock()
	defer s.treeBudgetMu.Unlock()
	if s.treeBudget == nil {
		return map[string]any{
			"active":   0,
			"capacity": 0,
			"root_id":  "",
			"mode":     "degraded",
			"reason":   s.treeBudgetErr,
		}
	}
	active, capacity, rootID := s.treeBudget.Status()
	return map[string]any{
		"active":   active,
		"capacity": capacity,
		"root_id":  rootID,
		"mode":     "active",
	}
}

// startReaper launches a background goroutine that periodically reclaims
// capacity held by dead descendant processes. It runs only while the
// supervisor is active and stops before Run returns.
func (s *Supervisor) startReaper() {
	s.treeBudgetMu.Lock()
	if s.treeBudget == nil {
		s.treeBudgetMu.Unlock()
		return
	}
	s.reaperStop = make(chan struct{})
	s.reaperDone = make(chan struct{})
	stop := s.reaperStop
	s.treeBudgetMu.Unlock()
	go s.reapLoop(stop)
}

func (s *Supervisor) reapLoop(stop <-chan struct{}) {
	defer close(s.reaperDone)
	ticker := time.NewTicker(s.reaperInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			s.treeBudgetMu.Lock()
			budget := s.treeBudget
			s.treeBudgetMu.Unlock()
			if budget == nil {
				return
			}
			if budget.Reap() > 0 {
				s.signalCapacityChange()
			}
		}
	}
}

// stopReaper halts the background reaper and waits for it to exit.
func (s *Supervisor) stopReaper() {
	s.treeBudgetMu.Lock()
	stop := s.reaperStop
	s.reaperStop = nil
	s.treeBudgetMu.Unlock()
	if stop == nil {
		return
	}
	close(stop)
	<-s.reaperDone
}

// startLeaseSweepLoop launches the single live lease-expiry sweep goroutine.
// Call only after the workflow startup barrier has succeeded and only when
// Config.WorkflowLeaseSweepInterval is positive.
func (s *Supervisor) startLeaseSweepLoop() {
	s.leaseSweepMu.Lock()
	defer s.leaseSweepMu.Unlock()
	if s.leaseSweepStop != nil || s.leaseSweepStopped {
		return
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	s.leaseSweepStop = stop
	s.leaseSweepDone = done
	if s.testHooks.leaseSweepLoopStart != nil {
		s.testHooks.leaseSweepLoopStart()
	}
	go s.leaseSweepLoop(s.config.WorkflowLeaseSweepInterval, stop, done)
}

// leaseSweepLoop runs Manager.ExpireStaleLeases on its ticker until stopped.
// An expired dead lease lands through the manager's change notification, so
// the controller wakes and re-dispatches without waiting for its anti-entropy
// cadence. Sweep errors are logged, never fatal: the next tick retries. When
// testHooks.leaseSweepTick is set, the test's channel replaces the ticker so
// a test steps every sweep explicitly.
func (s *Supervisor) leaseSweepLoop(interval time.Duration, stop, done chan struct{}) {
	defer close(done)
	var ticker *time.Ticker
	var tickC <-chan time.Time
	if s.testHooks.leaseSweepTick != nil {
		tickC = s.testHooks.leaseSweepTick
	} else {
		ticker = time.NewTicker(interval)
		defer ticker.Stop()
		tickC = ticker.C
	}
	for {
		select {
		case <-stop:
			return
		case <-s.shutdownCh:
			return
		case <-tickC:
		}
		summary, err := s.workflowMgr.ExpireStaleLeases()
		if err != nil {
			log.Printf("workflow: live lease sweep failed: %v", err)
		} else if summary.Expired > 0 || len(summary.Errors) > 0 {
			log.Printf("workflow: live lease sweep: expired=%d retained=%d errors=%d",
				summary.Expired, summary.Retained, len(summary.Errors))
		}
		if s.testHooks.leaseSweepPost != nil {
			s.testHooks.leaseSweepPost(summary)
		}
	}
}

// leaseSweepRunning reports whether the live lease-expiry sweep loop is
// running: the barrier succeeded, the interval is positive, and it has not
// been stopped.
func (s *Supervisor) leaseSweepRunning() bool {
	s.leaseSweepMu.Lock()
	defer s.leaseSweepMu.Unlock()
	return s.leaseSweepStop != nil
}

// stopLeaseSweep halts the live lease-expiry sweep goroutine and waits for it
// to exit, so no sweep outlives Shutdown.
func (s *Supervisor) stopLeaseSweep() {
	s.leaseSweepMu.Lock()
	s.leaseSweepStopped = true
	stop, done := s.leaseSweepStop, s.leaseSweepDone
	s.leaseSweepStop = nil
	s.leaseSweepMu.Unlock()
	if stop == nil {
		return
	}
	close(stop)
	<-done
}

// signalCapacityChange wakes callers waiting in WaitForCapacity. It does not
// choose which caller runs next; it only notifies that capacity may be
// available.
func (s *Supervisor) signalCapacityChange() {
	s.capacityMu.Lock()
	if s.capacityCh != nil {
		close(s.capacityCh)
	}
	s.capacityCh = make(chan struct{})
	s.capacityMu.Unlock()
	s.notifyCapacitySubscribers()
}

// notifyCapacitySubscribers performs a non-blocking send to every capacity
// change subscriber. A subscriber that falls behind coalesces to a single
// signal. It never fails or blocks the caller.
func (s *Supervisor) notifyCapacitySubscribers() {
	s.capacitySubMu.Lock()
	defer s.capacitySubMu.Unlock()
	for _, ch := range s.capacitySubs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// SubscribeCapacityChanges returns a coalescing wake channel and a cancel
// func, notified whenever admission capacity may have changed. Hints only.
func (s *Supervisor) SubscribeCapacityChanges() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	s.capacitySubMu.Lock()
	s.capacitySubs = append(s.capacitySubs, ch)
	s.capacitySubMu.Unlock()
	cancel := func() {
		s.capacitySubMu.Lock()
		defer s.capacitySubMu.Unlock()
		for i, c := range s.capacitySubs {
			if c == ch {
				s.capacitySubs = append(s.capacitySubs[:i], s.capacitySubs[i+1:]...)
				break
			}
		}
	}
	return ch, cancel
}

// acquireTreeAdmission reserves one tree-budget slot. It returns an empty
// token (no-op) when no tree budget is active (degraded mode) or a non-empty
// token on success. A tree-exhaustion failure returns a *admission.CapacityError
// with Source "tree".
func (s *Supervisor) acquireTreeAdmission() (string, error) {
	s.treeBudgetMu.Lock()
	budget := s.treeBudget
	s.treeBudgetMu.Unlock()
	if budget == nil {
		return "", nil
	}
	token, err := budget.Acquire(s.runID + ":pending")
	if err != nil {
		return "", err
	}
	return token, nil
}

// acquireChildTreeToken acquires a tree-budget slot for a resuming runtime and
// stores it on the child. It blocks until a slot is available, ctx is canceled,
// or the supervisor shuts down. Returns an error only when the wait is
// abandoned (cancel/shutdown); a nil error means the child holds a token (or
// is in degraded mode with no budget).
func (s *Supervisor) acquireChildTreeToken(ctx context.Context, child *childRuntime) error {
	s.treeBudgetMu.Lock()
	budget := s.treeBudget
	s.treeBudgetMu.Unlock()
	if budget == nil {
		return nil // degraded mode
	}
	for {
		token, err := budget.Acquire(child.id)
		if err == nil {
			child.mu.Lock()
			child.treeToken = token
			child.treeBudgetRelease = func(tok string) {
				s.treeBudgetMu.Lock()
				b := s.treeBudget
				s.treeBudgetMu.Unlock()
				if b != nil {
					b.Release(tok)
				}
				s.signalCapacityChange()
			}
			child.mu.Unlock()
			return nil
		}
		var ce *admission.CapacityError
		if !errors.As(err, &ce) {
			return err
		}
		// Tree is exhausted; wait for a capacity change before retrying.
		if err := s.WaitForCapacity(ctx); err != nil {
			return err
		}
	}
}

// releaseChildTreeToken releases the runtime's current tree-budget slot, if
// any. Safe to call when no token is held.
func (s *Supervisor) releaseChildTreeToken(child *childRuntime) {
	child.releaseTreeToken()
}

// WaitForCapacity blocks until a tree budget slot may be available, ctx is
// canceled, or the supervisor shuts down. It does not reserve capacity; the
// caller must retry Acquire/spawn after waking. This primitive lets callers
// that can wait avoid busy-polling without requiring the admission layer to
// schedule or prioritize their work.
func (s *Supervisor) WaitForCapacity(ctx context.Context) error {
	s.capacityMu.Lock()
	ch := s.capacityCh
	s.capacityMu.Unlock()
	// A bounded poll acts as a cross-process fallback: a nested supervisor in
	// a different process releases into the shared file but cannot signal this
	// supervisor's in-process channel directly.
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-ch:
		return nil // capacity changed; caller should retry
	case <-timer.C:
		return nil // poll fallback; caller should retry
	case <-ctx.Done():
		return ctx.Err()
	case <-s.shutdownCh:
		return errors.New("supervisor is shutting down")
	}
}

// WaitForCapacityMS implements control.StableHandler. It waits for up to
// timeoutMS milliseconds for a capacity change notification, then returns so the
// caller can retry spawn. It does not reserve capacity. A bounded wait keeps the
// control connection responsive; callers that need longer waits poll.
func (s *Supervisor) WaitForCapacityMS(timeoutMS int) error {
	if timeoutMS <= 0 {
		timeoutMS = 5000
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(timeoutMS)*time.Millisecond)
	defer cancel()
	return s.WaitForCapacity(ctx)
}

func (s *Supervisor) writeTombstone(reason string) {
	if s.config.TombstoneFile == "" {
		return
	}
	content := fmt.Sprintf("STOPPED reason=%s pid=%d at=%s\n", reason, os.Getpid(), time.Now().Format(time.RFC3339))
	if err := os.WriteFile(s.config.TombstoneFile, []byte(content), 0o644); err != nil {
		fmt.Fprintf(s.stderrWriter(), "avenor stable: write tombstone: %v\n", err)
	}
}

// signalRuntimeActivity records runtime activity and wakes Run's activity
// select without blocking. The supervisor may be outside its select when
// activity happens, so the wake channel is buffered and an unread wake is
// enough for the next evaluation.
func (s *Supervisor) signalRuntimeActivity() {
	s.runtimeActivityAt.Store(time.Now().UnixNano())
	select {
	case s.runtimeActivity <- struct{}{}:
	default:
	}
}

// lastRuntimeActivity returns the most recent spawn or completion.
func (s *Supervisor) lastRuntimeActivity() time.Time {
	nanos := s.runtimeActivityAt.Load()
	if nanos == 0 {
		return time.Time{}
	}
	return time.Unix(0, nanos)
}

// idleCheck returns the idle timer for the current live runtime count. A
// nonempty live count disarms the timer; once no runtime is live, the window
// is lastActivity plus the timeout, so a supervisor never expires before a
// full idle window has passed since its last runtime acted.
func idleCheck(idleTimeout time.Duration, live int, lastActivity time.Time) <-chan time.Time {
	if idleTimeout <= 0 || live > 0 {
		return nil
	}
	return time.After(time.Until(lastActivity.Add(idleTimeout)))
}

// acquireLocalRuntimeSlot re-gates a parked runtime on the local
// MaxRuntimes cap before a follow-up turn resumes. Parking released the
// runtime's slot and another spawn may have claimed it, so block until a
// slot is free — the local mirror of acquireChildTreeToken.
func (s *Supervisor) acquireLocalRuntimeSlot(ctx context.Context, child *childRuntime) error {
	for {
		s.controlMu.Lock()
		if s.shuttingDown {
			s.controlMu.Unlock()
			return errors.New("supervisor is shutting down")
		}
		if s.activeRuntimeCountLocked()+s.outstandingReservations < s.config.MaxRuntimes {
			child.mu.Lock()
			// The adapter commits the parked-to-idle transition; a slot failure
			// leaves the child parked.
			_, _, err := s.applyLifecycle(child, lifecycleSignal{kind: signalLocalSlotAcquired, class: child.lc.class})
			child.mu.Unlock()
			s.controlMu.Unlock()
			if err != nil {
				s.reportLifecycleError(child, err)
				// A failed acquisition never grants the slot: the run ends
				// through the fault fail-safe instead of resuming while the
				// machine still reports the child parked. The admission
				// check granted nothing (it is a predicate), so there is no
				// slot accounting to release; the child stays parked until
				// the final publication, keeping it capacity-excluded. If the
				// context also ended, the fail-safe records the idle terminal
				// end (sentinel and session.end) the idle end performs on a
				// slot failure plus a cancel or deadline.
				s.failSafeRunChildTransition(child, idleEndFault(child, ctx.Err()))
				return fmt.Errorf("%w: %w", errLifecycleFaultRecovery, err)
			}
			return nil
		}
		s.controlMu.Unlock()
		if err := s.WaitForCapacity(ctx); err != nil {
			return err
		}
	}
}

// admissionReservation holds one runtime-start admission: a tree-budget token
// (empty in degraded local-only mode) plus one held local runtime slot.
// Exactly one owner holds a reservation at a time; it is either released back
// to the budget and local limit or converted into a registered child runtime
// by spawnReserved. Release is idempotent and safe from every pre-start
// failure, panic, cancellation, and shutdown path.
type admissionReservation struct {
	sup       *Supervisor
	treeToken string
	held      bool
	release   sync.Once
}

// Release returns the reservation's tree token and local slot. After the
// reservation has been converted into a runtime (or already released) it is a
// no-op.
func (r *admissionReservation) Release() {
	r.release.Do(func() {
		s := r.sup
		s.controlMu.Lock()
		if r.held {
			r.held = false
			if s.outstandingReservations > 0 {
				s.outstandingReservations--
			}
		}
		s.controlMu.Unlock()
		if r.treeToken != "" {
			s.treeBudgetMu.Lock()
			budget := s.treeBudget
			s.treeBudgetMu.Unlock()
			if budget != nil {
				budget.Release(r.treeToken)
			}
		}
		s.signalCapacityChange()
	})
}

// consumeLocked transfers the reservation into a freshly registered child
// under controlMu: the local slot becomes the registered runtime and the tree
// token moves to the child (returned so the caller can attach it). The
// reservation is marked released so a later Release is a no-op.
func (r *admissionReservation) consumeLocked() string {
	token := r.treeToken
	if r.held {
		r.held = false
		if r.sup.outstandingReservations > 0 {
			r.sup.outstandingReservations--
		}
	}
	r.treeToken = ""
	r.release.Do(func() {})
	return token
}

// reserveAdmission reserves admission for one runtime start: the tree-budget
// slot first (typed tree CapacityError when exhausted), then one held local
// slot under controlMu (typed local CapacityError when outstanding
// reservations plus active runtimes reach MaxRuntimes). In degraded
// local-only mode the reservation holds only the local slot. It must never be
// called while holding a workflow-store, controller-store, or dispatch lock.
func (s *Supervisor) reserveAdmission() (*admissionReservation, error) {
	treeToken, err := s.acquireTreeAdmission()
	if err != nil {
		return nil, err
	}
	res := &admissionReservation{sup: s, treeToken: treeToken, held: true}
	s.controlMu.Lock()
	defer s.controlMu.Unlock()
	fail := func(err error) (*admissionReservation, error) {
		if treeToken != "" {
			s.treeBudgetMu.Lock()
			budget := s.treeBudget
			s.treeBudgetMu.Unlock()
			if budget != nil {
				budget.Release(treeToken)
			}
		}
		return nil, err
	}
	if s.shuttingDown {
		return fail(fmt.Errorf("supervisor is shutting down"))
	}
	active := s.activeRuntimeCountLocked() + s.outstandingReservations
	if active >= s.config.MaxRuntimes {
		return fail(&admission.CapacityError{Source: "local", Limit: s.config.MaxRuntimes, Active: active})
	}
	s.outstandingReservations++
	return res, nil
}

// activeRuntimeCountLocked counts the runtimes that hold a MaxRuntimes slot.
// Parked runtimes await an optional follow-up prompt with no turn in flight, so
// they are excluded.
func (s *Supervisor) activeRuntimeCountLocked() int {
	return s.countRuntimesLocked(false)
}

// countRuntimesLocked counts registered runtimes that have not completed,
// counting parked runtimes only when includeParked is set.
func (s *Supervisor) countRuntimesLocked(includeParked bool) int {
	n := 0
	for _, rt := range s.runtimes {
		rt.mu.Lock()
		if !rt.lc.isCompleted() && (includeParked || !rt.lc.isParked()) {
			n++
		}
		rt.mu.Unlock()
	}
	return n
}

func (s *Supervisor) spawn(params SpawnParams) (SpawnResult, error) {
	res, err := s.reserveAdmission()
	if err != nil {
		return SpawnResult{}, err
	}
	return s.spawnReserved(params, res)
}

// labelHolderLocked returns the ID of a live (non-completed) runtime holding
// the given label, or "" if none. The caller must hold s.controlMu; each
// child's mu is locked and unlocked here.
func (s *Supervisor) labelHolderLocked(label string) string {
	for _, child := range s.runtimes {
		child.mu.Lock()
		holding := child.displayName == label && !child.lc.isCompleted()
		child.mu.Unlock()
		if holding {
			return child.id
		}
	}
	return ""
}

// runtimeArtifactDir is the per-runtime directory that a spawn's default event
// and sentinel files live in.
func (s *Supervisor) runtimeArtifactDir(rtID string) string {
	return filepath.Join(artifactRunDir(s.runID), rtID)
}

// spawnReserved starts a runtime using a pre-reserved admission. It never
// acquires admission itself: the reservation's tree token moves to the child
// on success and its local slot becomes the registered runtime. On any
// pre-start failure the reservation is released.
func (s *Supervisor) spawnReserved(params SpawnParams, res *admissionReservation) (SpawnResult, error) {
	defer res.Release()
	if err := runtime.ValidateLaunchWrapper(params.LaunchWrapper); err != nil {
		return SpawnResult{}, fmt.Errorf("launch_wrapper: %w", err)
	}
	if params.AutoApprove && (params.PermissionDecider != nil || params.PermissionModelDecider != nil) {
		return SpawnResult{}, fmt.Errorf("auto_approve and permission deciders are mutually exclusive")
	}
	if params.PermissionDecider != nil && params.PermissionModelDecider != nil {
		return SpawnResult{}, fmt.Errorf("permission_decider and permission_model_decider are mutually exclusive")
	}
	modelDeciderKey := ""
	if params.PermissionModelDecider != nil {
		key, err := resolvePermissionModelDeciderKey(params.PermissionModelDecider)
		if err != nil {
			return SpawnResult{}, err
		}
		modelDeciderKey = key
	}
	workflowMode := spawnIsWorkflow(params)
	if workflowMode {
		if params.Messaging != nil && *params.Messaging {
			return SpawnResult{}, fmt.Errorf("messaging is not supported for loop and team phases")
		}
		if params.RosterEntry != "" {
			return SpawnResult{}, fmt.Errorf("roster_entry is not valid with loop_file or team_file")
		}
	} else {
		if err := spawnselection.Validate(spawnselection.Input{
			Agent:       params.Agent,
			Model:       params.Model,
			Backend:     params.Backend,
			RosterFile:  params.RosterFile,
			RosterEntry: params.RosterEntry,
		}, false); err != nil {
			return SpawnResult{}, err
		}
	}

	backend := ""
	if gated := params.gated; gated != nil {
		// The gate already resolved and approved this identity, and reading the
		// roster again here is the time-of-check/time-of-use window the gate's
		// verdict must not have: use the identity it approved.
		params, backend = gated.params, gated.backend
	} else {
		var err error
		params, backend, err = s.resolveDirectSpawnIdentity(params)
		if err != nil {
			return SpawnResult{}, err
		}
	}
	if params.Dir == "" {
		params.Dir = "."
	}

	resolvedMessaging := params.WorkflowID == "" && !workflowMode && !params.permissionDeciderRun
	if params.Messaging != nil {
		resolvedMessaging = *params.Messaging
	}
	if params.resume.messagingOn != nil {
		resolvedMessaging = *params.resume.messagingOn
	}
	// A delegating child needs the inbox its spawn/status/result tools report
	// against: the supervisor injects the tools next to the messaging feed, so
	// an explicit opt-out is refused instead of silently leaving the tools
	// without a place to route. A run whose messaging resolves off for another
	// reason (a workflow node, or a poo messaging fallback a resume carries)
	// launches without the tools, exactly as it did before delegation existed.
	// The choice reaches here already merged with the roster entry's default.
	delegation := rosterconfig.ResolveDelegation(params.Delegation)
	if delegation && params.Messaging != nil && !*params.Messaging {
		return SpawnResult{}, fmt.Errorf("delegation requires messaging: a delegating child needs its inbox and the broker run its nested runs report to")
	}
	// The child's injected tools name the supervisor socket they address, so a
	// poo spawn with delegation cannot be provisioned without one. The socket is
	// baked into argv and cannot be forged by the model afterwards.
	if delegation && backend == "poo" && s.config.ControlSocket == "" {
		return SpawnResult{}, fmt.Errorf("delegation requires a supervisor control socket: this supervisor has none to give the child's spawn, status, await and result tools")
	}

	// A workflow attempt's start is bounded against the cancel surface with two
	// durable status reads, both with no supervisor lock held: one before the
	// registration critical section (below) and one after the child is
	// published. Between the second read and provider creation, the cancel
	// surface's own runtime snapshot closes the gap. No durable I/O runs under
	// controlMu.
	var attemptMgr *workflow.Manager
	if params.attemptStart {
		attemptMgr = s.workflowManager()
	}
	if attemptMgr != nil {
		if reason := attemptStartRefusal(attemptMgr, params.WorkflowID); reason != nil {
			return SpawnResult{}, reason
		}
	}
	if h := s.testHooks.beforeAttemptRegistration; h != nil && attemptMgr != nil {
		h(string(params.AttemptID))
	}

	// The admission reservation already holds the tree slot and one local
	// slot; convert it into this child instead of acquiring again.
	s.controlMu.Lock()
	if s.shuttingDown {
		s.controlMu.Unlock()
		return SpawnResult{}, fmt.Errorf("supervisor is shutting down")
	}
	// The cancel surface commits the instance cancel durably, then snapshots
	// s.runtimes under this lock (cancelWorkflowRuntimes). The child is
	// published inside this section, so a same-process cancel that commits
	// after it finds the published child and begins its shutdown; the two
	// durable reads around this section cover every earlier commit this
	// supervisor observes. (Teardown is supervisor-local by design: a cancel
	// committed by another supervisor sharing the root stops only that
	// supervisor's runtimes.)
	if attemptMgr != nil {
		if h := s.testHooks.insideAttemptRegistration; h != nil {
			h(string(params.AttemptID))
		}
	}
	s.nextID++
	rtID := fmt.Sprintf("rt_%d", s.nextID)
	childCtx, childCancel := context.WithCancel(context.Background())

	// Reserve the slot to prevent TOCTOU bypass of the max-runtime limit.
	// Every child mode shares this lifecycle context so direct provider calls
	// can be canceled before writer teardown waits for them.
	// Keyed spawns enforce label uniqueness atomically with registration:
	// two concurrent keyed first-use spawns with the same label cannot both
	// register (the MCP pre-check is a fast path, not the authority).
	if (params.IdempotencyKey != "" || params.resume.labelReservation) && params.Label != "" {
		if holder := s.labelHolderLocked(params.Label); holder != "" {
			childCancel()
			s.controlMu.Unlock()
			return SpawnResult{}, fmt.Errorf("label already in use: %s (runtime %s)", params.Label, holder)
		}
	}
	// The event and sentinel paths default into the per-runtime artifact
	// directory and derive from the run ID and runtime ID, both known here.
	// Only the path strings are needed before publication; the directory
	// itself is created once the child is registered, outside s.controlMu, and
	// only when a path actually defaulted into it.
	// The run's answer token is minted here, beside the identity it belongs to:
	// it travels back to the spawner in the result and nowhere else.
	answerToken, err := token.NewHexToken()
	if err != nil {
		childCancel()
		s.controlMu.Unlock()
		return SpawnResult{}, fmt.Errorf("mint the run's answer token: %w", err)
	}
	artifactDir := s.runtimeArtifactDir(rtID)
	createArtifactDir := params.OnEvent == "" || params.SentinelFile == ""
	onEvent := params.OnEvent
	if onEvent == "" {
		onEvent = filepath.Join(artifactDir, "events.ndjson")
	}
	sentinelFile := params.SentinelFile
	if sentinelFile == "" {
		sentinelFile = filepath.Join(artifactDir, "sentinel.env")
	}

	// Every field the spawn parameters already determine is set here, before
	// the child is published into s.runtimes: status and list readers reach a
	// child the moment it is registered, and the values they read must not be
	// written without child.mu afterwards.
	child := &childRuntime{
		id: rtID,
		// The labels are visible under s.controlMu at the moment the child
		// becomes visible to the label scans.
		label:            params.Label,
		displayName:      params.Label,
		agent:            params.Agent,
		agentProfile:     params.AgentProfile,
		model:            params.Model,
		thinking:         params.Thinking,
		backend:          backend,
		effectiveBackend: backend,
		// The recorded choice exists only where it can differ from the
		// environment: pi. Non-pi backends resume across processes either way,
		// so a resolved true recorded here would leak into phase attempts as a
		// forced choice the operator never made.
		persistedSessions:        factory.ResolvesPersistedSessions(backend, params.PersistSessions),
		persistChoice:            params.PersistSessions,
		messagingChoice:          params.Messaging,
		messagingOn:              resolvedMessaging,
		delegation:               delegation,
		noPark:                   !params.parkAfterTurn(),
		effectiveAgent:           params.Agent,
		effectiveModel:           params.Model,
		rosterFile:               params.RosterFile,
		rosterEntry:              params.RosterEntry,
		parentID:                 params.ParentID,
		answerToken:              answerToken,
		permClaimTimeout:         s.config.PermissionClaimTimeout,
		runID:                    s.runID,
		dir:                      params.Dir,
		repo:                     gitRepoName(params.Dir),
		onEvent:                  onEvent,
		sentinelFile:             sentinelFile,
		startedAt:                time.Now().UnixMilli(),
		lifecycleCtx:             childCtx,
		cancelFn:                 childCancel,
		done:                     make(chan struct{}),
		runDone:                  make(chan struct{}),
		promptCh:                 make(chan struct{}, 1),
		autoApprove:              params.AutoApprove,
		permissionDecider:        params.PermissionDecider,
		modelDecider:             params.PermissionModelDecider,
		modelDeciderKey:          modelDeciderKey,
		task:                     params.Prompt,
		taskFile:                 params.PromptFile,
		launchWrapper:            params.LaunchWrapper,
		launch:                   params.launch,
		workflowID:               params.WorkflowID,
		nodeID:                   params.NodeID,
		activationID:             params.ActivationID,
		attemptID:                params.AttemptID,
		permissionDeciderRun:     params.permissionDeciderRun,
		permissionDeciderSlotKey: params.permissionDeciderSlotKey,
		// Explicit reserved lifecycle state: the class is immutable and set
		// before publication; published is sent immediately before map
		// insertion below.
		lc: lifecycleState{class: childAttemptClass(params)},
	}
	if terminate := params.workflowTerminate; terminate != nil {
		child.onWorkflowTerminate = func(status workflow.AttemptStatus, stopReason, errorText string) {
			terminate(child, status, stopReason, errorText)
		}
	}
	treeToken := res.consumeLocked()
	if treeToken != "" {
		child.treeToken = treeToken
		child.treeBudgetRelease = func(token string) {
			s.treeBudgetMu.Lock()
			budget := s.treeBudget
			s.treeBudgetMu.Unlock()
			if budget != nil {
				budget.Release(token)
			}
		}
	}
	// Predict-and-commit the published transition immediately before map
	// insertion, under controlMu -> child.mu.
	child.mu.Lock()
	_, _, pubErr := s.applyLifecycle(child, lifecycleSignal{kind: signalPublished, class: child.lc.class})
	child.mu.Unlock()
	s.runtimes[rtID] = child
	s.controlMu.Unlock()
	if pubErr != nil {
		// Reported after both child.mu and controlMu are released.
		s.reportLifecycleError(child, pubErr)
	}

	// Track parent-child relationship.
	if params.ParentID != "" {
		s.controlMu.Lock()
		if parent, ok := s.runtimes[params.ParentID]; ok {
			parent.mu.Lock()
			parent.children = append(parent.children, rtID)
			parent.mu.Unlock()
		}
		s.controlMu.Unlock()
	}

	releaseReservation := func() {
		childCancel()
		s.controlMu.Lock()
		delete(s.runtimes, rtID)
		s.controlMu.Unlock()
		// The rollback publication cue runs the completion boundary itself; a
		// failed transition still publishes, so external waiters are never
		// stranded on a machine error.
		child.mu.Lock()
		_, eff, err := s.applyLifecycle(child, lifecycleSignal{
			kind: signalSpawnRolledBack, class: child.lc.class, boundary: afterSpawnRollback,
		})
		child.mu.Unlock()
		if err != nil {
			s.reportLifecycleError(child, err)
			child.complete(s, afterSpawnRollback)
		} else {
			s.executeDeferredLifecycleEffects(child, eff)
		}
		// No run goroutine was started for a rolled-back child; close the join
		// point so test teardown never waits on it.
		child.closeRunDone()
	}
	defer func() {
		if releaseReservation != nil {
			releaseReservation()
		}
	}()

	// Second durable status read, still with no supervisor lock held. The child
	// is published, so a cancel that committed between the first read and here
	// is visible to this re-check; a refusal rolls the registered child back
	// through the same deferred cleanup every post-publication failure path
	// uses. The provider is created below, so nothing ran for the attempt.
	if attemptMgr != nil {
		if reason := attemptStartRefusal(attemptMgr, params.WorkflowID); reason != nil {
			return SpawnResult{}, reason
		}
	}

	promptText := params.Prompt
	if promptText == "" && params.PromptFile != "" {
		data, err := os.ReadFile(params.PromptFile)
		if err != nil {
			return SpawnResult{}, fmt.Errorf("read prompt file: %w", err)
		}
		promptText = string(data)
	}

	// A parent note is metadata, not a task; reject empty tasks before
	// registering the parent or adding the note.
	if params.LoopFile != "" && params.TeamFile != "" {
		return SpawnResult{}, fmt.Errorf("loop_file and team_file are mutually exclusive")
	}
	if promptText == "" && params.LoopFile == "" && params.TeamFile == "" {
		return SpawnResult{}, fmt.Errorf("prompt, prompt_file, loop_file, or team_file is required")
	}

	// Ensure the parent has a broker run for channel messaging.
	// A bound parent is the MCP surface's conversation binding: this supervisor
	// must already hold it live, so a stale identity is refused here rather than
	// adopted into a record nothing consumes. The child keeps no parent token
	// for that route either — the bound conversation's credential stays with the
	// host that consumes it.
	var parentToken string
	var parentWarning string
	effectiveParentRunID := ""
	parentLocal := false
	if params.ParentRunID != "" && s.broker != nil {
		if params.boundParent {
			if err := s.requireBoundParent(params.ParentRunID); err != nil {
				return SpawnResult{}, err
			}
			effectiveParentRunID = params.ParentRunID
			parentLocal = true
		} else if params.ParentPeer {
			if !s.peerParentBrokerMatches(params.ParentBrokerURL) {
				parentWarning = fmt.Sprintf("peer parent %s belongs to broker %s, which does not match this supervisor's broker (%s); child lifecycle pushes are disabled for this run", params.ParentRunID, params.ParentBrokerURL, s.broker.URL())
				fmt.Fprintf(s.stderrWriter(), "avenor stable: %s\n", parentWarning)
			} else if s.broker.CanReach(params.ParentRunID) {
				effectiveParentRunID = params.ParentRunID
				parentLocal = params.ParentBrokerURL == "" || sameBrokerURL(params.ParentBrokerURL, s.broker.URL())
			} else {
				parentWarning = fmt.Sprintf("peer parent %s is not reachable on this broker; child lifecycle pushes are disabled for this run", params.ParentRunID)
				fmt.Fprintf(s.stderrWriter(), "avenor stable: %s\n", parentWarning)
			}
		} else {
			var err error
			parentToken, _, err = s.broker.EnsureRun(params.ParentRunID, "")
			parentLocal = true
			if err != nil {
				// A parent that registered itself through the broker's open route is
				// not this supervisor's record to adopt, so the note carries the run ID
				// without a credential the supervisor could vouch for.
				fmt.Fprintf(s.stderrWriter(), "avenor stable: parent run %s left unadopted: %v; the child is told the parent's run ID only\n", params.ParentRunID, err)
			}
			effectiveParentRunID = params.ParentRunID
		}
		if effectiveParentRunID != "" && workflowMode {
			promptText = parentNote(effectiveParentRunID, "", false) + promptText
		}
	}
	child.mu.Lock()
	child.parentRunID = effectiveParentRunID
	child.parentLocal = parentLocal
	child.parentNotePending = effectiveParentRunID != "" && !workflowMode
	child.mu.Unlock()

	if createArtifactDir {
		if _, err := createArtifactRunDir(s.runID, rtID); err != nil {
			return SpawnResult{}, err
		}
	}

	// Create event writer for this runtime.
	writer, err := cli.NewEventWriter(onEvent)
	if err != nil {
		return SpawnResult{}, fmt.Errorf("open event stream: %w", err)
	}

	var fileHandler *permission.FileHandler
	permHandler := params.PermissionHandler
	// A permission decider replaces the local resolvers: no file permission
	// handler is derived, so a pending request stays pending (surfacing to
	// the decider and, on defer, to a human) instead of stalling in the
	// file handler or being approved blindly.
	if permHandler == "" && !params.AutoApprove && params.PermissionDecider == nil && params.PermissionModelDecider == nil && sentinelFile != "" {
		permHandler = "file:" + cli.DerivePermBase(sentinelFile)
	}
	if permHandler != "" {
		fh, err := cli.ParsePermissionHandler(permHandler)
		if err != nil {
			_ = writer.Close()
			return SpawnResult{}, fmt.Errorf("permission handler: %w", err)
		}
		fileHandler = fh
	}
	child.derivedFileHandler = params.PermissionHandler == "" && fileHandler != nil

	// Loop spawn path — uses looprunner instead of a single provider/session.
	if params.LoopFile != "" {
		fallbackRosterPath := params.RosterFile
		if fallbackRosterPath != "" && !filepath.IsAbs(fallbackRosterPath) {
			fallbackRosterPath = filepath.Join(params.Dir, fallbackRosterPath)
		}
		cfg, rootRoster, err := looprunner.LoadLoopConfigWithRoster(params.LoopFile, nil, fallbackRosterPath)
		if err != nil {
			_ = writer.Close()
			return SpawnResult{}, fmt.Errorf("spawn: load loop config: %w", err)
		}
		rosterMetadataPath := params.RosterFile
		if rosterMetadataPath == "" && cfg.RosterFile != "" {
			rosterMetadataPath = cfg.RosterFile
			if !filepath.IsAbs(rosterMetadataPath) {
				rosterMetadataPath = filepath.Join(filepath.Dir(params.LoopFile), rosterMetadataPath)
			}
		}
		if promptText != "" {
			cfg.InsertInitialPrompt(promptText)
		}

		// For loop spawns, skip the normal provider/session pre-start.
		// SpawnResult.SessionID is empty — phase session IDs are in events.
		result := SpawnResult{
			RuntimeID:    rtID,
			RunID:        params.resume.runID,
			OnEvent:      onEvent,
			SentinelFile: sentinelFile,
			BrokerURL:    s.brokerURL(),
			AgentProfile: params.AgentProfile,
		}

		s.installSpawnSink(child, writer, fileHandler)
		s.installSpawnRoster(child, rootRoster, rosterMetadataPath)
		// provider and session remain zero-valued for loop children

		s.signalRuntimeActivity()

		releaseReservation = nil
		go s.runLoopChild(childCtx, child, cfg, params.Timeout, params.MaxRetries, params.Agent, params.AgentProfile, params.Model, params.Thinking, params.ServerURL, backend)

		return result, nil
	}

	if params.TeamFile != "" {
		fallbackRosterPath := params.RosterFile
		if fallbackRosterPath != "" && !filepath.IsAbs(fallbackRosterPath) {
			fallbackRosterPath = filepath.Join(params.Dir, fallbackRosterPath)
		}
		cfg, rootRoster, err := teamrunner.LoadTeamConfigWithRoster(params.TeamFile, nil, fallbackRosterPath)
		if err != nil {
			_ = writer.Close()
			return SpawnResult{}, fmt.Errorf("spawn: load team config: %w", err)
		}
		rosterMetadataPath := params.RosterFile
		if rosterMetadataPath == "" && cfg.RosterFile != "" {
			rosterMetadataPath = cfg.RosterFile
			if !filepath.IsAbs(rosterMetadataPath) {
				rosterMetadataPath = filepath.Join(filepath.Dir(params.TeamFile), rosterMetadataPath)
			}
		}
		if promptText != "" {
			cfg.InsertInitialPrompt(promptText)
		}

		result := SpawnResult{
			RuntimeID:    rtID,
			RunID:        params.resume.runID,
			OnEvent:      onEvent,
			SentinelFile: sentinelFile,
			BrokerURL:    s.brokerURL(),
			AgentProfile: params.AgentProfile,
		}

		s.installSpawnSink(child, writer, fileHandler)
		s.installSpawnRoster(child, rootRoster, rosterMetadataPath)

		s.signalRuntimeActivity()

		releaseReservation = nil
		go s.runTeamChild(childCtx, child, cfg, params.Timeout, params.MaxRetries, params.Agent, params.AgentProfile, params.Model, params.Thinking, params.ServerURL, backend)

		return result, nil
	}

	// Start provider and session.
	// Register the child's broker run and capture its token so the pi provider
	// can hand broker credentials to the sub-process for inbound ask polling and
	// avenor_message action="tell"/"ask". Idempotent; the run may already exist for tasking.
	if s.broker != nil {
		s.ensureChildBrokerRun(child)
	}
	startOpts := runtime.StartOptions{
		Agent:           params.Agent,
		AgentProfile:    params.AgentProfile,
		Label:           params.Label,
		Dir:             params.Dir,
		Model:           params.Model,
		Thinking:        params.Thinking,
		PersistSessions: params.PersistSessions,
		Messaging:       child.messagingChoice,
		MessagingOn:     child.messagingOn,
		Delegation:      child.delegation,
		ControlSocket:   s.config.ControlSocket,
		LaunchWrapper:   params.LaunchWrapper,
		Launch:          params.launch,
		RuntimeID:       rtID,
		Broker:          s.broker,
		BrokerToken:     child.brokerToken,
		Provenance:      runtime.DirectLaunchProvenance(rtID, params.Label, 1),
	}
	if child.delegation && child.messagingOn && backend == "poo" {
		startOpts.Placements = s.config.MCPLaunchWrapperPolicy.placements()
	}
	discovery := cli.DiscoverServer(params.ServerURL, os.Getenv)
	startOpts.ServerURL = discovery.URL

	if backend == "opencode-http" && startOpts.ServerURL == "" {
		if discovery.Mode == "subprocess" {
			server, err := s.getOrCreateHTTPServer(params.Dir)
			if err != nil {
				_ = writer.Close()
				return SpawnResult{}, fmt.Errorf("start opencode serve: %w", err)
			}
			startOpts.ServerURL = server.url
			// Clear Dir so supportedDir("") passes — the server is already
			// running in the target directory.
			startOpts.Dir = ""
		} else {
			_ = writer.Close()
			return SpawnResult{}, fmt.Errorf("--server-url is required for backend opencode-http")
		}
	}
	provider, err := s.newProviderFunc(startOpts, backend)
	if err != nil {
		_ = writer.Close()
		return SpawnResult{}, fmt.Errorf("create provider: %w", err)
	}
	session, err := cli.ResumeSession(childCtx, provider, backend, startOpts, params.SessionID)
	if err != nil {
		if closer, ok := provider.(interface{ Close() error }); ok {
			_ = closer.Close()
		}
		_ = writer.Close()
		return SpawnResult{}, fmt.Errorf("start session: %w", err)
	}

	providerLifecycle := s.installChildProvider(child, provider, session)
	s.installSpawnSink(child, writer, fileHandler)
	attempt, err := s.registerSessionAttempt(session.SessionID, effectiveIdentity{
		Backend:       backend,
		Agent:         params.Agent,
		Model:         params.Model,
		AgentProfile:  params.AgentProfile,
		RosterFile:    params.RosterFile,
		RosterEntry:   params.RosterEntry,
		LaunchWrapper: params.LaunchWrapper,
		Launch:        params.launch,
	}, provider, params.SessionID)
	if err != nil {
		s.closeChildProvider(child, providerLifecycle)
		_ = writer.Close()
		return SpawnResult{}, err
	}
	child.mu.Lock()
	child.directAttempt = attempt
	child.mu.Unlock()

	// Take a file snapshot for output file detection.
	s.fileSnapMu.Lock()
	s.fileSnapshots[rtID] = s.takeFileSnapshot(params.Dir)
	s.fileSnapMu.Unlock()

	// Start the child event loop in a goroutine.
	releaseReservation = nil
	go s.runChild(childCtx, child, promptText, params.Timeout, params.MaxRetries)

	s.signalRuntimeActivity()

	brokerURL := s.brokerURL()
	return SpawnResult{
		RuntimeID:        rtID,
		RunID:            params.resume.runID,
		SessionID:        session.SessionID,
		OnEvent:          onEvent,
		SentinelFile:     sentinelFile,
		BrokerURL:        brokerURL,
		ParentToken:      parentToken,
		ParentWarning:    parentWarning,
		AnswerToken:      answerToken,
		CancelToken:      answerToken,
		PromptToken:      answerToken,
		Agent:            params.Agent,
		AgentProfile:     params.AgentProfile,
		Model:            params.Model,
		Backend:          backend,
		RosterFile:       params.RosterFile,
		RosterEntry:      params.RosterEntry,
		EffectiveAgent:   params.Agent,
		EffectiveModel:   params.Model,
		EffectiveBackend: backend,
	}, nil
}

// brokerURL returns the URL children on this host reach this broker on, or ""
// when no listener is bound. Broker messaging is optional, so a failed default
// bind leaves the supervisor running without a URL rather than handing out an
// unreachable "http://". It is the bound address even when the broker
// advertises another one: a spawn result and the provider environments built
// from it are consumed on this host.
func (s *Supervisor) brokerURL() string {
	if s.broker == nil {
		return ""
	}
	return s.broker.URL()
}

// externalBrokerURL returns the URL peers on another host reach this broker
// on: the operator's advertised URL, else the bound address. Parent registration
// and the published record use it. An advertised URL never invents a listener,
// so a broker that bound nothing advertises nothing.
func (s *Supervisor) externalBrokerURL() string {
	bound := s.brokerURL()
	if bound == "" {
		return ""
	}
	if s.brokerAdvertisedURL != "" {
		return s.brokerAdvertisedURL
	}
	return bound
}

// ephemeralAdvertiseRefusal reports why a configured advertised URL cannot ride
// on the default ephemeral bind, or empty when the pair is workable: an
// advertised URL points off-host at a listener whose port the operator chose,
// while an ephemeral bind chooses a port the advertised URL hides.
func (s *Supervisor) ephemeralAdvertiseRefusal() string {
	if s.brokerAdvertisedURL == "" || s.config.BrokerAddr != "" {
		return ""
	}
	return fmt.Sprintf("--broker-advertise-url %s requires a concrete --broker-addr bind; the ephemeral bind publishes a URL that hides the actually bound port", s.brokerAdvertisedURL)
}

// configureBrokerEnrollment installs the hub's enrollment routes and returns
// the authenticator for the node credentials they persist. It must run before
// the broker starts so the routes are on its router from the first request.
func (s *Supervisor) configureBrokerEnrollment(adminToken, statePath string) (func(string) (string, bool), error) {
	if adminToken == "" {
		return nil, fmt.Errorf("broker enrollment requires an admin token")
	}
	if statePath == "" {
		return nil, fmt.Errorf("broker enrollment requires a link state path")
	}
	links, err := brokeradmin.OpenLinkStore(statePath)
	if err != nil {
		return nil, err
	}
	enroll, err := brokeradmin.NewEnrollment(brokeradmin.EnrollmentOptions{
		Links:      links,
		AdminToken: adminToken,
		BrokerURL:  func() string { return s.externalBrokerURL() },
	})
	if err != nil {
		return nil, err
	}
	s.broker.Handle("/broker/enroll/", enroll)
	return func(token string) (string, bool) {
		rec, ok := links.Lookup(token)
		if !ok {
			return "", false
		}
		return rec.NodeName(), true
	}, nil
}

// installParentLink wires this broker to its parent broker when the supervisor
// is configured with one. With neither a parent URL nor a parent token the
// broker keeps its standalone behavior exactly: no link, no relay sink, and no
// parent routes served.
func (s *Supervisor) installParentLink() {
	if s.config.BrokerParentURL == "" && s.config.BrokerParentToken == "" && !s.brokerHub {
		return
	}
	if s.config.BrokerParentURL != "" && s.config.BrokerParentToken == "" {
		// Fail fast: parent routes refuse every request without a credential,
		// so a link would retry its registration against a 401 forever. The
		// misconfiguration surfaces here as one startup error instead.
		fmt.Fprintf(s.stderrWriter(), "avenor stable: parent broker link disabled: BrokerParentURL is set but BrokerParentToken is empty\n")
		return
	}
	options := parentlink.Options{
		ParentURL:       s.config.BrokerParentURL,
		Token:           s.config.BrokerParentToken,
		Endpoint:        s.externalBrokerURL(),
		Generation:      s.broker.Store().Generation,
		Runs:            s.parentRunClaims,
		RefreshInterval: s.config.BrokerParentRefresh,
		// The relay carries the asker's display name, so the branch that receives
		// the ask reads the name the asking branch gave it.
		DisplayName: s.broker.DisplayName,
		RetireRun:   func(runID, token string) { s.broker.DeleteRunIfToken(runID, token) },
		// The control socket path plus the host it lives on is this supervisor's
		// stable identity (supervisorIdentity): a restart comes back under the same
		// child ID and reclaims its runs, and a same-path branch on another host
		// stays distinct.
		ChildID: s.brokerIdentity,
	}
	link, err := parentlink.New(options, s.broker.LocalMessenger())
	if err != nil {
		fmt.Fprintf(s.stderrWriter(), "avenor stable: parent broker link disabled: %v\n", err)
		return
	}
	s.parentLink = link
	s.broker.InstallParentLink(link, s.config.BrokerParentToken, link.RunChanged)
	s.broker.SetMessenger(link)
	if options.ParentURL == "" {
		return
	}
	ctx, stop := context.WithCancel(context.Background())
	s.parentLinkStop = stop
	if err := link.Start(ctx); err != nil {
		// A parent that is not up yet is not fatal: the branch keeps serving
		// locally, and the link's own publication loop keeps re-registering
		// until the parent accepts the claim.
		fmt.Fprintf(s.stderrWriter(), "avenor stable: parent broker registration failed: %v\n", err)
	}
}

// supervisorRunLabel picks a collision-free work label for the supervisor's
// working directory. Its run id stays supervisor.
func (s *Supervisor) supervisorRunLabel() string {
	workingDir, err := s.workingDir()
	if err != nil {
		return pickSessionLabel("", s.labelHeldByAnotherRun)
	}
	return pickSessionLabel(DefaultSessionLabel(workingDir), s.labelHeldByAnotherRun)
}

// hostname supplies the local node name, or an empty name when unreadable.
func (s *Supervisor) hostname() string {
	if s.config.hostname != "" {
		return s.config.hostname
	}
	name, err := os.Hostname()
	if err != nil {
		return ""
	}
	return name
}

// labelHeldByAnotherRun reports whether any run other than the supervisor's
// own already wears label.
func (s *Supervisor) labelHeldByAnotherRun(label string) bool {
	for _, runID := range s.broker.MatchLabel(label) {
		if runID != messaging.SupervisorRunID {
			return true
		}
	}
	return false
}

// registerBrokerRun ensures the supervisor has its own run registered in the
// broker for authentication. Returns the run ID and token.
func (s *Supervisor) registerBrokerRun() (string, string) {
	s.brokerRunMu.Lock()
	defer s.brokerRunMu.Unlock()
	if s.brokerRunID != "" {
		return s.brokerRunID, s.brokerToken
	}
	if s.broker == nil {
		return "", ""
	}
	// EnsureRun is idempotent, so concurrent first-use calls settle on the
	// same run and token instead of racing CreateRun and failing "already
	// registered" on the second call. A record the open /register route minted
	// is not adoptable: its credential belongs to whoever posted it, so the
	// supervisor runs without a broker identity of its own rather than under one
	// that writer chose.
	token, _, err := s.broker.EnsureRun(messaging.SupervisorRunID, s.supervisorRunLabel())
	if err != nil {
		fmt.Fprintf(s.stderrWriter(), "avenor stable: supervisor run %s not adopted: %v; the supervisor sends no broker asks\n", messaging.SupervisorRunID, err)
		return "", ""
	}
	if token == "" {
		return "", ""
	}
	// Metadata only: the label was fixed by EnsureRun and only RenameRun
	// changes it, so this write can never undo a rename.
	dir, _ := s.workingDir()
	s.broker.UpdateSessionInfo(messaging.SupervisorRunID, &broker.SessionInfo{Kind: "supervisor", Status: "running", Dir: dir, Repo: gitRepoName(dir)})
	s.brokerRunID = messaging.SupervisorRunID
	s.brokerToken = token
	return s.brokerRunID, token
}

// parentRunClaims namespaces references to local runs and descendant summaries
// just as the parent broker will namespace their claims. Hub IDs pass through.
func (s *Supervisor) parentRunClaims() []messaging.RunClaim {
	claims := s.broker.ParentRunClaims()
	for i := range claims {
		if claims[i].ParentLocal && claims[i].ParentRunID != "" && !strings.Contains(claims[i].ParentRunID, "@") {
			claims[i].ParentRunID = parentlink.ParentRunKey(s.brokerIdentity, claims[i].ParentRunID)
		}
		claims[i].ParentLocal = false
	}
	return claims
}

// syncRunActivityLocked publishes a child's current roster activity to the
// broker record that owns it. The caller must hold child.mu.
func (s *Supervisor) syncRunActivityLocked(child *childRuntime) {
	if s.broker == nil || child.brokerToken == "" {
		return
	}
	s.broker.SetRunActivity(child.id, child.brokerToken, broker.RunActivity{
		Backend:           child.effectiveBackend,
		Dir:               child.dir,
		Repo:              child.repo,
		SessionID:         child.session.SessionID,
		ParentRunID:       child.parentRunID,
		ParentLocal:       child.parentLocal,
		Status:            string(child.lc.runtimeStatus()),
		PendingPermission: child.pendingPermission && !child.lc.isCompleted(),
	})
}

// ensureChildBrokerRun registers a child's broker run under its runtime ID and
// captures the token so the child can poll for and reply to inbound asks. The
// run may already exist (e.g. pre-registered for tasking), in which case EnsureRun
// returns the existing token.
//
// An existing record this supervisor did not mint is refused rather than
// adopted: the launch then carries no broker identity at all, which is the
// closed choice — the child must not authenticate as a run whose credential a
// registrant chose, because that registrant would hold the child's identity too.
func (s *Supervisor) ensureChildBrokerRun(child *childRuntime) string {
	if s.broker == nil {
		return ""
	}
	child.mu.Lock()
	label := child.label
	child.mu.Unlock()
	token, _, err := s.broker.EnsureRun(child.id, label)
	if err != nil {
		fmt.Fprintf(s.stderrWriter(), "avenor stable: child run %s not adopted: %v; the child launches without a broker identity\n", child.id, err)
		token = ""
	}
	child.mu.Lock()
	child.brokerToken = token
	model := child.effectiveModel
	child.mu.Unlock()
	// Metadata only: EnsureRun already recorded the launch label.
	s.broker.UpdateSessionInfoIfToken(child.id, token, &broker.SessionInfo{
		Kind:  "agent",
		Model: model, Dir: child.dir, Repo: child.repo,
	})
	child.mu.Lock()
	s.syncRunActivityLocked(child)
	child.mu.Unlock()
	return token
}

// MessageTransport is the supervisor's own transport over the broker's ask
// store. It is the one transport the control message_* methods delegate to and
// it never leaves the supervisor.
func (s *Supervisor) MessageTransport() (messaging.Transport, error) {
	if s.messaging == nil {
		return nil, fmt.Errorf("broker not available")
	}
	return s.messaging, nil
}

// deadlineFromContext returns the context's deadline, or the zero time when
// the context carries none.
func deadlineFromContext(ctx context.Context) time.Time {
	deadline, _ := ctx.Deadline()
	return deadline
}

// finishRunEnded commits the final teardown transition (S/I -> E, P -> PE)
// and emits the publishCompletion cue that runs the completion boundary.
// It requires attempts 0, so it runs after every attempt defer has settled.
// The caller must not hold child.mu. A failed transition still publishes, so
// external waiters are never stranded on a machine error.
func (s *Supervisor) finishRunEnded(child *childRuntime) {
	child.mu.Lock()
	_, eff, err := s.applyLifecycle(child, lifecycleSignal{
		kind: signalRunEnded, class: child.lc.class, boundary: afterRunTeardown,
	})
	child.mu.Unlock()
	if err != nil {
		s.reportLifecycleError(child, err)
		child.complete(s, afterRunTeardown)
	} else {
		s.executeDeferredLifecycleEffects(child, eff)
	}
}

func (s *Supervisor) runChild(ctx context.Context, child *childRuntime, promptText string, timeoutSec, maxRetries int) {
	// Registered first so it runs last: the join closes only after the
	// teardown defer's post-completion work (such as the capacity release) is
	// done, so test teardown can join this goroutine before reading counters.
	defer child.closeRunDone()
	// The run deadline bounds every attempt and retry backoff of this child:
	// each WaitForSession derives its own timer from it, so a retry cannot
	// consume or miss a single one-shot tick.
	if timeoutSec > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.Now().Add(time.Duration(timeoutSec)*time.Second))
		// Termination must observe the context before cleanup cancels it.
		defer cancel()
	}
	defer func() {
		panicked := false
		if r := recover(); r != nil {
			panicked = true
			fmt.Fprintf(s.stderrWriter(), "avenor stable: child %s panic: %v\n", child.id, r)
			s.emitChildError(child, fmt.Sprintf("panic: %v", r), "error")
			if child.sentinelFile != "" {
				cli.WriteSentinel(child.sentinelFile, 1, child.sessionID(), "error", s.runID, s.stderrWriter())
			}
		}
		s.recordWorkflowTermination(child, panicked, ctx)
		s.stopIdleWatcher(child)
		providerLifecycle := s.beginChildShutdown(child)
		s.finishUnstartedWarmResume(child)
		s.closeChildEventWriter(child)
		s.permissions.clearRuntimePermissionOptions(child.id)
		s.closeChildProvider(child, providerLifecycle)
		// A claim reservation admitted just before shutdown may finish while
		// provider close drains it. Sweep again so no late binding survives.
		s.permissions.clearRuntimePermissionOptions(child.id)
		if child.permissionDeciderRun {
			// A permission-decider run holds a decider concurrency slot and a
			// neutral scratch directory; release both so blocked requests can
			// retry and no scratch dir leaks. Only a run marked as a decider
			// reaches this release, so an ordinary runtime wearing a decider's
			// exact label never frees the live decider's slot.
			s.permissions.releasePermissionDecider(child.permissionDeciderSlotKey)
		}
		s.finishRunEnded(child)
		s.signalCapacityChange()
	}()

	// A direct child's broker run is registered once, by spawn, before the
	// provider starts. Minting it again here is not idempotent: a caller that
	// retires the run between spawn returning and this goroutine starting would
	// get the record back with no credential behind it, and a parent check would
	// read a live run nothing serves. Only an unregistered child is minted here.
	if s.broker != nil {
		child.mu.Lock()
		registered := child.brokerToken != ""
		child.mu.Unlock()
		if !registered {
			s.ensureChildBrokerRun(child)
		}
	}

	resumeID := ""
	needAcquire := false // tree token held from spawn for the first attempt
	for attempt := 1; ; attempt++ {
		if attempt > 1 && resumeID == "" {
			resumeID = child.sessionID()
		}
		if needAcquire {
			if err := s.acquireChildTreeToken(ctx, child); err != nil {
				// The run context ending during the budget wait is an idle end,
				// like a deadline while parked; only that case records an end.
				if ctx.Err() != nil {
					s.writeIdleContextEnd(child, ctx.Err())
				}
				return
			}
			needAcquire = false
		}
		result := s.runChildAttempt(ctx, child, resumeID, promptText, attempt)
		// Sample the immutable result data the continuation selection needs.
		retryable := runtime.IsRetryableFailure(result.exitCode, result.stopReason)
		retriesRemaining := attempt <= maxRetries
		// A hinted wait this child cannot honor leaves no attempt worth making:
		// the machine records the terminal result instead of parking the run.
		var retryWait <-chan time.Time
		if retryable && retriesRemaining {
			var honored bool
			retryWait, honored = runtime.RetryWait(ctx, retryWaitTimer, backoffDelay(attempt), result.retryAfter)
			retriesRemaining = honored
		}
		runKind := runKindOrdinaryDirect
		if child.permissionDeciderRun {
			runKind = runKindDecider
		} else if child.workflowID != "" {
			runKind = runKindWorkflowDirect
		} else if child.noPark {
			runKind = runKindNoParkDirect
		}
		conflict := result.stopReason == runtime.SessionIDConflictStopReason
		stopReason := result.stopReason
		if stopReason == "" {
			stopReason = runtime.StopReasonForExitCode(result.exitCode)
		}
		// Release tree admission after the turn so a parked runtime does not
		// consume descendant budget while idle. A subsequent prompt
		// re-acquires before its turn.
		child.mu.Lock()
		_, retEff, retErr := s.applyLifecycle(child, lifecycleSignal{kind: signalAttemptReturned, class: child.lc.class})
		child.mu.Unlock()
		if retErr != nil {
			// No predicted release ran; the fail-safe records the outcome exit,
			// returns the tree token, writes the sentinel and ends the run.
			s.reportLifecycleError(child, retErr)
			s.failSafeRunChildTransition(child, resultFault(result, stopReason))
			return
		}
		s.executeDeferredLifecycleEffects(child, retEff)
		needAcquire = true

		// The machine owns the result policy: it records the exit code under
		// the lock and selects the continuation this switch executes.
		child.mu.Lock()
		cont, eff, err := s.applyLifecycle(child, lifecycleSignal{
			kind:               signalAttemptOutcome,
			class:              child.lc.class,
			runKind:            runKind,
			exitCode:           result.exitCode,
			stopReason:         result.stopReason,
			sentinelReason:     stopReason,
			sentinelRetryAfter: result.retryAfter,
			resultSessionID:    result.sessionID,
			sessionIDConflict:  conflict,
			retryable:          retryable,
			retriesRemaining:   retriesRemaining,
		})
		child.mu.Unlock()
		if err != nil {
			// The predicted record and sentinel never ran; the fail-safe records
			// the exit, writes the sentinel and ends the run.
			s.reportLifecycleError(child, err)
			s.failSafeRunChildTransition(child, resultFault(result, stopReason))
			return
		}
		switch cont.kind {
		case contEnd:
			// Terminal result. The recorded exit's sentinel runs at the old
			// post-record site. A successful workflow-direct or decider turn
			// presents done before returning, exactly as the success branch
			// did; failed terminals never present.
			s.executeDeferredLifecycleEffects(child, eff)
			if result.exitCode == 0 {
				child.mu.Lock()
				_, _, sucErr := s.applyLifecycle(child, lifecycleSignal{
					kind: signalSuccessPresented, class: child.lc.class, exitCode: result.exitCode,
				})
				child.mu.Unlock()
				if sucErr != nil {
					s.reportLifecycleError(child, sucErr)
				}
			}
			if runKind != runKindNoParkDirect || result.exitCode != 0 {
				return
			}
			// A no-park run ends after this turn, but a prompt accepted before
			// it ended must still run. Drain the queue or close admission in
			// one critical section, the step the park wait takes at its
			// deadline: a queued prompt becomes the next turn, and an empty
			// queue ends the run.
			nextPrompt, drained := s.endNoParkTurn(child, runKind, result, stopReason)
			if !drained {
				return
			}
			if err := s.acquireLocalRuntimeSlot(ctx, child); err != nil {
				if !errors.Is(err, errLifecycleFaultRecovery) && ctx.Err() != nil {
					s.writeIdleContextEnd(child, ctx.Err())
				}
				return
			}
			promptText = nextPrompt
			resumeID = result.sessionID
			if resumeID == "" {
				resumeID = child.sessionID()
			}
			attempt = 0
			continue
		case contPark:
			// Ordinary direct success: sentinel, success presentation, park.
			s.executeDeferredLifecycleEffects(child, eff)
			child.mu.Lock()
			_, _, sucErr := s.applyLifecycle(child, lifecycleSignal{
				kind: signalSuccessPresented, class: child.lc.class, exitCode: result.exitCode,
			})
			child.mu.Unlock()
			if sucErr != nil {
				s.reportLifecycleError(child, sucErr)
			}
			child.mu.Lock()
			_, parkEff, parkErr := s.applyLifecycle(child, lifecycleSignal{
				kind: signalParkRequested, class: child.lc.class, runKind: runKindOrdinaryDirect,
			})
			if parkErr == nil {
				child.warmResumePending = false
				child.promptClaimed = false
			}
			child.mu.Unlock()
			if parkErr != nil {
				// The outcome sentinel already ran on the park path; the fail-
				// safe only signals the capacity the park would have freed and
				// ends the run.
				s.reportLifecycleError(child, parkErr)
				fault := resultFault(result, stopReason)
				fault.sentinelWritten = true
				fault.parkPath = true
				s.failSafeRunChildTransition(child, fault)
				return
			}
			// Parking frees a local slot; wake spawn waiters blocked on the cap.
			s.executeDeferredLifecycleEffects(child, parkEff)
			nextPrompt, ok := child.waitForNextPrompt(s, ctx, s.config.ParkedRuntimeTimeout)
			if !ok {
				// parkWaitEnded is only the not-ok wait path, never the
				// local-slot failure; a slot failure leaves the child parked.
				child.mu.Lock()
				_, _, pweErr := s.applyLifecycle(child, lifecycleSignal{kind: signalParkWaitEnded, class: child.lc.class})
				child.mu.Unlock()
				if pweErr != nil {
					// The outcome sentinel already ran on the park path; the fail-
					// safe signals the capacity the park would have freed and ends
					// the run, recording the idle terminal end when the context
					// ended the wait.
					s.reportLifecycleError(child, pweErr)
					fault := resultFault(result, stopReason)
					fault.sentinelWritten = true
					if ctxErr := ctx.Err(); ctxErr != nil {
						fault = idleEndFault(child, ctxErr)
					}
					fault.parkPath = true
					s.failSafeRunChildTransition(child, fault)
					return
				}
				if ctx.Err() != nil {
					s.writeIdleContextEnd(child, ctx.Err())
				}
				return
			}
			if err := s.acquireLocalRuntimeSlot(ctx, child); err != nil {
				// A fault fail-safe already ended the run; the idle-context end
				// belongs only to a context or shutdown wait failure.
				if !errors.Is(err, errLifecycleFaultRecovery) && ctx.Err() != nil {
					s.writeIdleContextEnd(child, ctx.Err())
				}
				return
			}
			promptText = nextPrompt
			resumeID = result.sessionID
			if resumeID == "" {
				resumeID = child.sessionID()
			}
			attempt = 0
			continue
		case contProbeTerminalPrompt:
			// Sample the context before any dequeue; the dequeue itself runs
			// once outside any held mu with no context recheck after it.
			probeCtxErr := ctx.Err()
			probeResumed := false
			var probeNext string
			if probeCtxErr == nil {
				if nextPrompt, ok := child.dequeuePrompt(); ok {
					probeResumed = true
					probeNext = nextPrompt
				}
			}
			if probeResumed {
				promptText = probeNext
				resumeID = result.sessionID
				if resumeID == "" {
					resumeID = child.sessionID()
				}
				attempt = 0
			}
			child.mu.Lock()
			probeCont, probeEff, probeErr := s.applyLifecycle(child, lifecycleSignal{
				kind:               signalPromptContinuation,
				class:              child.lc.class,
				probeKind:          probeTerminalPrompt,
				terminalContextErr: probeCtxErr,
				promptConsumed:     probeResumed,
				exitCode:           result.exitCode,
				sentinelReason:     stopReason,
				sentinelRetryAfter: result.retryAfter,
				resultSessionID:    result.sessionID,
			})
			child.mu.Unlock()
			if probeErr != nil {
				// The probe carried this result's sentinel; the fail-safe writes
				// it and ends the run. A prompt dequeued before the failure is
				// consumed by the failed path.
				s.reportLifecycleError(child, probeErr)
				s.failSafeRunChildTransition(child, resultFault(result, stopReason))
				return
			}
			// Whether resuming or ending, this result's sentinel writes
			// after the dequeue.
			s.executeDeferredLifecycleEffects(child, probeEff)
			if probeCont.kind == contResumeQueued {
				continue
			}
			return
		case contProbeRetryPrompt:
			if result.sessionID != "" {
				resumeID = result.sessionID
			}
			// The retry probe dequeues before checking the context; a prompt
			// consumed against a dead context is discarded into the idle end.
			retryConsumed := false
			if nextPrompt, ok := child.dequeuePrompt(); ok && ctx.Err() == nil {
				retryConsumed = true
				promptText = nextPrompt
				attempt = 0
			}
			resumeCtxErr := ctx.Err()
			child.mu.Lock()
			probeCont, _, probeErr := s.applyLifecycle(child, lifecycleSignal{
				kind:             signalPromptContinuation,
				class:            child.lc.class,
				probeKind:        probeRetryPrompt,
				promptConsumed:   retryConsumed,
				resumeContextErr: resumeCtxErr,
				idleContextErr:   resumeCtxErr,
			})
			child.mu.Unlock()
			if probeErr != nil {
				// The failed prediction must not fall into the backoff timer:
				// the fail-safe records the exit, writes the terminal sentinel
				// and ends the run.
				s.reportLifecycleError(child, probeErr)
				s.failSafeRunChildTransition(child, resultFault(result, stopReason))
				return
			}
			if probeCont.kind == contIdleContextEnd {
				s.writeIdleContextEnd(child, resumeCtxErr)
				return
			}
			if probeCont.kind == contRetry {
				continue
			}
			// contBackoff runs the retry timer sized before the outcome
			// transaction: a hint the run cannot honor never reaches it.
			select {
			case <-retryWait:
			case <-ctx.Done():
				s.writeIdleContextEnd(child, ctx.Err())
				return
			}
		}
	}
}

// workflowPhaseAttempt owns the pre-activity attempt protocol shared by the
// loop and team PhaseAttempt callbacks: the attemptPreparing transaction, the
// roster snapshot, and the pre-activity failure guard.
type workflowPhaseAttempt struct {
	s     *Supervisor
	child *childRuntime
	// active records that the attempt handed off to the activity-based
	// settle path; once set, finish sends nothing.
	active bool
}

// beginWorkflowPhaseAttempt returns the pre-activity attempt guard for child.
// The callback defers finish before running preparing, so the guard fires
// even if preparing panics.
func (s *Supervisor) beginWorkflowPhaseAttempt(child *childRuntime) *workflowPhaseAttempt {
	return &workflowPhaseAttempt{s: s, child: child}
}

// preparing sends attemptPreparing under child.mu and returns the roster
// snapshot for the attempt. The locked section owns its Unlock via defer so
// a panic between Lock and the startFailed defer cannot leave child.mu held.
func (p *workflowPhaseAttempt) preparing() (*rosterconfig.Config, string) {
	roster, rosterFile, prepErr := func() (*rosterconfig.Config, string, error) {
		p.child.mu.Lock()
		defer p.child.mu.Unlock()
		// The adapter owns attemptPreparing: it clears the phase
		// presentation even while another parallel attempt runs.
		_, _, prepErr := p.s.applyLifecycle(p.child, lifecycleSignal{kind: signalAttemptPreparing, class: p.child.lc.class})
		return p.child.roster, p.child.rosterFile, prepErr
	}()
	if prepErr != nil {
		p.s.reportLifecycleError(p.child, prepErr)
	}
	return roster, rosterFile
}

// markActive records that beginWorkflowAttempt incremented activity: later
// failures unwind through the attempt's own settle path, not this
// pre-activity signal.
func (p *workflowPhaseAttempt) markActive() {
	p.active = true
}

// finish records the pre-activity failure, including on panic: a prepared
// attempt that returns before beginWorkflowAttempt incremented activity
// never started.
func (p *workflowPhaseAttempt) finish() {
	if p.active {
		return
	}
	p.child.mu.Lock()
	_, _, startFailErr := p.s.applyLifecycle(p.child, lifecycleSignal{kind: signalAttemptStartFailed, class: p.child.lc.class})
	p.child.mu.Unlock()
	if startFailErr != nil {
		p.s.reportLifecycleError(p.child, startFailErr)
	}
}

func (s *Supervisor) runLoopChild(ctx context.Context, child *childRuntime, cfg *looprunner.LoopConfig, timeoutSec, maxRetries int, agent, agentProfile, model, thinking, serverURL, backend string) {
	// Registered first so it runs last: the join closes only after the
	// teardown defer's post-completion work is done (test teardown joins on
	// it before reading lifecycle counters).
	defer child.closeRunDone()
	// SpawnParams.Timeout is an enforceable execution deadline for loop
	// children, not just a direct-run feature: the whole loop — every phase
	// attempt, retry, and nudge — stops at the shared wall-clock limit.
	if timeoutSec > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.Now().Add(time.Duration(timeoutSec)*time.Second))
		defer cancel()
	}
	var brokerAttemptIDs []string
	var brokerAttemptIDsMu sync.Mutex
	sessions := newWorkflowSessionTracker()
	defer func() {
		panicked := false
		if r := recover(); r != nil {
			panicked = true
			fmt.Fprintf(s.stderrWriter(), "avenor stable: child %s panic: %v\n", child.id, r)
			s.emitChildError(child, fmt.Sprintf("panic: %v", r), "error")
			if final, ok := sessions.latest(); ok {
				s.finalizeWorkflowChild(child, final)
			}
			if child.sentinelFile != "" {
				cli.WriteSentinel(child.sentinelFile, 1, child.sessionID(), "error", s.runID, s.stderrWriter())
			}
		}
		s.recordWorkflowTermination(child, panicked, ctx)
		s.beginChildShutdown(child)
		s.closeChildEventWriter(child)
		s.permissions.clearRuntimePermissionOptions(child.id)
		// Keep the completed workflow runtime as a status tombstone. Its final
		// authoritative phase identity is required by status and follow-up after
		// all live phase providers have been removed.
		if s.broker != nil {
			brokerAttemptIDsMu.Lock()
			ids := make([]string, len(brokerAttemptIDs))
			copy(ids, brokerAttemptIDs)
			brokerAttemptIDsMu.Unlock()
			for _, rid := range ids {
				s.broker.DeleteRun(rid)
			}
		}
		s.finishRunEnded(child)
		// Close the notification gate and wait for in-flight lifecycle pushes
		// before retiring the workflow run on the broker; over parentlink,
		// DeleteRun retracts the child's credential at the parent broker.
		child.closeAndWaitParentNotifies()
		if s.broker != nil {
			s.broker.DeleteRun(child.id)
		}
	}()

	if s.broker != nil {
		s.ensureChildBrokerRun(child)
	}
	taggedWriter := newRuntimeFanoutWriter(s, child,
		cli.NewEventMetadata(s.runID, child.label, child.id), newRecorderFor(s, child.id))
	s.setFanoutWriter(child, taggedWriter)

	var selectionMu sync.Mutex
	resolvedSelections := make(map[string]rosterconfig.ResolvedSelection)
	var opts looprunner.RunOptions
	opts = looprunner.RunOptions{
		WorkDir:    child.dir,
		RunID:      s.runID,
		EventSink:  taggedWriter,
		Config:     cfg,
		MaxRetries: maxRetries,
		Broker:     s.broker,
		PhaseAttempt: func(ctx context.Context, phase phaseconfig.Phase, attemptNum int, iteration int, prevSessionID string) (looprunner.PhaseAttemptResult, error) {
			prep := s.beginWorkflowPhaseAttempt(child)
			defer prep.finish()
			phaseRoster, phaseRosterFile := prep.preparing()

			selectionMu.Lock()
			selection, cached := resolvedSelections[phase.Name]
			selectionMu.Unlock()
			if !cached {
				runBackend := backend
				if runBackend == "" {
					runBackend = cli.DefaultBackend
				}
				var resolveErr error
				selection, resolveErr = resolveStablePhaseSelection(phaseRoster, runBackend, agent, model, phase, true)
				if resolveErr != nil {
					return looprunner.PhaseAttemptResult{ExitCode: 1}, resolveErr
				}
				selectionMu.Lock()
				resolvedSelections[phase.Name] = selection
				selectionMu.Unlock()
			}
			// A roster entry supplies a default; an explicit run-level level
			// wins. The merge runs on the cached path too, and the merged
			// value is what ValidateThinkingForBackend and StartOptions see.
			phaseThinking := thinking
			if thinking == "" {
				phaseThinking = selection.Thinking
			}
			if resolveErr := runtime.ValidateThinkingForBackend(selection.Backend, phaseThinking); resolveErr != nil {
				return looprunner.PhaseAttemptResult{ExitCode: 1}, resolveErr
			}

			identity := effectiveIdentity{
				Backend: selection.Backend, Agent: selection.Agent, Model: selection.Model,
				AgentProfile: agentProfile, RosterFile: phaseRosterFile, RosterEntry: phase.RosterEntry,
				LaunchWrapper: child.launchWrapper, Launch: selection.Launch,
			}
			var resumeErr error
			identity, resumeErr = s.resolveWorkflowResumeIdentity(prevSessionID, identity)
			if resumeErr != nil {
				return looprunner.PhaseAttemptResult{ExitCode: 1}, resumeErr
			}

			persistOpt := rosterconfig.MergePersistChoice(child.persistChoice, selection.PersistSessions)
			startOpts := runtime.StartOptions{
				Agent:           identity.Agent,
				AgentProfile:    identity.AgentProfile,
				Label:           child.label,
				Model:           identity.Model,
				Thinking:        phaseThinking,
				PersistSessions: persistOpt,
				Dir:             child.dir,
				ServerURL:       serverURL,
				RuntimeID:       child.id,
				Broker:          s.broker,
				BrokerToken:     child.brokerToken,
				LaunchWrapper:   child.launchWrapper,
				Launch:          identity.Launch,
				Provenance:      runtime.PhaseLaunchProvenance(child.id, runtime.LaunchKindLoop, phase.Name, child.label, &iteration, attemptNum),
			}

			resumeID := prevSessionID

			var brokerRunID string
			attemptWriter := taggedWriter
			if s.broker != nil {
				brokerRunID = broker.MakeToken()
				s.broker.CreateRun(brokerRunID, "")
				brokerAttemptIDsMu.Lock()
				brokerAttemptIDs = append(brokerAttemptIDs, brokerRunID)
				brokerAttemptIDsMu.Unlock()
				attemptWriter = taggedWriter.withRecorder(broker.NewRecorder(s.broker, brokerRunID))
			}
			s.setFanoutWriter(child, attemptWriter)

			if opts.SeedMessage != nil && s.broker != nil && brokerRunID != "" {
				payload, _ := json.Marshal(opts.SeedMessage)
				_ = s.broker.SendTo(opts.SeedMessage.FromRunID, brokerRunID, "agent_message", payload, "")
			}

			provider, err := s.newProviderFunc(startOpts, identity.Backend)
			if err != nil {
				return looprunner.PhaseAttemptResult{ExitCode: 1, BrokerRunID: brokerRunID}, fmt.Errorf("create provider: %w", err)
			}
			var providerLifecycle *permissionProviderLifecycle
			defer func() {
				if providerLifecycle == nil {
					if closer, ok := provider.(interface{ Close() error }); ok {
						_ = closer.Close()
					}
				}
			}()

			session, err := cli.ResumeSession(ctx, provider, identity.Backend, startOpts, resumeID)
			if err != nil {
				return looprunner.PhaseAttemptResult{ExitCode: 1, BrokerRunID: brokerRunID}, fmt.Errorf("start session: %w", err)
			}
			// The attempt launched with the phase's effective choice: record the
			// resolved fact on the child so the resume gate matches the session
			// the phases actually wrote.
			s.recordSessionPersistFact(child, identity.Backend, persistOpt)
			attempt, err := s.registerSessionAttempt(session.SessionID, identity, provider, resumeID)
			if err != nil {
				return looprunner.PhaseAttemptResult{ExitCode: 1, BrokerRunID: brokerRunID}, err
			}
			defer s.releaseSessionAttempt(attempt)
			identity = attempt.identity
			providerLifecycle = s.beginWorkflowAttempt(child, provider, session, identity)
			prep.markActive()
			providerTurn, admitted := s.beginChildProviderTurn(child, providerLifecycle)
			if !admitted {
				s.closeChildProvider(child, providerLifecycle)
				s.endWorkflowAttempt(child, provider)
				return looprunner.PhaseAttemptResult{ExitCode: 130, SessionID: session.SessionID, StopReason: "cancelled", BrokerRunID: brokerRunID}, nil
			}
			defer func() {
				s.closeChildProvider(child, providerLifecycle)
				s.endWorkflowAttempt(child, provider)
			}()

			eventCtx, cancelEvents := context.WithCancel(ctx)
			defer cancelEvents()

			eventCh, err := provider.Events(eventCtx, session.SessionID)
			if err != nil {
				return looprunner.PhaseAttemptResult{ExitCode: 1, BrokerRunID: brokerRunID}, fmt.Errorf("subscribe events: %w", err)
			}

			preAdoptionID := session.SessionID

			promptDone := make(chan error, 1)
			go func() {
				promptDone <- providerTurn.Prompt(context.Background(), session.SessionID, phase.Prompt)
			}()

			// Each phase attempt derives its own timer from the shared run
			// deadline, so this waiter cannot consume or miss another
			// attempt's tick.
			result := cli.WaitForSession(ctx, provider, cli.SessionWaitConfig{
				EventCh:                eventCh,
				PromptDone:             promptDone,
				SessionID:              session.SessionID,
				RunID:                  s.runID,
				RunLabel:               child.label,
				PermissionClaimScope:   child.id,
				AutoApprove:            child.autoApprove,
				PermissionClaimTimeout: child.permClaimTimeout,
				Deadline:               deadlineFromContext(ctx),
				// adoptSessionID propagates the authoritative conversation id onto
				// the phase-local session, which is authoritative for retries,
				// resume, and the terminal sentinel. It also updates the aggregate
				// child record when this phase is still the active one.
				AcceptSessionID: func(externalID string) bool {
					return s.adoptSessionAttempt(child, attempt, preAdoptionID, externalID)
				},
				AdoptSessionID: func(externalID string) {
					session.SessionID = externalID
				},
			}, cli.SessionWaitDeps{
				Writer:        attemptWriter,
				FileHandler:   child.fileHandler,
				ControlServer: s.control,
				PreparePermissionClaim: func(ctx context.Context, scope, requestID string, state control.PermissionResolverState, options []any) bool {
					return s.prepareChildPermissionClaim(ctx, child, providerLifecycle, attemptWriter, session.SessionID, scope, requestID, state, options)
				},
				Stderr:       s.stderrWriter(),
				ProviderTurn: providerTurn,
			})

			sessions.remember(phase.Name, session.SessionID, identity)
			return looprunner.PhaseAttemptResult{
				ExitCode:      result.ExitCode,
				SessionID:     session.SessionID,
				StopReason:    result.StopReason,
				RetryAfter:    result.RetryAfter,
				LoopDirective: result.LoopDirective,
				LoopLabel:     result.LoopLabel,
				BrokerRunID:   brokerRunID,
				Result:        result.Result,
			}, nil
		},
	}

	result, err := looprunner.Run(ctx, opts)

	// Loop phases are sequential, so completion sequence identifies the final
	// authoritative phase across iterations, early markers, failures, and post
	// phases. Finalize before every error return so the tombstone and sentinel
	// cannot retain whichever aggregate attempt happened to update child last.
	finalSession, hasFinal := sessions.latest()
	if result.SessionID != "" && result.ExitCode != 0 {
		if identity, ok := s.sessionIdentity(result.SessionID); ok {
			finalSession, hasFinal = workflowSession{SessionID: result.SessionID, Identity: identity}, true
		}
	}
	if hasFinal {
		s.finalizeWorkflowChild(child, finalSession)
	}
	if err != nil {
		child.mu.Lock()
		child.exitCode = 1
		child.mu.Unlock()
		if child.sentinelFile != "" {
			cli.WriteSentinel(child.sentinelFile, 1, child.sessionID(), "error", s.runID, s.stderrWriter())
		}
		return
	}
	child.mu.Lock()
	child.exitCode = result.ExitCode
	child.mu.Unlock()
	child.stashWorkflowTerminalMarker(result.MarkerDirective, result.MarkerLabel)

	// When every iteration phase returns end_turn, looprunner stops at
	// max_iterations with result.SessionID == "". Use the latest adopted child
	// session ID to populate the terminal sentinel.
	if result.SessionID == "" {
		result.SessionID = child.sessionID()
	}

	if child.sentinelFile != "" {
		if result.Reason != "" {
			cli.WriteSentinelResult(child.sentinelFile, result.ExitCode, result.SessionID, result.StopReason, s.runID, result.RetryAfter, result.Reason, "", s.stderrWriter())
		} else {
			cli.WriteSentinelResult(child.sentinelFile, result.ExitCode, result.SessionID, result.StopReason, s.runID, result.RetryAfter, "", "", s.stderrWriter())
		}
	}
}

func (s *Supervisor) runTeamChild(ctx context.Context, child *childRuntime, cfg *teamrunner.TeamConfig, timeoutSec, maxRetries int, agent, agentProfile, model, thinking, serverURL, backend string) {
	// Registered first so it runs last: the join closes only after the
	// teardown defer's post-completion work is done (test teardown joins on
	// it before reading lifecycle counters).
	defer child.closeRunDone()
	// SpawnParams.Timeout is an enforceable execution deadline for team
	// children: every member, retry, and nudge stops at the shared
	// wall-clock limit, while ordinary member failure still leaves peers
	// running (the deadline, not member failure, is what cancels).
	if timeoutSec > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.Now().Add(time.Duration(timeoutSec)*time.Second))
		defer cancel()
	}
	var brokerAttemptIDs []string
	var brokerAttemptIDsMu sync.Mutex
	sessions := newWorkflowSessionTracker()
	defer func() {
		panicked := false
		if r := recover(); r != nil {
			panicked = true
			fmt.Fprintf(s.stderrWriter(), "avenor stable: child %s panic: %v\n", child.id, r)
			s.emitChildError(child, fmt.Sprintf("panic: %v", r), "error")
			if final, ok := sessions.final(cfg.Post, cfg.Team, cfg.Pre); ok {
				s.finalizeWorkflowChild(child, final)
			}
			if child.sentinelFile != "" {
				cli.WriteSentinel(child.sentinelFile, 1, child.sessionID(), "error", s.runID, s.stderrWriter())
			}
		}
		s.recordWorkflowTermination(child, panicked, ctx)
		s.beginChildShutdown(child)
		s.closeChildEventWriter(child)
		s.permissions.clearRuntimePermissionOptions(child.id)
		// Keep the completed workflow runtime as a status tombstone. Its final
		// authoritative phase identity is required by status and follow-up after
		// all live phase providers have been removed.
		if s.broker != nil {
			brokerAttemptIDsMu.Lock()
			ids := make([]string, len(brokerAttemptIDs))
			copy(ids, brokerAttemptIDs)
			brokerAttemptIDsMu.Unlock()
			for _, rid := range ids {
				s.broker.DeleteRun(rid)
			}
		}
		s.finishRunEnded(child)
		// Close the notification gate and wait for in-flight lifecycle pushes
		// before retiring the workflow run on the broker; over parentlink,
		// DeleteRun retracts the child's credential at the parent broker.
		child.closeAndWaitParentNotifies()
		if s.broker != nil {
			s.broker.DeleteRun(child.id)
		}
	}()

	if s.broker != nil {
		s.ensureChildBrokerRun(child)
	}
	taggedWriter := newRuntimeFanoutWriter(s, child,
		cli.NewEventMetadata(s.runID, child.label, child.id), newRecorderFor(s, child.id))
	s.setFanoutWriter(child, taggedWriter)

	var selectionMu sync.Mutex
	resolvedSelections := make(map[string]rosterconfig.ResolvedSelection)
	var sessionBrokerRuns teamrunner.GroupRuns
	var opts teamrunner.RunOptions
	opts = teamrunner.RunOptions{
		WorkDir:    child.dir,
		RunID:      s.runID,
		EventSink:  taggedWriter,
		Config:     cfg,
		MaxRetries: maxRetries,
		Broker:     s.broker,
		PhaseAttempt: func(ctx context.Context, phase phaseconfig.Phase, attemptNum int, prevSessionID string) (teamrunner.PhaseAttemptResult, error) {
			prep := s.beginWorkflowPhaseAttempt(child)
			defer prep.finish()
			phaseRoster, phaseRosterFile := prep.preparing()

			selectionMu.Lock()
			selection, cached := resolvedSelections[phase.Name]
			selectionMu.Unlock()
			if !cached {
				runBackend := backend
				if runBackend == "" {
					runBackend = cli.DefaultBackend
				}
				var resolveErr error
				selection, resolveErr = resolveStablePhaseSelection(phaseRoster, runBackend, agent, model, phase, false)
				if resolveErr != nil {
					return teamrunner.PhaseAttemptResult{ExitCode: 1}, resolveErr
				}
				selectionMu.Lock()
				resolvedSelections[phase.Name] = selection
				selectionMu.Unlock()
			}
			// A roster entry supplies a default; an explicit run-level level
			// wins. The merge runs on the cached path too, and the merged
			// value is what ValidateThinkingForBackend and StartOptions see.
			phaseThinking := thinking
			if thinking == "" {
				phaseThinking = selection.Thinking
			}
			if resolveErr := runtime.ValidateThinkingForBackend(selection.Backend, phaseThinking); resolveErr != nil {
				return teamrunner.PhaseAttemptResult{ExitCode: 1}, resolveErr
			}
			identity := effectiveIdentity{
				Backend: selection.Backend, Agent: selection.Agent, Model: selection.Model,
				AgentProfile: agentProfile, RosterFile: phaseRosterFile, RosterEntry: phase.RosterEntry,
				LaunchWrapper: child.launchWrapper, Launch: selection.Launch,
			}
			var resumeErr error
			identity, resumeErr = s.resolveWorkflowResumeIdentity(prevSessionID, identity)
			if resumeErr != nil {
				return teamrunner.PhaseAttemptResult{ExitCode: 1}, resumeErr
			}
			persistOpt := rosterconfig.MergePersistChoice(child.persistChoice, selection.PersistSessions)
			startOpts := runtime.StartOptions{
				Agent:           identity.Agent,
				AgentProfile:    identity.AgentProfile,
				Label:           child.label,
				Model:           identity.Model,
				Thinking:        phaseThinking,
				PersistSessions: persistOpt,
				Dir:             child.dir,
				ServerURL:       serverURL,
				RuntimeID:       child.id,
				Broker:          s.broker,
				BrokerToken:     child.brokerToken,
				LaunchWrapper:   child.launchWrapper,
				Launch:          identity.Launch,
				Provenance:      runtime.PhaseLaunchProvenance(child.id, runtime.LaunchKindTeam, phase.Name, child.label, nil, attemptNum),
			}

			resumeID := prevSessionID

			var brokerRunID string
			var reused bool
			attemptWriter := taggedWriter
			if s.broker != nil {
				if cfg.Group {
					var err error
					reused, err = sessionBrokerRuns.Prepare(&startOpts, phase.Name, prevSessionID, child.repo)
					if err != nil {
						return teamrunner.PhaseAttemptResult{ExitCode: 1}, err
					}
					brokerRunID = startOpts.RuntimeID
				} else {
					brokerRunID = broker.MakeToken()
					s.broker.CreateRun(brokerRunID, "")
				}
				if !reused {
					brokerAttemptIDsMu.Lock()
					brokerAttemptIDs = append(brokerAttemptIDs, brokerRunID)
					brokerAttemptIDsMu.Unlock()
				}
				attemptWriter = taggedWriter.withRecorder(broker.NewRecorder(s.broker, brokerRunID))
			}
			s.setFanoutWriter(child, attemptWriter)

			if !reused && opts.SeedMessage != nil && s.broker != nil && brokerRunID != "" {
				payload, _ := json.Marshal(opts.SeedMessage)
				_ = s.broker.SendTo(opts.SeedMessage.FromRunID, brokerRunID, "agent_message", payload, "")
			}

			provider, err := s.newProviderFunc(startOpts, identity.Backend)
			if err != nil {
				return teamrunner.PhaseAttemptResult{ExitCode: 1, BrokerRunID: brokerRunID}, fmt.Errorf("create provider: %w", err)
			}
			var providerLifecycle *permissionProviderLifecycle
			defer func() {
				if providerLifecycle == nil {
					if closer, ok := provider.(interface{ Close() error }); ok {
						_ = closer.Close()
					}
				}
			}()

			session, err := cli.ResumeSession(ctx, provider, identity.Backend, startOpts, resumeID)
			if err != nil {
				return teamrunner.PhaseAttemptResult{ExitCode: 1, BrokerRunID: brokerRunID}, fmt.Errorf("start session: %w", err)
			}
			// The attempt launched with the phase's effective choice: record the
			// resolved fact on the child so the resume gate matches the session
			// the phases actually wrote.
			s.recordSessionPersistFact(child, identity.Backend, persistOpt)
			attempt, err := s.registerSessionAttempt(session.SessionID, identity, provider, resumeID)
			if err != nil {
				return teamrunner.PhaseAttemptResult{ExitCode: 1, BrokerRunID: brokerRunID}, err
			}
			defer s.releaseSessionAttempt(attempt)
			identity = attempt.identity
			providerLifecycle = s.beginWorkflowAttempt(child, provider, session, identity)
			prep.markActive()
			providerTurn, admitted := s.beginChildProviderTurn(child, providerLifecycle)
			if !admitted {
				s.closeChildProvider(child, providerLifecycle)
				s.endWorkflowAttempt(child, provider)
				return teamrunner.PhaseAttemptResult{ExitCode: 130, SessionID: session.SessionID, StopReason: "cancelled", BrokerRunID: brokerRunID}, nil
			}
			defer func() {
				s.closeChildProvider(child, providerLifecycle)
				s.endWorkflowAttempt(child, provider)
			}()

			eventCtx, cancelEvents := context.WithCancel(ctx)
			defer cancelEvents()

			eventCh, err := provider.Events(eventCtx, session.SessionID)
			if err != nil {
				return teamrunner.PhaseAttemptResult{ExitCode: 1, BrokerRunID: brokerRunID}, fmt.Errorf("subscribe events: %w", err)
			}

			preAdoptionID := session.SessionID
			if cfg.Group && s.broker != nil {
				sessionBrokerRuns.Remember(preAdoptionID, startOpts)
			}

			promptDone := make(chan error, 1)
			go func() {
				promptDone <- providerTurn.Prompt(context.Background(), preAdoptionID, phase.Prompt)
			}()

			// Each member attempt derives its own timer from the shared run
			// deadline, so this waiter cannot consume or miss another
			// attempt's tick.
			result := cli.WaitForSession(ctx, provider, cli.SessionWaitConfig{
				EventCh:                eventCh,
				PromptDone:             promptDone,
				SessionID:              session.SessionID,
				RunID:                  s.runID,
				RunLabel:               child.label,
				PermissionClaimScope:   child.id,
				AutoApprove:            child.autoApprove,
				PermissionClaimTimeout: child.permClaimTimeout,
				Deadline:               deadlineFromContext(ctx),
				// adoptSessionID propagates the authoritative conversation id onto
				// the phase-local session, which is authoritative for retries,
				// resume, and the terminal sentinel. It also updates the aggregate
				// child record when this phase is still the active one.
				AcceptSessionID: func(externalID string) bool {
					return s.adoptSessionAttempt(child, attempt, preAdoptionID, externalID)
				},
				AdoptSessionID: func(externalID string) {
					session.SessionID = externalID
					if cfg.Group && s.broker != nil {
						sessionBrokerRuns.Remember(externalID, startOpts)
					}
				},
			}, cli.SessionWaitDeps{
				Writer:        attemptWriter,
				FileHandler:   child.fileHandler,
				ControlServer: s.control,
				PreparePermissionClaim: func(ctx context.Context, scope, requestID string, state control.PermissionResolverState, options []any) bool {
					return s.prepareChildPermissionClaim(ctx, child, providerLifecycle, attemptWriter, session.SessionID, scope, requestID, state, options)
				},
				Stderr:       s.stderrWriter(),
				ProviderTurn: providerTurn,
			})

			sessions.remember(phase.Name, session.SessionID, identity)
			return teamrunner.PhaseAttemptResult{
				ExitCode:      result.ExitCode,
				SessionID:     session.SessionID,
				StopReason:    result.StopReason,
				RetryAfter:    result.RetryAfter,
				LoopDirective: result.LoopDirective,
				LoopLabel:     result.LoopLabel,
				Output:        result.Output,
				FinalReply:    result.FinalReply,
				BrokerRunID:   brokerRunID,
				Result:        result.Result,
			}, nil
		},
	}

	result, err := teamrunner.Run(ctx, opts)

	// Parallel member completion order is nondeterministic. Team configuration
	// order (with post/pre precedence) defines the final authoritative phase on
	// both success and failure. Finalize before every error return so callback
	// timing cannot choose the tombstone identity.
	finalSession, hasFinal := sessions.final(cfg.Post, cfg.Team, cfg.Pre)
	if result.SessionID != "" && result.ExitCode != 0 {
		if identity, ok := s.sessionIdentity(result.SessionID); ok {
			finalSession, hasFinal = workflowSession{SessionID: result.SessionID, Identity: identity}, true
		}
	}
	if hasFinal {
		s.finalizeWorkflowChild(child, finalSession)
	}
	if err != nil {
		child.mu.Lock()
		child.exitCode = 1
		child.mu.Unlock()
		if child.sentinelFile != "" {
			cli.WriteSentinel(child.sentinelFile, 1, child.sessionID(), "error", s.runID, s.stderrWriter())
		}
		return
	}
	child.mu.Lock()
	child.exitCode = result.ExitCode
	child.mu.Unlock()
	child.stashWorkflowTerminalMarker(result.MarkerDirective, result.MarkerLabel)

	// A successful team can finish all members and post phases with end_turn.
	// The aggregate RunResult then has no authoritative SessionID. Use the latest
	// adopted child session ID to populate the terminal sentinel.
	if result.SessionID == "" {
		result.SessionID = child.sessionID()
	}

	if child.sentinelFile != "" {
		if result.Reason != "" {
			cli.WriteSentinelResult(child.sentinelFile, result.ExitCode, result.SessionID, result.StopReason, s.runID, result.RetryAfter, result.Reason, "", s.stderrWriter())
		} else {
			cli.WriteSentinelResult(child.sentinelFile, result.ExitCode, result.SessionID, result.StopReason, s.runID, result.RetryAfter, "", "", s.stderrWriter())
		}
	}
}

type childAttemptResult struct {
	exitCode   int
	sessionID  string
	stopReason string
	retryAfter int64
}

func (c *childRuntime) dequeuePrompt() (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lc.isCompleted() || len(c.promptQueue) == 0 {
		return "", false
	}
	prompt := c.promptQueue[0]
	c.promptQueue = c.promptQueue[1:]
	if c.lc.isParked() {
		c.promptClaimed = true
	}
	return prompt, true
}

func (c *childRuntime) waitForNextPrompt(s *Supervisor, ctx context.Context, parkedTimeout time.Duration) (string, bool) {
	var parkedTimeoutCh <-chan time.Time
	if parkedTimeout > 0 {
		timer := time.NewTimer(parkedTimeout)
		defer timer.Stop()
		parkedTimeoutCh = timer.C
	}
	for {
		if prompt, ok := c.dequeuePrompt(); ok {
			// promptDequeued is observational: no activity or admission effect
			// (continuation probes use their own signals).
			c.mu.Lock()
			_, _, err := s.applyLifecycle(c, lifecycleSignal{kind: signalPromptDequeued, class: c.lc.class})
			c.mu.Unlock()
			if err != nil {
				s.reportLifecycleError(c, err)
			}
			return prompt, true
		}
		c.mu.Lock()
		if c.lc.isCompleted() {
			c.mu.Unlock()
			return "", false
		}
		ch := c.promptCh
		c.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return "", false
		case <-parkedTimeoutCh:
			// The grace window for a follow-up prompt elapsed. Whether its
			// session survives for a later cross-process resume is
			// backend-dependent, not guaranteed. Take a prompt that raced the
			// deadline and end the runtime in one critical section, so a
			// prompt queued before the deadline is honored while later
			// RuntimePrompt calls see the runtime ended instead of queueing
			// onto a runtime about to reap.
			c.mu.Lock()
			prompt, ok, err := c.drainQueuedPromptOrCloseAdmission(s)
			if err != nil && !ok {
				s.parkTimeoutFailSafe(c)
			}
			c.mu.Unlock()
			if err != nil {
				s.reportLifecycleError(c, err)
			}
			return prompt, ok
		}
	}
}

// drainQueuedPromptOrCloseAdmission takes the queued prompt that a parked
// runtime is about to run, or closes admission when the queue is empty so no
// later prompt is accepted onto a runtime that is ending. The caller must hold
// c.mu: the queue check and the admission close are one atomic decision.
func (c *childRuntime) drainQueuedPromptOrCloseAdmission(s *Supervisor) (string, bool, error) {
	if len(c.promptQueue) > 0 {
		prompt := c.promptQueue[0]
		c.promptQueue = c.promptQueue[1:]
		c.promptClaimed = true
		_, _, err := s.applyLifecycle(c, lifecycleSignal{kind: signalPromptDequeued, class: c.lc.class})
		return prompt, true, err
	}
	// parkTimedOut commits completion -> admission-closed under the same mu
	// as the queue check. No waiter settle, no done close.
	_, _, err := s.applyLifecycle(c, lifecycleSignal{kind: signalParkTimedOut, class: c.lc.class})
	return "", false, err
}

// endNoParkTurn ends a successful turn of a run that opted out of parking,
// unless a prompt was queued before the turn ended: that prompt runs as the
// next turn exactly as the park wait would run one. The run parks just long
// enough for the drain-or-close step, which keeps the decision in one child.mu
// section instead of a second queue-drain mechanism. It reports whether a
// prompt was taken; when it reports false the run ends through teardown.
func (s *Supervisor) endNoParkTurn(child *childRuntime, runKind runKind, result childAttemptResult, stopReason string) (string, bool) {
	child.mu.Lock()
	_, parkEff, parkErr := s.applyLifecycle(child, lifecycleSignal{
		kind: signalParkRequested, class: child.lc.class, runKind: runKind,
	})
	if parkErr == nil {
		child.warmResumePending = false
		child.promptClaimed = false
	}
	var prompt string
	var drained bool
	var drainErr error
	if parkErr == nil {
		prompt, drained, drainErr = child.drainQueuedPromptOrCloseAdmission(s)
		if drainErr != nil && !drained {
			s.parkTimeoutFailSafe(child)
		}
		if drainErr == nil && !drained {
			// The empty-queue end is the park wait's not-ok path: leave the
			// parked form here so teardown does not run on a run that still
			// reads as parked.
			_, _, drainErr = s.applyLifecycle(child, lifecycleSignal{kind: signalParkWaitEnded, class: child.lc.class})
		}
	}
	child.mu.Unlock()
	s.executeDeferredLifecycleEffects(child, parkEff)
	if parkErr != nil {
		// The outcome sentinel already ran; the fail-safe only ends the run and
		// signals the capacity the park would have freed.
		s.reportLifecycleError(child, parkErr)
		fault := resultFault(result, stopReason)
		fault.sentinelWritten = true
		fault.parkPath = true
		s.failSafeRunChildTransition(child, fault)
		return "", false
	}
	if drainErr != nil {
		s.reportLifecycleError(child, drainErr)
	}
	return prompt, drained
}

func (c *childRuntime) signalPrompt() {
	select {
	case c.promptCh <- struct{}{}:
	default:
	}
}

func (c *childRuntime) sessionID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.session.SessionID
}

// authoritativeIdentityEqual compares the ownership fields that every resume
// path resolves to a complete value. LaunchWrapper is compared separately: it
// is optional on direct resumes (omission inherits), so equality semantics
// differ per path.
func authoritativeIdentityEqual(left, right effectiveIdentity) bool {
	return left.Backend == right.Backend && left.Agent == right.Agent && left.Model == right.Model &&
		left.AgentProfile == right.AgentProfile && left.Launch.Equal(right.Launch)
}

// launchWrapperSupplied reports whether a resume request carries an explicit
// wrapper. Roster entries do not carry wrappers (docs/backends.md), so an
// omitted wrapper must inherit the session's authoritative one instead of
// reading as a mismatch against it.
func launchWrapperSupplied(wrapper []string) bool {
	return len(wrapper) > 0
}

func resumeIdentityConflict(sessionID, field, supplied, authoritative string) error {
	return fmt.Errorf("cannot resume session %q with %s %q: session belongs to %s %q", sessionID, field, supplied, field, authoritative)
}

// launchWrapperDisplay renders a wrapper argv for identity-conflict messages.
func launchWrapperDisplay(wrapper []string) string {
	if len(wrapper) == 0 {
		return "(none)"
	}
	return strings.Join(wrapper, " ")
}

// resolveDirectResumeIdentity restores omitted identity fields from the
// authoritative session mapping and rejects explicit conflicts. A roster
// selector is complete: it must still resolve to the stored identity, and its
// logical selector must match, so a changed roster can never rewrite ownership.
func (s *Supervisor) resolveDirectResumeIdentity(sessionID string, supplied, resolved effectiveIdentity) (effectiveIdentity, error) {
	mapped, ok := s.sessionIdentity(sessionID)
	if !ok {
		return resolved, nil
	}
	// Both direct paths share this rule: a supplied wrapper that differs
	// conflicts, an omitted one inherits the authoritative value. Roster
	// entries never carry wrappers, so the roster path cannot rely on
	// resolved.LaunchWrapper being non-empty.
	if launchWrapperSupplied(supplied.LaunchWrapper) && !slices.Equal(supplied.LaunchWrapper, mapped.LaunchWrapper) {
		return effectiveIdentity{}, resumeIdentityConflict(sessionID, "launch_wrapper",
			launchWrapperDisplay(supplied.LaunchWrapper), launchWrapperDisplay(mapped.LaunchWrapper))
	}
	// The launch spec is always resolved before a provider exists, for a
	// backend that owns one even when no roster entry is selected, so a
	// difference here is a real change of executable, args or settings.
	if field := backendlaunch.Diff(resolved.Launch, mapped.Launch); field != "" {
		return effectiveIdentity{}, resumeIdentityConflict(sessionID, field,
			resolved.Launch.Value(field), mapped.Launch.Value(field))
	}
	if supplied.RosterFile != "" || supplied.RosterEntry != "" {
		if supplied.RosterFile != mapped.RosterFile || supplied.RosterEntry != mapped.RosterEntry {
			return effectiveIdentity{}, fmt.Errorf("cannot resume session %q with a different roster selector", sessionID)
		}
		if !authoritativeIdentityEqual(resolved, mapped) {
			return effectiveIdentity{}, fmt.Errorf("cannot resume session %q: roster identity conflicts with the authoritative session identity", sessionID)
		}
		return mapped, nil
	}
	for _, check := range []struct{ field, value, authoritative string }{
		{"backend", supplied.Backend, mapped.Backend},
		{"agent", supplied.Agent, mapped.Agent},
		{"model", supplied.Model, mapped.Model},
		{"agent_profile", supplied.AgentProfile, mapped.AgentProfile},
	} {
		if check.value != "" && check.value != check.authoritative {
			return effectiveIdentity{}, resumeIdentityConflict(sessionID, check.field, check.value, check.authoritative)
		}
	}
	return mapped, nil
}

// resolveWorkflowResumeIdentity treats a phase selection as complete. Resuming
// with a changed phase agent/model/profile is as unsafe as changing backend, so
// reject it before provider creation rather than silently replacing the map.
// The wrapper comparison stays strict: resolved.LaunchWrapper carries the
// run's configured wrapper on every attempt (phases cannot override it and
// there is no omission channel), so any difference is a real config change.
func (s *Supervisor) resolveWorkflowResumeIdentity(sessionID string, resolved effectiveIdentity) (effectiveIdentity, error) {
	if sessionID == "" {
		return resolved, nil
	}
	mapped, ok := s.sessionIdentity(sessionID)
	if !ok {
		return resolved, nil
	}
	if !slices.Equal(resolved.LaunchWrapper, mapped.LaunchWrapper) {
		return effectiveIdentity{}, resumeIdentityConflict(sessionID, "launch_wrapper",
			launchWrapperDisplay(resolved.LaunchWrapper), launchWrapperDisplay(mapped.LaunchWrapper))
	}
	if field := backendlaunch.Diff(resolved.Launch, mapped.Launch); field != "" {
		return effectiveIdentity{}, resumeIdentityConflict(sessionID, field,
			resolved.Launch.Value(field), mapped.Launch.Value(field))
	}
	if !authoritativeIdentityEqual(resolved, mapped) {
		return effectiveIdentity{}, fmt.Errorf("cannot resume session %q: phase identity conflicts with the authoritative session identity", sessionID)
	}
	return mapped, nil
}

// registerSessionAttempt atomically claims a session ID for one provider
// attempt. Identity mappings are immutable, while active ownership is released
// at attempt cleanup. This rejects provisional and authoritative ID collisions
// even when team providers start concurrently.
func (s *Supervisor) registerSessionAttempt(sessionID string, identity effectiveIdentity, provider runtime.Provider, resumeID string) (*sessionAttempt, error) {
	if sessionID == "" {
		return nil, fmt.Errorf("provider returned an empty session ID")
	}
	s.sessionIdentityMu.Lock()
	defer s.sessionIdentityMu.Unlock()
	if s.sessionIdentities == nil {
		s.sessionIdentities = make(map[string]sessionIdentityEntry)
	}
	if s.sessionOwners == nil {
		s.sessionOwners = make(map[string]*sessionAttempt)
	}
	if _, owned := s.sessionOwners[sessionID]; owned {
		return nil, fmt.Errorf("session ID %q is already owned by another active provider attempt", sessionID)
	}
	mapped, wasMapped := s.sessionIdentities[sessionID]
	if wasMapped {
		if resumeID != sessionID {
			return nil, fmt.Errorf("session ID %q collides with an existing authoritative session", sessionID)
		}
		if !authoritativeIdentityEqual(mapped.identity, identity) {
			return nil, fmt.Errorf("session ID %q is already mapped to a different authoritative identity", sessionID)
		}
		identity = mapped.identity
	} else {
		s.sessionIdentities[sessionID] = sessionIdentityEntry{identity: identity}
	}
	attempt := &sessionAttempt{
		provider: provider, identity: identity, provisionalID: sessionID,
		authoritativeID: sessionID, resumeID: resumeID, provisionalWasMapped: wasMapped,
	}
	s.sessionOwners[sessionID] = attempt
	return attempt, nil
}

// adoptSessionAttempt remaps one attempt from its provisional ID to the
// backend's authoritative ID. The map/owner update completes before
// session.start is forwarded. Updating childRuntime is best-effort presentation
// only; a parallel phase occupying the aggregate slot cannot invalidate this
// attempt's adoption.
func (s *Supervisor) adoptSessionAttempt(child *childRuntime, attempt *sessionAttempt, expectedOldID, externalID string) bool {
	if attempt == nil || externalID == "" || externalID == expectedOldID {
		return false
	}
	s.sessionIdentityMu.Lock()
	if s.sessionOwners[expectedOldID] != attempt || attempt.authoritativeID != expectedOldID {
		s.sessionIdentityMu.Unlock()
		return false
	}
	if owner, exists := s.sessionOwners[externalID]; exists && owner != attempt {
		attempt.rejected = true
		s.sessionIdentityMu.Unlock()
		return false
	}
	if mapped, exists := s.sessionIdentities[externalID]; exists {
		if externalID != attempt.resumeID || !authoritativeIdentityEqual(mapped.identity, attempt.identity) {
			attempt.rejected = true
			s.sessionIdentityMu.Unlock()
			return false
		}
	}
	s.sessionIdentities[externalID] = sessionIdentityEntry{identity: attempt.identity}
	s.sessionOwners[externalID] = attempt
	attempt.authoritativeID = externalID
	s.sessionIdentityMu.Unlock()

	child.mu.Lock()
	if child.provider == attempt.provider && child.session.SessionID == expectedOldID {
		child.session.SessionID = externalID
		child.effectiveBackend = attempt.identity.Backend
		child.effectiveAgent = attempt.identity.Agent
		child.effectiveModel = attempt.identity.Model
		child.agentProfile = attempt.identity.AgentProfile
		child.rosterFile = attempt.identity.RosterFile
		child.rosterEntry = attempt.identity.RosterEntry
		child.launch = attempt.identity.Launch
	}
	s.syncRunActivityLocked(child)
	child.mu.Unlock()
	return true
}

func (s *Supervisor) releaseSessionAttempt(attempt *sessionAttempt) {
	if attempt == nil {
		return
	}
	s.sessionIdentityMu.Lock()
	for sessionID, owner := range s.sessionOwners {
		if owner == attempt {
			delete(s.sessionOwners, sessionID)
		}
	}
	if !attempt.provisionalWasMapped && (attempt.rejected || attempt.provisionalID != attempt.authoritativeID) {
		if entry, ok := s.sessionIdentities[attempt.provisionalID]; ok && authoritativeIdentityEqual(entry.identity, attempt.identity) {
			delete(s.sessionIdentities, attempt.provisionalID)
		}
	}
	s.sessionIdentityMu.Unlock()
}

// recordSessionPersistFact records the resolved persistence of a launched
// attempt onto its child. The resume gate reads this fact; a phase's
// entry-layered choice can differ from the run-level choice the child was
// spawned with, and without the update a persisted phase session is refused
// at the gate, or a gate admit dies later on a session file no phase wrote.
func (s *Supervisor) recordSessionPersistFact(child *childRuntime, backend string, choice *bool) {
	child.mu.Lock()
	child.persistedSessions = factory.ResolvesPersistedSessions(backend, choice)
	child.mu.Unlock()
}

func resolveStablePhaseSelection(roster *rosterconfig.Config, backend, agent, model string, phase phaseconfig.Phase, loop bool) (rosterconfig.ResolvedSelection, error) {
	var entry *rosterconfig.Entry
	if phase.RosterEntry != "" {
		if roster == nil {
			return rosterconfig.ResolvedSelection{}, fmt.Errorf("phase %q roster entry %q requires a roster", phase.Name, phase.RosterEntry)
		}
		loaded, err := roster.Lookup(phase.RosterEntry)
		if err != nil {
			return rosterconfig.ResolvedSelection{}, err
		}
		// A phase is one runtime inside this workflow, not a child this
		// supervisor spawns with delegation tools, so an entry that asks for
		// them is refused instead of running without them.
		if loaded.RequestsDelegation() {
			return rosterconfig.ResolvedSelection{}, fmt.Errorf("phase %q: roster entry %q: nested delegation is not supported for loop and team phases", phase.Name, phase.RosterEntry)
		}
		entry = &loaded
	}
	return rosterconfig.Resolve(rosterconfig.ResolveInput{
		Backend:     backend,
		Agent:       agent,
		Model:       model,
		InlineAgent: phase.Agent,
		InlineModel: phase.Model,
		Roster:      entry,
		RosterEntry: phase.RosterEntry,
		Loop:        loop,
	})
}

func (s *Supervisor) rememberSessionIdentity(sessionID string, identity effectiveIdentity, _ runtime.Provider) {
	if sessionID == "" {
		return
	}
	s.sessionIdentityMu.Lock()
	if s.sessionIdentities == nil {
		s.sessionIdentities = make(map[string]sessionIdentityEntry)
	}
	if existing, ok := s.sessionIdentities[sessionID]; !ok || authoritativeIdentityEqual(existing.identity, identity) {
		if ok {
			identity = existing.identity
		}
		s.sessionIdentities[sessionID] = sessionIdentityEntry{identity: identity}
	}
	s.sessionIdentityMu.Unlock()
}

// backendSuppliedByConfig reports whether the spawn's own configuration named
// the backend: a direct selector, a roster entry, or the authoritative
// identity of the session it resumes. False means the runtime default decided.
func (s *Supervisor) backendSuppliedByConfig(params SpawnParams) bool {
	if params.Backend != "" || params.RosterEntry != "" {
		return true
	}
	_, mapped := s.sessionIdentity(params.SessionID)
	return mapped
}

func (s *Supervisor) sessionIdentity(sessionID string) (effectiveIdentity, bool) {
	entry, ok := s.sessionIdentityEntry(sessionID)
	if !ok {
		return effectiveIdentity{}, false
	}
	return entry.identity, true
}

func (s *Supervisor) sessionIdentityEntry(sessionID string) (sessionIdentityEntry, bool) {
	if sessionID == "" {
		return sessionIdentityEntry{}, false
	}
	s.sessionIdentityMu.RLock()
	entry, ok := s.sessionIdentities[sessionID]
	s.sessionIdentityMu.RUnlock()
	return entry, ok
}

func (s *Supervisor) beginWorkflowAttempt(child *childRuntime, provider runtime.Provider, session runtime.Session, identity effectiveIdentity) *permissionProviderLifecycle {
	lifecycle := newPermissionProviderLifecycle(child, provider, session.SessionID)
	child.writeMu.Lock()
	lifecycle.closing = child.lc.isShuttingDown()
	if lifecycle.closing {
		lifecycle.cancelAnswers()
	}
	child.mu.Lock()
	// attemptStarted is owned by the adapter: it commits the count. The
	// provider pairing below is imperative and runs in the same critical
	// section.
	var deferredStartErr error
	_, _, deferredStartErr = s.applyLifecycle(child, lifecycleSignal{kind: signalAttemptStarted, class: child.lc.class})
	// These fields are a presentation slot only. Attempt ownership lives in
	// sessionOwners, so parallel replacement cannot reject another provider.
	// Keep the provider and its permission lifecycle generation paired under
	// writeMu so concurrent team phases cannot route an answer across attempts.
	child.provider = provider
	child.session = session
	child.providerLifecycle = lifecycle
	child.effectiveBackend = identity.Backend
	child.effectiveAgent = identity.Agent
	child.effectiveModel = identity.Model
	child.agentProfile = identity.AgentProfile
	child.rosterFile = identity.RosterFile
	child.rosterEntry = identity.RosterEntry
	child.launch = identity.Launch
	s.syncRunActivityLocked(child)
	child.mu.Unlock()
	child.writeMu.Unlock()
	if deferredStartErr != nil {
		s.reportLifecycleError(child, deferredStartErr)
	}
	return lifecycle
}

func (s *Supervisor) endWorkflowAttempt(child *childRuntime, provider runtime.Provider) {
	child.mu.Lock()
	// The adapter owns attemptSettled: it decrements the count, clears the
	// presentation and releases the waiters on the transition to zero. The
	// provider/session teardown below is imperative and runs in the same
	// critical section.
	_, _, settledErr := s.applyLifecycle(child, lifecycleSignal{kind: signalAttemptSettled, class: child.lc.class})
	if child.provider == provider {
		sessionID := child.session.SessionID
		child.provider = nil
		// Retain only the authoritative ID. The provider's PID and other fields
		// become invalid when it closes.
		child.session = runtime.Session{SessionID: sessionID}
	}
	s.syncRunActivityLocked(child)
	child.mu.Unlock()
	if settledErr != nil {
		s.reportLifecycleError(child, settledErr)
	}
}

// finalizeWorkflowChild resets the workflow child's activity to the finalized
// state and settles its waiters. On paths that record an exit code, the caller
// writes it after this returns; panic teardown writes none.
func (s *Supervisor) finalizeWorkflowChild(child *childRuntime, final workflowSession) {
	child.mu.Lock()
	// The adapter owns workflowFinalized: it resets the count, settles the
	// waiters unconditionally and never clears presentation. The provider and
	// identity teardown below is imperative and runs in the same critical
	// section.
	sig := lifecycleSignal{kind: signalWorkflowFinalized, class: child.lc.class}
	_, _, finErr := s.applyLifecycle(child, sig)
	child.provider = nil
	child.providerLifecycle = nil
	child.session = runtime.Session{SessionID: final.SessionID}
	child.effectiveBackend = final.Identity.Backend
	child.effectiveAgent = final.Identity.Agent
	child.effectiveModel = final.Identity.Model
	child.agentProfile = final.Identity.AgentProfile
	child.rosterFile = final.Identity.RosterFile
	child.rosterEntry = final.Identity.RosterEntry
	child.launch = final.Identity.Launch
	s.syncRunActivityLocked(child)
	child.mu.Unlock()
	if finErr != nil {
		s.reportLifecycleError(child, finErr)
	}
}

func (s *Supervisor) statusIdentity(child *childRuntime, sessionID string) effectiveIdentity {
	if identity, ok := s.sessionIdentity(sessionID); ok {
		return identity
	}
	identity := effectiveIdentity{
		Backend:       child.effectiveBackend,
		Agent:         child.effectiveAgent,
		Model:         child.effectiveModel,
		AgentProfile:  child.agentProfile,
		RosterFile:    child.rosterFile,
		RosterEntry:   child.rosterEntry,
		LaunchWrapper: child.launchWrapper,
		Launch:        child.launch,
	}
	if identity.Backend == "" {
		identity.Backend = child.backend
	}
	if identity.Agent == "" {
		identity.Agent = child.agent
	}
	if identity.Model == "" {
		identity.Model = child.model
	}
	return identity
}

func parentNote(id, backend string, messagingOn bool) string {
	note := fmt.Sprintf("Your parent's broker run ID is %q (for inspection only). ", id)
	if factory.SupportsParentTarget(backend, messagingOn) {
		return note + `Report updates and findings with your surface's equivalent of avenor_message({action:"tell", target:"parent", message:"..."}). Use ask with the same target when you need a reply.` + "\n\n"
	}
	return note + "If your surface supports messaging, use tell for updates and ask for questions.\n\n"
}

func (s *Supervisor) runChildAttempt(ctx context.Context, child *childRuntime, resumeID, promptText string, launchAttempt int) childAttemptResult {
	s.stopIdleWatcher(child)
	deadline, _ := ctx.Deadline()
	child.mu.Lock()
	// The adapter owns attemptPreparing: it clears the phase presentation.
	_, _, prepErr := s.applyLifecycle(child, lifecycleSignal{kind: signalAttemptPreparing, class: child.lc.class})
	child.mu.Unlock()
	if prepErr != nil {
		s.reportLifecycleError(child, prepErr)
	}

	session, err := s.attemptSession(ctx, child, resumeID, launchAttempt)
	if err != nil {
		s.emitChildError(child, fmt.Sprintf("start session: %v", err), "error")
		// attemptStartFailed is only for a prepared attempt that never
		// incremented activity; the pre-activity return records nothing.
		child.mu.Lock()
		_, _, failErr := s.applyLifecycle(child, lifecycleSignal{kind: signalAttemptStartFailed, class: child.lc.class})
		child.mu.Unlock()
		if failErr != nil {
			s.reportLifecycleError(child, failErr)
		}
		var unavailable *runtime.MessagingUnavailableError
		if errors.As(err, &unavailable) {
			return childAttemptResult{exitCode: 1, stopReason: runtime.MessagingUnavailableStopReason}
		}
		return childAttemptResult{exitCode: 1}
	}
	child.mu.Lock()
	child.session = session
	attemptProvider := child.provider
	child.mu.Unlock()
	s.recordMessagingOutcome(child, session)

	turnCtx, cancelTurn := context.WithCancel(ctx)
	child.mu.Lock()
	// A poo session can start without its requested messaging tools.
	withParentNote := child.parentNotePending
	if withParentNote {
		promptText = parentNote(child.parentRunID, child.effectiveBackend, child.messagingOn) + promptText
	}
	// The adapter owns attemptStarted: it commits the count.
	_, _, startErr := s.applyLifecycle(child, lifecycleSignal{kind: signalAttemptStarted, class: child.lc.class})
	child.interruptFn = cancelTurn
	child.mu.Unlock()
	if startErr != nil {
		s.reportLifecycleError(child, startErr)
	}
	defer func() {
		cancelTurn()
		child.mu.Lock()
		// The adapter owns attemptSettled: it decrements the count to zero,
		// clears the presentation and releases the waiters. The interrupt
		// teardown below runs in the same critical section.
		_, _, settledErr := s.applyLifecycle(child, lifecycleSignal{kind: signalAttemptSettled, class: child.lc.class})
		child.interruptFn = nil
		child.mu.Unlock()
		if settledErr != nil {
			s.reportLifecycleError(child, settledErr)
		}
	}()

	eventCtx, cancelEvents := context.WithCancel(turnCtx)
	defer cancelEvents()

	child.mu.Lock()
	attempt := child.directAttempt
	identity := effectiveIdentity{
		Backend: child.effectiveBackend, Agent: child.effectiveAgent, Model: child.effectiveModel,
		AgentProfile: child.agentProfile, RosterFile: child.rosterFile, RosterEntry: child.rosterEntry,
		LaunchWrapper: child.launchWrapper, Launch: child.launch,
	}
	child.mu.Unlock()
	if mapped, ok := s.sessionIdentity(session.SessionID); ok {
		identity = mapped
	}
	if attempt == nil || attempt.authoritativeID != session.SessionID {
		attempt, err = s.registerSessionAttempt(session.SessionID, identity, attemptProvider, resumeID)
		if err != nil {
			s.emitChildError(child, err.Error(), "error")
			return childAttemptResult{exitCode: 1, sessionID: session.SessionID, stopReason: runtime.SessionIDConflictStopReason}
		}
		child.mu.Lock()
		child.directAttempt = attempt
		child.mu.Unlock()
	}
	defer func() {
		s.releaseSessionAttempt(attempt)
		child.mu.Lock()
		if child.directAttempt == attempt {
			child.directAttempt = nil
		}
		child.mu.Unlock()
	}()
	eventCh, err := attemptProvider.Events(eventCtx, session.SessionID)
	if err != nil {
		s.emitChildError(child, fmt.Sprintf("subscribe events: %v", err), "error")
		return childAttemptResult{exitCode: 1, sessionID: session.SessionID}
	}
	if capability, ok := attemptProvider.(runtime.UnpromptedRuns); ok && capability.WakesUnprompted() {
		defer func() {
			cancelEvents()
			writer := s.fanoutWriterLocked(child)
			// Poo closes the channel after unsubscribing on cancellation; its
			// publisher never blocks on a full subscriber buffer.
			// One admission and one window cover this drain and the watcher that
			// follows it: the answers either path resolves are calls on the same
			// idle turn, and the attempt that ends the window ends them together.
			turn, admitted := s.beginChildProviderTurn(child, s.ensureChildProviderLifecycle(child))
			windowCtx := child.lifecycleCtx
			if admitted {
				windowCtx = s.beginUnpromptedWindow(child)
			}
			for ev := range eventCh {
				s.writeUnpromptedEvent(windowCtx, child, attemptProvider, turn, session.SessionID, writer, ev)
			}
			if admitted {
				s.startIdleWatcher(child, attemptProvider, turn, session.SessionID, writer)
			}
		}()
	}

	preAdoptionID := session.SessionID
	promptSessionID := session.SessionID

	providerLifecycle := s.ensureChildProviderLifecycle(child)
	providerTurn, admitted := s.beginChildProviderTurn(child, providerLifecycle)
	if !admitted {
		return childAttemptResult{exitCode: 130, sessionID: session.SessionID}
	}
	promptDone := make(chan error, 1)
	go func() {
		defer func() { recover() }()
		err := providerTurn.Prompt(turnCtx, promptSessionID, promptText)
		if err == nil && withParentNote {
			child.mu.Lock()
			child.parentNotePending = false
			child.mu.Unlock()
		}
		promptDone <- err
	}()

	// Tag events with runtime_id and fan out to both file and control subscribers.
	taggedWriter := newRuntimeFanoutWriter(s, child,
		workflowEventMetadata(s, child), newRecorderFor(s, child.id))
	s.setFanoutWriter(child, taggedWriter)
	result := cli.WaitForSession(turnCtx, attemptProvider, cli.SessionWaitConfig{
		EventCh:                eventCh,
		PromptDone:             promptDone,
		SessionID:              session.SessionID,
		RunID:                  s.runID,
		RunLabel:               child.label,
		PermissionClaimScope:   child.id,
		AutoApprove:            child.autoApprove,
		PermissionClaimTimeout: child.permClaimTimeout,
		Deadline:               deadline,
		// adoptSessionID fires inside WaitForSession before the session.start
		// event is forwarded, so the stable status identity cannot lag the
		// authoritative event. The attempt-local session is always updated.
		// The aggregate child record is updated only when this attempt is
		// still the active one, so a late retry cannot overwrite a newer
		// session.
		AcceptSessionID: func(externalID string) bool {
			return s.adoptSessionAttempt(child, attempt, preAdoptionID, externalID)
		},
		AdoptSessionID: func(externalID string) {
			session.SessionID = externalID
		},
	}, cli.SessionWaitDeps{
		Writer:        taggedWriter,
		FileHandler:   child.fileHandler,
		ControlServer: s.control,
		PreparePermissionClaim: func(ctx context.Context, scope, requestID string, state control.PermissionResolverState, options []any) bool {
			return s.prepareChildPermissionClaim(ctx, child, providerLifecycle, taggedWriter, session.SessionID, scope, requestID, state, options)
		},
		Stderr:       s.stderrWriter(),
		ProviderTurn: providerTurn,
	})
	exitCode := result.ExitCode
	return childAttemptResult{exitCode: exitCode, sessionID: session.SessionID, stopReason: result.StopReason, retryAfter: result.RetryAfter}
}

// startIdleWatcher preserves at most one subscriber per child: its caller has
// joined the attempt subscription, and the next attempt joins this watcher.
// A gap can lose ordinary events as before; poo holds permission events for replay.
// Cancellation alone is insufficient: Events unsubscribes asynchronously.
// The watcher is named for when it runs, a child parked between attempts; the
// events it publishes are named for what produced them, a run nobody prompted.
func (s *Supervisor) startIdleWatcher(child *childRuntime, provider runtime.Provider, turn *cli.ProviderTurn, sessionID string, writer *runtimeFanoutWriter) {
	if child.lifecycleCtx.Err() != nil {
		return
	}
	ctx, cancel := context.WithCancel(s.unpromptedWindow(child))
	eventCh, err := provider.Events(ctx, sessionID)
	if err != nil {
		cancel()
		fmt.Fprintf(s.stderrWriter(), "avenor stable: child %s unprompted event subscription: %v\n", child.id, err)
		return
	}
	done := make(chan struct{})
	child.idleWatchCancel, child.idleWatchDone = cancel, done
	go func() {
		defer close(done)
		for ev := range eventCh {
			s.writeUnpromptedEvent(ctx, child, provider, turn, sessionID, writer, ev)
		}
	}()
}

// writeUnpromptedEvent publishes one event from a run nobody prompted through
// the canonical writer. A permission request is claimed and resolved the way an
// attempt's is, so the launch's auto-approve, a connected control client and the
// file handler answer it with no prompt in flight.
func (s *Supervisor) writeUnpromptedEvent(ctx context.Context, child *childRuntime, provider runtime.Provider, turn *cli.ProviderTurn, sessionID string, writer *runtimeFanoutWriter, ev events.Event) {
	if ev.Event != "permission.request" {
		if err := writer.Write(ev); err != nil {
			fmt.Fprintf(s.stderrWriter(), "avenor stable: child %s unprompted event write: %v\n", child.id, err)
		}
		return
	}
	published, _, publishErr := s.unpromptedPublisher(child, sessionID, writer).Publish(ev)
	if publishErr != nil {
		if !errors.Is(publishErr, cli.ErrPermissionNoRequestID) {
			fmt.Fprintf(s.stderrWriter(), "avenor stable: child %s %v\n", child.id, publishErr)
		}
		return
	}
	// The resolver waits on its own clock, so it runs beside the event stream,
	// inside the window that owns it.
	s.startUnpromptedResolve(child, func() {
		err := cli.ResolvePermissionOutOfTurn(ctx, cli.OutOfTurnPermission{
			Provider:      provider,
			Turn:          turn,
			FileHandler:   child.fileHandler,
			ControlServer: s.control,
			Writer:        writer,
			Stderr:        s.stderrWriter(),
			SessionID:     sessionID,
			RunID:         s.runID,
			RunLabel:      child.label,
			ClaimScope:    child.id,
			AutoApprove:   child.autoApprove,
			ClaimTimeout:  child.permClaimTimeout,
			// A restored claim goes through the admission this path publishes
			// under, so a child that started closing refuses it the same way.
			RestoreClaim: func(requestID string, options []any) bool {
				if err := s.claimUnpromptedRequest(child)(requestID, control.PermissionResolverNoResolver, options); err != nil {
					return false
				}
				return true
			},
		}, published)
		if err != nil {
			fmt.Fprintf(s.stderrWriter(), "avenor stable: child %s permission resolve: %v\n", child.id, err)
		}
	})
}

// errChildClosing reports a request dropped because the child could not answer
// it, which is not the same finding as a claim another resolver owns.
var errChildClosing = errors.New("child is closing")

// unpromptedPublisher builds the publisher for a child's unprompted events. The
// sequence a permission request passes is the turn loop's, from cli; what stays
// here is this path's admission and its own idea of what a bad write costs.
func (s *Supervisor) unpromptedPublisher(child *childRuntime, sessionID string, writer *runtimeFanoutWriter) cli.PermissionRequestPublisher {
	return cli.PermissionRequestPublisher{
		AutoApprove: child.autoApprove,
		HasControlClient: func() bool {
			return s.control != nil && s.control.HasClients()
		},
		HasFileHandler: child.fileHandler != nil,
		Claim:          s.claimUnpromptedRequest(child),
		Write: func(event events.Event) error {
			return writer.Write(event)
		},
		EndClaim: func(requestID string) {
			if s.control != nil {
				// A claim whose request never reached the log is unreachable.
				s.control.EndPermissionClaim(child.id, requestID)
			}
		},
		Diagnose: func(message string) {
			cli.EmitErrorEvent(writer, sessionID, s.runID, "permission", message, s.stderrWriter(), child.label)
		},
	}
}

// claimUnpromptedRequest is the unprompted path's admission: no claim for a
// child that is closing, and no publication over a claim someone else holds.
// Each refusal says which one it is, because the two mean opposite things to an
// operator reading the log.
func (s *Supervisor) claimUnpromptedRequest(child *childRuntime) func(string, control.PermissionResolverState, []any) error {
	return func(requestID string, resolverState control.PermissionResolverState, options []any) error {
		if s.control == nil {
			return nil
		}
		if !s.unpromptedClaimAdmitted(child) {
			// The child is closing, so nothing can answer this request: do not
			// prepare a claim no path can resolve, and do not publish a request
			// nothing will answer.
			return fmt.Errorf("%w; dropped unprompted permission request %s", errChildClosing, requestID)
		}
		// Prepare must precede publication so the request is answerable. It
		// releases control locks before Write takes writeMu then controlMu. A
		// pre-publication direct answer can race this write; its response also
		// passes through the canonical writer.
		if !s.control.PreparePermissionClaim(child.id, requestID, resolverState, options) {
			// A claim is already pending for this request, so the canonical path
			// refuses to publish it and this one refuses too: poo's held replay can
			// otherwise republish a live request invisibly.
			return fmt.Errorf("%w: %s", cli.ErrPermissionClaimConflict, requestID)
		}
		s.trackUnpromptedClaim(child, requestID)
		return nil
	}
}

// unpromptedClaimAdmitted applies the admission gate the canonical claim paths
// check: an answer prepared while the supervisor, the child or its event writer
// is closing has no owner that could deliver it.
func (s *Supervisor) unpromptedClaimAdmitted(child *childRuntime) bool {
	s.controlMu.Lock()
	supervisorClosing := s.shuttingDown
	s.controlMu.Unlock()
	return !supervisorClosing && child.lifecycleCtx.Err() == nil && !child.lc.isShuttingDown() && !child.lc.isWriterClosing()
}

func (s *Supervisor) stopIdleWatcher(child *childRuntime) {
	child.unpromptedMu.Lock()
	cancel := child.unpromptedCancel
	child.unpromptedCancel, child.unpromptedCtx = nil, nil
	child.unpromptedClosed = true
	child.unpromptedMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if child.idleWatchCancel != nil {
		child.idleWatchCancel()
		<-child.idleWatchDone
		child.idleWatchCancel, child.idleWatchDone = nil, nil
	}
	s.awaitUnpromptedResolvers(child)
	s.releaseUnpromptedClaims(child)
}

// unpromptedJoinTimeout bounds the wait for a resolver the next attempt is
// taking over. It matches the turn loop's permission join.
const unpromptedJoinTimeout = 5 * time.Second

// beginUnpromptedWindow opens one parked period and returns its context. The
// drain that follows the attempt and the watcher that outlives it both resolve
// inside this window, so the attempt that ends the period ends them together.
func (s *Supervisor) beginUnpromptedWindow(child *childRuntime) context.Context {
	ctx, cancel := context.WithCancel(child.lifecycleCtx)
	child.unpromptedMu.Lock()
	child.unpromptedCtx, child.unpromptedCancel = ctx, cancel
	child.unpromptedClosed = false
	child.unpromptedMu.Unlock()
	return ctx
}

// unpromptedWindow is the context a resolver belongs to. A child with no window
// open falls back to its own lifetime.
func (s *Supervisor) unpromptedWindow(child *childRuntime) context.Context {
	child.unpromptedMu.Lock()
	defer child.unpromptedMu.Unlock()
	if child.unpromptedCtx != nil {
		return child.unpromptedCtx
	}
	if child.lifecycleCtx != nil {
		return child.lifecycleCtx
	}
	return context.Background()
}

// startUnpromptedResolve runs one resolver inside the window, unless the window
// has closed: a resolver started after its child moved on would claim a request
// the next attempt already owns.
func (s *Supervisor) startUnpromptedResolve(child *childRuntime, run func()) {
	child.unpromptedMu.Lock()
	if child.unpromptedClosed {
		child.unpromptedMu.Unlock()
		return
	}
	child.unpromptedCalls.Add(1)
	child.unpromptedMu.Unlock()
	go func() {
		defer child.unpromptedCalls.Done()
		run()
	}()
}

// awaitUnpromptedResolvers waits for the window's resolvers to return, bounded so
// a provider that ignores its context cannot hold the next attempt.
func (s *Supervisor) awaitUnpromptedResolvers(child *childRuntime) {
	done := make(chan struct{})
	go func() {
		child.unpromptedCalls.Wait()
		close(done)
	}()
	timer := time.NewTimer(unpromptedJoinTimeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		fmt.Fprintf(s.stderrWriter(), "avenor stable: child %s unprompted resolver outlived %s\n", child.id, unpromptedJoinTimeout)
	}
}

// trackUnpromptedClaim records a claim the window prepared, so the attempt that
// follows can release it.
func (s *Supervisor) trackUnpromptedClaim(child *childRuntime, requestID string) {
	child.unpromptedMu.Lock()
	defer child.unpromptedMu.Unlock()
	if child.unpromptedClaims == nil {
		child.unpromptedClaims = map[string]struct{}{}
	}
	child.unpromptedClaims[requestID] = struct{}{}
}

// releaseUnpromptedClaims ends the claims this window left behind. A request
// that a resolver answered, or that the following attempt has already published
// again, now belongs to someone else and is left alone: only a claim still
// waiting for an owner is this window's to end.
func (s *Supervisor) releaseUnpromptedClaims(child *childRuntime) {
	child.unpromptedMu.Lock()
	requests := make([]string, 0, len(child.unpromptedClaims))
	for requestID := range child.unpromptedClaims {
		requests = append(requests, requestID)
	}
	child.unpromptedClaims = nil
	child.unpromptedMu.Unlock()
	if s.control == nil {
		return
	}
	for _, requestID := range requests {
		if s.control.PermissionResolverState(child.id, requestID) != control.PermissionResolverNoResolver {
			continue
		}
		s.control.EndPermissionClaim(child.id, requestID)
	}
}

func (s *Supervisor) attemptSession(ctx context.Context, child *childRuntime, resumeID string, launchAttempt int) (runtime.Session, error) {
	if resumeID == "" {
		child.mu.Lock()
		session := child.session
		child.mu.Unlock()
		if session.SessionID != "" {
			return session, nil
		}
	}
	child.mu.Lock()
	identity := effectiveIdentity{
		Backend:       child.effectiveBackend,
		Agent:         child.effectiveAgent,
		Model:         child.effectiveModel,
		AgentProfile:  child.agentProfile,
		LaunchWrapper: child.launchWrapper,
		Launch:        child.launch,
	}
	provider := child.provider
	fallbackBackend := child.backend
	fallbackAgent, fallbackModel := child.agent, child.model
	fallbackProfile := child.agentProfile
	label, dir, thinking := child.label, child.dir, child.thinking
	// The retry relaunches with the choice the run launched with — the
	// merged effective choice recorded at spawn — so the retried session
	// matches the fact the resume gate reads instead of re-reading an
	// environment that may have moved.
	persistChoice := child.persistChoice
	messagingChoice, messagingOn := child.messagingChoice, child.messagingOn
	delegation := child.delegation
	brokerToken := child.brokerToken
	child.mu.Unlock()
	_, mapped := s.sessionIdentity(resumeID)
	if mappedIdentity, ok := s.sessionIdentity(resumeID); ok {
		identity = mappedIdentity
	}
	if !mapped {
		if identity.Backend == "" {
			identity.Backend = fallbackBackend
		}
		if identity.AgentProfile == "" {
			identity.AgentProfile = fallbackProfile
		}
		if identity.Agent == "" && identity.Model == "" {
			// Preserve legacy fields only when no authoritative mapping exists.
			identity.Agent, identity.Model = fallbackAgent, fallbackModel
		}
	}
	return cli.ResumeSession(ctx, provider, identity.Backend, runtime.StartOptions{
		Agent:           identity.Agent,
		AgentProfile:    identity.AgentProfile,
		Label:           label,
		Dir:             dir,
		Model:           identity.Model,
		Thinking:        thinking,
		PersistSessions: persistChoice,
		Messaging:       messagingChoice,
		MessagingOn:     messagingOn,
		Delegation:      delegation,
		ControlSocket:   s.config.ControlSocket,
		RuntimeID:       child.id,
		Broker:          s.broker,
		BrokerToken:     brokerToken,
		LaunchWrapper:   identity.LaunchWrapper,
		Launch:          identity.Launch,
		Provenance:      runtime.DirectLaunchProvenance(child.id, label, launchAttempt),
	}, resumeID)
}

// takeFileSnapshot records the set of files (relative paths) in dir for
// later output-file diffing. Returns the snapshot as a sorted string slice.
func (s *Supervisor) takeFileSnapshot(dir string) []string {
	if dir == "" {
		return nil
	}
	var files []string
	_ = filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil // skip unreadable entries
		}
		if info.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return nil
		}
		files = append(files, rel)
		return nil
	})
	sort.Strings(files)
	return files
}

// computeOutputFiles computes the diff between the pre-run snapshot and the
// current file state in the runtime's working directory. Clears the snapshot
// after computing so results are returned only once.
func (s *Supervisor) computeOutputFiles(runtimeID string) []string {
	s.fileSnapMu.Lock()
	snapshot, ok := s.fileSnapshots[runtimeID]
	delete(s.fileSnapshots, runtimeID)
	s.fileSnapMu.Unlock()
	if !ok {
		return nil
	}

	// Find the runtime's working directory.
	s.controlMu.Lock()
	rt := s.runtimes[runtimeID]
	s.controlMu.Unlock()
	if rt == nil || rt.dir == "" {
		return nil
	}

	current := s.takeFileSnapshot(rt.dir)
	if len(current) == 0 {
		return nil
	}

	// Return anything in current that wasn't in the pre-snapshot.
	snapSet := make(map[string]struct{}, len(snapshot))
	for _, f := range snapshot {
		snapSet[f] = struct{}{}
	}
	var output []string
	for _, f := range current {
		if _, seen := snapSet[f]; !seen {
			output = append(output, f)
		}
	}
	return output
}

// emitSessionEnd publishes the run-level terminal end for a run that stopped
// while no turn was in flight. It takes the same path as a turn's own
// session.end: the fanout writer updates the child's presentation, feeds the
// broker recorder, writes the durable sink and publishes the canonical event.
// The writer tags the end end_kind=run so it is distinguishable from a turn's
// own session end, and derives its exit code from the stop reason.
func (s *Supervisor) emitSessionEnd(child *childRuntime, stopReason string) {
	fields := map[string]any{
		"stop_reason": stopReason,
		"runtime_id":  child.id,
		"ts":          time.Now().UnixMilli(),
	}
	// Compute output file diff if pre-snapshot exists.
	outputFiles := s.computeOutputFiles(child.id)
	if len(outputFiles) > 0 {
		fields["output_files"] = outputFiles
	}
	if err := s.fanoutWriterLocked(child).writeRunEnd(events.Event{
		Event:     "session.end",
		SessionID: child.sessionID(),
		Fields:    fields,
	}); err != nil {
		fmt.Fprintf(s.stderrWriter(), "avenor stable: write idle session.end for runtime %s: %v\n", child.id, err)
	}
}

// stopReasonForCtxErr maps a run context error to the stop reason the idle
// terminal end records: a deadline is a timeout, a cancel is a kill.
func stopReasonForCtxErr(ctxErr error) string {
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		return "timeout"
	}
	return "cancelled"
}

// idleEndFault builds the terminal payload the fault fail-safe applies when a
// run ends while the child has no running attempt: the idle terminal end
// (exit code, stop reason, sentinel, session.end) when the context ended, or
// the bare sentinel-written fault when it did not. The stop reason and exit
// code come from the canonical context-error and stop-reason mappings.
func idleEndFault(child *childRuntime, ctxErr error) lifecycleFault {
	if ctxErr == nil {
		return lifecycleFault{sentinelWritten: true}
	}
	stopReason := stopReasonForCtxErr(ctxErr)
	return lifecycleFault{
		exitCode: runtime.ExitCodeForStopReason(stopReason), reason: stopReason, sessionID: child.sessionID(),
		recordExit: true, idleEnd: true,
	}
}

// writeIdleContextEnd records the run context ending while the child has no
// running attempt (parked, waiting for a slot, or in retry backoff), matching
// how the same end reports itself during an attempt: a deadline is a timeout
// (timeout sentinel, timeout session.end) and a cancel is a kill (cancelled
// sentinel, cancelled session.end). The exit code comes from the canonical
// stop-reason mapping. The session.end flows through the child's fanout writer
// like any other session end, so the recorder, the durable sink and the
// control plane all see it; the writer owns its exit code and refuses a
// second run-level end for the same session.
func (s *Supervisor) writeIdleContextEnd(child *childRuntime, ctxErr error) {
	stopReason := stopReasonForCtxErr(ctxErr)
	exitCode := runtime.ExitCodeForStopReason(stopReason)
	sessionID := child.sessionID()
	child.mu.Lock()
	// The adapter owns idleContextEnded's locked data writes (exit code,
	// phase, stop reason) and the machine's deferred sentinel and session.end
	// effects execute below, after the lock is released.
	_, eff, err := s.applyLifecycle(child, lifecycleSignal{
		kind: signalIdleContextEnded, class: child.lc.class,
		idleExitCode: exitCode, idleStopReason: stopReason, resultSessionID: sessionID,
	})
	child.mu.Unlock()
	if err != nil {
		// The dropped idle-end writes are recovered by the fault fail-safe:
		// terminal data, sentinel and session.end.
		s.reportLifecycleError(child, err)
		s.failSafeRunChildTransition(child, idleEndFault(child, ctxErr))
		return
	}
	s.executeDeferredLifecycleEffects(child, eff)
}

func (s *Supervisor) emitChildError(child *childRuntime, message, source string) {
	s.control.PublishEvent(events.Event{
		Event:     "avenor.error",
		SessionID: child.sessionID(),
		Fields: map[string]any{
			"message":    message,
			"source":     source,
			"runtime_id": child.id,
			"ts":         time.Now().UnixMilli(),
		},
	})
}

func (s *Supervisor) shutdown(mode string) int {
	// Always release the root-owned budget file, including the zero-timeout and
	// kill paths below. Nested supervisors only close their inherited handle.
	defer func() {
		// The branch retracts its claim before the broker stops serving, so a
		// parent never routes into a broker that is already gone.
		s.stopBroker()
		s.closeTreeBudget()
	}()

	// This lock is the reservation boundary: a spawn either registers before
	// shutdown and is included below, or observes shuttingDown and is rejected.
	s.controlMu.Lock()
	s.shuttingDown = true
	runtimes := make([]*childRuntime, 0, len(s.runtimes))
	for _, rt := range s.runtimes {
		runtimes = append(runtimes, rt)
	}
	s.controlMu.Unlock()
	s.stopLeaseHeartbeats()
	s.stopLeaseSweep()

	if s.afterShutdownAdmissionClosed != nil {
		s.afterShutdownAdmissionClosed()
	}
	s.shutdownManagedHTTPServers()

	for _, rt := range runtimes {
		s.beginChildShutdown(rt)
	}

	timeout := s.config.ShutdownTimeout
	if mode == "kill" || timeout == 0 {
		var wg sync.WaitGroup
		for _, rt := range runtimes {
			wg.Add(1)
			go func(r *childRuntime) {
				defer wg.Done()
				<-r.done
			}(rt)
		}
		wg.Wait()
		return 0
	}

	var wg sync.WaitGroup
	for _, rt := range runtimes {
		wg.Add(1)
		go func(r *childRuntime) {
			defer wg.Done()
			<-r.done
			if r.runDone != nil {
				<-r.runDone
			}
		}(rt)
	}
	allDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(allDone)
	}()

	select {
	case <-allDone:
	case <-time.After(timeout):
		remaining := 0
		for _, rt := range runtimes {
			finished := false
			select {
			case <-rt.done:
				finished = true
			default:
			}
			if finished && rt.runDone != nil {
				select {
				case <-rt.runDone:
				default:
					finished = false
				}
			}
			if !finished {
				remaining++
			}
		}
		if remaining > 0 {
			fmt.Fprintf(s.stderrWriter(), "avenor stable: %d runtimes did not finish within %v\n", remaining, timeout)
		}
	}
	return 0
}

// liveRuntimeCount counts registered runtimes that have not completed,
// including parked runtimes: a parked runtime still owns a live backend
// process awaiting a follow-up prompt.
func (s *Supervisor) liveRuntimeCount() int {
	s.controlMu.Lock()
	defer s.controlMu.Unlock()
	return s.countRuntimesLocked(true)
}

func (s *Supervisor) listRuntimes() []map[string]any {
	s.controlMu.Lock()
	defer s.controlMu.Unlock()
	out := make([]map[string]any, 0, len(s.runtimes))
	for _, rt := range s.runtimes {
		rt.mu.Lock()
		status := rt.lc.runtimeStatus()
		identity := s.statusIdentity(rt, rt.session.SessionID)
		entry := map[string]any{
			"runtime_id":         rt.id,
			"session_id":         rt.session.SessionID,
			"run_id":             rt.runID,
			"label":              rt.displayName,
			"agent":              identity.Agent,
			"agent_profile":      identity.AgentProfile,
			"model":              identity.Model,
			"thinking":           rt.thinking,
			"backend":            identity.Backend,
			"roster_file":        identity.RosterFile,
			"roster_entry":       identity.RosterEntry,
			"effective_agent":    identity.Agent,
			"effective_model":    identity.Model,
			"effective_backend":  identity.Backend,
			"dir":                rt.dir,
			"status":             string(status),
			"started_at":         rt.startedAt,
			"exit_code":          rt.exitCode,
			"on_event":           rt.onEvent,
			"event_path":         rt.onEvent,
			"sentinel_file":      rt.sentinelFile,
			"parent_id":          rt.parentID,
			"children":           rt.children,
			"pid":                rt.session.PID,
			"phase":              string(rt.phase),
			"phase_label":        rt.phaseLabel,
			"pending_permission": rt.pendingPermission,
			"latest_seq":         rt.latestSeq,
			"auto_approve":       rt.autoApprove,
			// True once a pending request exhausted its decider retries (harness
			// spawns or direct-model calls); it stays pending for a human gate.
			"permission_decider_exhausted": rt.permissionDeciderExhausted,
		}
		if rt.permissionDecider != nil {
			entry["permission_decider"] = rt.permissionDecider.Entry
		}
		if rt.modelDecider != nil {
			entry["permission_model_decider"] = rt.modelDecider.Provider + "/" + rt.modelDecider.Model
		}
		if rt.permission != nil {
			perm := make(map[string]any, len(rt.permission))
			for k, v := range rt.permission {
				perm[k] = v
			}
			entry["permission"] = perm
		}
		if rt.usage != nil {
			usage := make(map[string]any, len(rt.usage))
			for k, v := range rt.usage {
				usage[k] = v
			}
			entry["usage"] = usage
		}
		if rt.finalOutput != "" {
			entry["final_output"] = rt.finalOutput
		}
		if rt.finalOutputTruncated {
			entry["final_output_truncated"] = true
		}
		rt.mu.Unlock()
		out = append(out, entry)
	}
	return out
}

func (s *Supervisor) cancelRuntime(rtID string) error {
	s.controlMu.Lock()
	rt := s.runtimes[rtID]
	s.controlMu.Unlock()
	if rt == nil {
		return fmt.Errorf("runtime %q not found", rtID)
	}
	s.beginChildShutdown(rt)
	return nil
}

// cancelWorkflowRuntimes begins shutdown for every child runtime belonging to
// the given workflow instance, signaling each attempt's runtime so its
// termination records the canceled attempt fact. It returns the number of
// runtimes signaled; the registry is read under the control lock and the
// shutdowns run outside it (mirroring cancelRuntime).
func (s *Supervisor) cancelWorkflowRuntimes(workflowID string) int {
	s.controlMu.Lock()
	children := make([]*childRuntime, 0, 1)
	for _, rt := range s.runtimes {
		if rt.workflowID == workflowID {
			children = append(children, rt)
		}
	}
	s.controlMu.Unlock()
	for _, child := range children {
		s.beginChildShutdown(child)
	}
	return len(children)
}

// settleTurnLocked wakes wait_turn callers that registered before the
// runtime's current turn settled. Callers must hold child.mu.
func (child *childRuntime) settleTurnLocked() {
	if len(child.turnWaiters) == 0 {
		return
	}
	waiters := child.turnWaiters
	child.turnWaiters = nil
	for _, wait := range waiters {
		close(wait)
	}
}

// removeTurnWaiterLocked drops a waiter that is still registered. It is a
// no-op when settleTurnLocked already consumed it. Callers must hold
// child.mu.
func (child *childRuntime) removeTurnWaiterLocked(wait chan struct{}) {
	for i, w := range child.turnWaiters {
		if w == wait {
			child.turnWaiters = append(child.turnWaiters[:i], child.turnWaiters[i+1:]...)
			break
		}
	}
}

// complete publishes terminal completion after the caller has finished all
// teardown. It is safe for reservation rollback and a child goroutine to race.
// The owning supervisor and the attested completion boundary are explicit
// arguments; runEnded/spawnRolledBack emit the publishCompletion cue that runs
// this boundary, and the completionPublished transaction runs here.
func (child *childRuntime) complete(s *Supervisor, boundary completionBoundary) {
	child.doneOnce.Do(func() {
		child.releaseTreeToken()
		child.mu.Lock()
		// The runtime cannot answer a request once it ends: a leftover pending
		// flag or request would classify the terminal state as waiting for
		// permission.
		child.pendingPermission = false
		child.permission = nil
		// The adapter owns the publication: it commits the completion stage
		// and settles the turn waiters.
		_, pubEff, pubErr := s.applyLifecycle(child, lifecycleSignal{
			kind: signalCompletionPublished, class: child.lc.class, boundary: boundary,
		})
		if pubErr != nil {
			// A failed publication must not strand registered turn waiters or
			// leave the capacity reader counting the ended runtime as active:
			s.completePublicationFailSafe(child)
		}
		s.syncRunActivityLocked(child)
		child.mu.Unlock()
		if pubErr != nil {
			s.reportLifecycleError(child, pubErr)
			// A failed publication must still close done: a machine error can
			// never leave external waiters blocked on done forever.
			close(child.done)
		} else {
			// closeDone runs inside doneOnce, after the publication transaction.
			s.executeDeferredLifecycleEffects(child, pubEff)
		}
		// The runtime no longer counts as live; re-evaluate the idle timer.
		s.signalRuntimeActivity()
		if boundary != afterSpawnRollback {
			child.mu.Lock()
			notice := captureTerminalFallbackNoticeLocked(child)
			child.mu.Unlock()
			s.notifyParentLifecycle(child, notice)
		}
	})
}

// closeRunDone closes the run-goroutine join point exactly once. The close
// owner varies — spawn rollback, the run-goroutine teardown defers, and the
// test finish helpers — so the close must be idempotent. A nil channel has no
// join point to close.
func (child *childRuntime) closeRunDone() {
	if child.runDone == nil {
		return
	}
	child.runDoneOnce.Do(func() { close(child.runDone) })
}

// releaseTreeToken returns the runtime's current tree-budget slot, if any. It
// is safe to call when no token is held and to call more than once.
func (child *childRuntime) releaseTreeToken() {
	child.mu.Lock()
	tok := child.treeToken
	child.treeToken = ""
	child.mu.Unlock()
	if tok == "" || child.treeBudgetRelease == nil {
		return
	}
	child.treeBudgetRelease(tok)
}

func newPermissionProviderLifecycle(child *childRuntime, provider runtime.Provider, sessionID string) *permissionProviderLifecycle {
	parent := child.lifecycleCtx
	if parent == nil {
		parent = context.Background()
	}
	answerCtx, cancelAnswers := context.WithCancel(parent)
	providerCalls := cli.NewProviderLifecycle(provider)
	return &permissionProviderLifecycle{
		provider:      provider,
		sessionID:     sessionID,
		answerCtx:     answerCtx,
		cancelAnswers: cancelAnswers,
		providerCalls: providerCalls,
		turn:          providerCalls.NewTurn(),
	}
}

// installSpawnSink records the durable event sink and file permission handler
// that only exist after the child is registered. Status and list readers reach
// a registered child immediately, so both are written under child.mu, and
// under writeMu as well because the writer teardown path reads them there.
func (s *Supervisor) installSpawnSink(child *childRuntime, writer cli.EventSink, fileHandler *permission.FileHandler) {
	child.writeMu.Lock()
	child.mu.Lock()
	child.eventWriter = writer
	child.fileHandler = fileHandler
	child.mu.Unlock()
	child.writeMu.Unlock()
}

// installSpawnRoster records the roster snapshot a loop or team config
// resolves, under the lock status and list readers hold.
func (s *Supervisor) installSpawnRoster(child *childRuntime, roster *rosterconfig.Config, rosterFile string) {
	child.mu.Lock()
	child.roster = roster
	child.rosterFile = rosterFile
	child.mu.Unlock()
}

func (s *Supervisor) installChildProvider(child *childRuntime, provider runtime.Provider, session runtime.Session) *permissionProviderLifecycle {
	lifecycle := newPermissionProviderLifecycle(child, provider, session.SessionID)
	child.writeMu.Lock()
	lifecycle.closing = child.lc.isShuttingDown()
	if lifecycle.closing {
		lifecycle.cancelAnswers()
	}
	child.mu.Lock()
	child.provider = provider
	child.session = session
	child.providerLifecycle = lifecycle
	s.syncRunActivityLocked(child)
	child.mu.Unlock()
	child.writeMu.Unlock()
	s.recordMessagingOutcome(child, session)
	return lifecycle
}

func (s *Supervisor) recordMessagingOutcome(child *childRuntime, session runtime.Session) {
	child.mu.Lock()
	if session.MessagingOn != nil {
		child.messagingOn = *session.MessagingOn
	}
	child.session.MessagingWarning = ""
	child.mu.Unlock()
	if session.MessagingWarning != "" {
		s.emitChildError(child, "messaging unavailable: "+session.MessagingWarning, "warning")
	}
}

func (s *Supervisor) ensureChildProviderLifecycle(child *childRuntime) *permissionProviderLifecycle {
	child.writeMu.Lock()
	defer child.writeMu.Unlock()
	child.mu.Lock()
	defer child.mu.Unlock()
	if child.provider == nil {
		return nil
	}
	if child.providerLifecycle == nil || child.providerLifecycle.provider != child.provider {
		child.providerLifecycle = newPermissionProviderLifecycle(child, child.provider, child.session.SessionID)
		child.providerLifecycle.closing = child.lc.isShuttingDown()
		if child.providerLifecycle.closing {
			child.providerLifecycle.cancelAnswers()
		}
	}
	return child.providerLifecycle
}

// beginChildProviderTurn gives WaitForSession and stable direct answers the
// same cancellation and live-call coordinator for this provider generation.
// Turn admission is rejected once provider or child shutdown begins, so no new
// Prompt can enter after the teardown boundary.
func (s *Supervisor) beginChildProviderTurn(child *childRuntime, lifecycle *permissionProviderLifecycle) (*cli.ProviderTurn, bool) {
	child.writeMu.Lock()
	defer child.writeMu.Unlock()
	if lifecycle == nil || lifecycle.closing || child.lc.isShuttingDown() || child.lc.isWriterClosing() {
		return nil, false
	}
	lifecycle.turn = lifecycle.providerCalls.NewTurn()
	return lifecycle.turn, true
}

// prepareChildPermissionClaim linearizes a new claim reservation against both
// supervisor shutdown and phase-provider close. A reservation admitted first
// is tracked until control registration and exact-provider binding finish, so
// provider close cannot overtake it; later reservations are rejected.
func (s *Supervisor) prepareChildPermissionClaim(ctx context.Context, child *childRuntime, lifecycle *permissionProviderLifecycle, writer *runtimeFanoutWriter, sessionID, scope, requestID string, state control.PermissionResolverState, options []any) bool {
	child.writeMu.Lock()
	// The direct-answer path uses writeMu -> controlMu. Checking the supervisor
	// gate in that order closes the interval after supervisor shutdown starts
	// but before beginChildShutdown reaches this child (including managed HTTP
	// provider teardown).
	s.controlMu.Lock()
	supervisorClosing := s.shuttingDown
	s.controlMu.Unlock()
	if supervisorClosing || child.lc.isShuttingDown() || child.lc.isWriterClosing() || lifecycle == nil || lifecycle.closing || writer == nil || ctx.Err() != nil {
		child.writeMu.Unlock()
		return false
	}
	// Session adoption may replace the provisional ID after provider install.
	// Keep provider cancellation on the same authoritative session generation
	// that this claim binds for direct answer delivery.
	lifecycle.sessionID = sessionID
	if lifecycle.permissionReservations == 0 {
		lifecycle.permissionReservationsDone = make(chan struct{})
	}
	lifecycle.permissionReservations++
	turn := lifecycle.turn
	child.writeMu.Unlock()

	prepared := s.control.PreparePermissionClaimAfterDirectDeliveryWith(ctx, scope, requestID, state, options, func() {
		s.permissions.bindProvider(scope, requestID, permissionProviderBinding{lifecycle: lifecycle, turn: turn, sessionID: sessionID, writer: writer})
	})

	child.writeMu.Lock()
	lifecycle.permissionReservations--
	if lifecycle.permissionReservations == 0 {
		close(lifecycle.permissionReservationsDone)
	}
	child.writeMu.Unlock()
	return prepared
}

// beginChildShutdown establishes the permission-admission boundary before
// cancellation starts. The returned provider lifecycle can then be drained and
// closed without admitting a late direct answer in the cancellation window.
func (s *Supervisor) beginChildShutdown(child *childRuntime) *permissionProviderLifecycle {
	child.writeMu.Lock()
	child.mu.Lock()
	// First-shutdown comes from the pre-state: the parent context cancel fires
	// only when no earlier shutdown request committed.
	alreadyShuttingDown := child.lc.isShuttingDown()
	// shutdownRequested is a dedicated dual-locked signal (writeMu ->
	// child.mu); the adapter commits the requested stage. The
	// provider-cancel consideration and the first-only parent cancel execute
	// below, after every lock is released.
	_, shutdownEff, shutdownErr := s.applyLifecycleWriteLocked(child, lifecycleSignal{
		kind: signalShutdownRequested, class: child.lc.class,
	})
	if shutdownErr != nil {
		// A failed transition must not leave admission open or allow a second
		// parent cancel: commit the requested stage.
		s.shutdownFailSafe(child)
	}
	lifecycle := child.providerLifecycle
	if child.provider != nil && (lifecycle == nil || lifecycle.provider != child.provider) {
		lifecycle = newPermissionProviderLifecycle(child, child.provider, child.session.SessionID)
		child.providerLifecycle = lifecycle
	}
	if lifecycle != nil {
		lifecycle.closing = true
		// Preserve this admission-boundary order: answerCtx must interrupt
		// admitted answers before shared RequestCancel and the parent cancelFn
		// run outside writeMu. The parent context reaches answerCtx later.
		lifecycle.cancelAnswers()
	}
	cancel := child.cancelFn
	child.mu.Unlock()
	cancelProvider := lifecycle != nil && lifecycle.directAnswers > 0
	var turn *cli.ProviderTurn
	var sessionID string
	if lifecycle != nil {
		turn = lifecycle.turn
		sessionID = lifecycle.sessionID
	}
	child.writeMu.Unlock()
	if shutdownErr != nil {
		// The transition failure must not skip the provider request cancel or
		// the first parent cancel always performed: emit the same effects a
		// valid shutdownRequested transaction would have.
		shutdownEff = shutdownRequestedEffects(alreadyShuttingDown)
	}
	// The provider-cancel consideration runs on every shutdown request; whether
	// a RequestCancel fires is captured eligibility, not a lifecycle dimension.
	s.executeShutdownDeferredEffects(child, shutdownEff, turn, sessionID, cancelProvider, cancel)
	if shutdownErr != nil {
		s.reportLifecycleError(child, shutdownErr)
	}
	return lifecycle
}

// closeChildProvider removes this exact provider generation from answer
// routing, drains answers admitted before that boundary, and only then closes
// the provider. Exact generations matter for reused providers and concurrent
// team phases: stale cleanup cannot clear or wait on a newer active phase.
func (s *Supervisor) closeChildProvider(child *childRuntime, lifecycle *permissionProviderLifecycle) {
	if lifecycle == nil {
		return
	}
	child.writeMu.Lock()
	lifecycle.closing = true
	lifecycle.cancelAnswers()
	child.mu.Lock()
	if child.providerLifecycle == lifecycle && child.provider == lifecycle.provider {
		sessionID := child.session.SessionID
		child.provider = nil
		child.providerLifecycle = nil
		// Retain only the authoritative ID. The provider's PID and other fields
		// become invalid when its connection closes.
		child.session = runtime.Session{SessionID: sessionID}
	}
	s.syncRunActivityLocked(child)
	child.mu.Unlock()
	var waits []<-chan struct{}
	if lifecycle.directAnswers > 0 {
		waits = append(waits, lifecycle.directAnswersDone)
	}
	if lifecycle.permissionReservations > 0 {
		waits = append(waits, lifecycle.permissionReservationsDone)
	}
	if len(waits) > 0 && s.beforeChildProviderCloseWait != nil {
		s.beforeChildProviderCloseWait()
	}
	cancelProvider := lifecycle.directAnswers > 0
	turn := lifecycle.turn
	sessionID := lifecycle.sessionID
	child.writeMu.Unlock()
	if cancelProvider && turn != nil {
		turn.RequestCancel(sessionID, directPermissionJoinTimeout)
	}
	for _, done := range waits {
		<-done
	}
	// RequestClose is non-blocking while an AnswerPermission or Cancel call is
	// still live. The shared lifecycle closes later, after the last such call
	// returns, rather than racing the abandoned provider operation.
	lifecycle.providerCalls.RequestClose()
}

func (s *Supervisor) beginDirectPermissionAnswer(child *childRuntime, binding *permissionProviderBinding) (*directPermissionReservation, bool) {
	child.writeMu.Lock()
	defer child.writeMu.Unlock()
	s.controlMu.Lock()
	supervisorClosing := s.shuttingDown
	s.controlMu.Unlock()
	if supervisorClosing || child.lc.isShuttingDown() || child.lc.isWriterClosing() {
		return nil, false
	}
	child.mu.Lock()
	var provider runtime.Provider
	var sessionID string
	var writer *runtimeFanoutWriter
	var lifecycle *permissionProviderLifecycle
	var turn *cli.ProviderTurn
	if binding != nil {
		lifecycle = binding.lifecycle
		turn = binding.turn
		provider = lifecycle.provider
		sessionID = binding.sessionID
		writer = binding.writer
	} else {
		provider = child.provider
		sessionID = child.session.SessionID
		writer = child.fanoutWriter
		lifecycle = child.providerLifecycle
		if provider != nil && (lifecycle == nil || lifecycle.provider != provider) {
			lifecycle = newPermissionProviderLifecycle(child, provider, sessionID)
			child.providerLifecycle = lifecycle
		}
		if lifecycle != nil {
			turn = lifecycle.turn
		}
	}
	if writer == nil {
		writer = s.fanoutWriterForChildLocked(child)
	}
	child.mu.Unlock()
	if provider == nil || sessionID == "" || lifecycle == nil || turn == nil || lifecycle.closing || writer == nil {
		return nil, false
	}
	lifecycle.sessionID = sessionID
	ctx := lifecycle.answerCtx
	if ctx == nil || ctx.Err() != nil {
		return nil, false
	}
	if child.directAnswers == 0 {
		child.directAnswersDone = make(chan struct{})
	}
	if lifecycle.directAnswers == 0 {
		lifecycle.directAnswersDone = make(chan struct{})
	}
	child.directAnswers++
	lifecycle.directAnswers++
	return &directPermissionReservation{child: child, lifecycle: lifecycle, turn: turn, sessionID: sessionID, ctx: ctx, writer: writer}, true
}

const directPermissionJoinTimeout = 5 * time.Second

// callDirectPermissionProvider contains an untrusted provider call in its own
// goroutine. Once the exact provider generation starts closing, Cancel is
// issued before a bounded join. A provider that ignores both context and
// Cancel may leak its own call, but it cannot deadlock child teardown or hold
// the runtime write lock indefinitely.
func (s *Supervisor) callDirectPermissionProvider(reservation *directPermissionReservation, requestID string, response runtime.PermissionResponse) error {
	result := make(chan error, 1)
	go func() {
		result <- reservation.turn.AnswerPermission(reservation.ctx, reservation.sessionID, requestID, response)
	}()

	select {
	case err := <-result:
		return err
	default:
	}
	select {
	case err := <-result:
		return err
	case <-reservation.ctx.Done():
	}

	reservation.turn.RequestCancel(reservation.sessionID, directPermissionJoinTimeout)
	timer := time.NewTimer(directPermissionJoinTimeout)
	defer timer.Stop()
	select {
	case err := <-result:
		return err
	case <-timer.C:
		return reservation.ctx.Err()
	}
}

func (s *Supervisor) finishDirectPermissionAnswerLocked(child *childRuntime, reservation *directPermissionReservation) {
	child.directAnswers--
	if child.directAnswers == 0 {
		close(child.directAnswersDone)
	}
	lifecycle := reservation.lifecycle
	lifecycle.directAnswers--
	if lifecycle.directAnswers == 0 {
		close(lifecycle.directAnswersDone)
	}
}

// closeChildEventWriter closes the durable sink only after every direct answer
// admitted before teardown has written its canonical permission.response.
func (s *Supervisor) closeChildEventWriter(child *childRuntime) {
	child.writeMu.Lock()
	// writerCloseBegun is a dedicated dual-locked signal (writeMu ->
	// child.mu); the adapter commits the closing stage before the drain. The wait for direct answers happens outside writeMu.
	child.mu.Lock()
	_, _, begunErr := s.applyLifecycleWriteLocked(child, lifecycleSignal{
		kind: signalWriterCloseBegun, class: child.lc.class,
	})
	if begunErr != nil {
		// A failed transition must still mark the writer closing, so admission
		// gates and the completion precondition observe the drain boundary.
		s.writerCloseBegunFailSafe(child)
	}
	child.mu.Unlock()
	var finishedErr error
	if child.directAnswers > 0 {
		done := child.directAnswersDone
		if s.beforeChildWriterCloseWait != nil {
			s.beforeChildWriterCloseWait()
		}
		child.writeMu.Unlock()
		<-done
		child.writeMu.Lock()
	}
	// Close runs under writeMu only when the writer is not already closed and
	// the sink exists; a nil sink stays writerClosing.
	if !child.lc.isWriterClosed() && child.eventWriter != nil {
		_ = child.eventWriter.Close()
		// writerCloseFinished is sent only after Close was actually called on a
		// nonnil sink, regardless of Close's ignored error. No signal when the
		// sink is nil (the caller's guard stays writerClosing).
		child.mu.Lock()
		_, _, finishedErr = s.applyLifecycleWriteLocked(child, lifecycleSignal{
			kind: signalWriterCloseFinished, class: child.lc.class, closeCalled: true,
		})
		if finishedErr != nil {
			// Close already ran, so the closed stage must still commit; a repeat
			// close must never call Close on the sink again.
			s.writerCloseFinishedFailSafe(child)
		}
		child.mu.Unlock()
	}
	child.writeMu.Unlock()
	if begunErr != nil {
		s.reportLifecycleError(child, begunErr)
	}
	if finishedErr != nil {
		s.reportLifecycleError(child, finishedErr)
	}
}

// workflowEventMetadata returns event metadata threaded with workflow execution
// identity when the child is part of a workflow run, otherwise plain metadata.
// The per-runtime event seq is owned by the control server's canonical event
// state, so no per-turn counter seeding is needed here.
func workflowEventMetadata(s *Supervisor, child *childRuntime) *cli.EventMetadata {
	meta := cli.NewEventMetadata(s.runID, child.label, child.id)
	if child.workflowID != "" {
		meta = meta.WithWorkflow(child.workflowID, child.nodeID, child.activationID, child.attemptID)
	}
	return meta
}

func (s *Supervisor) setFanoutWriter(child *childRuntime, writer *runtimeFanoutWriter) {
	child.writeMu.Lock()
	child.mu.Lock()
	child.fanoutWriter = writer
	child.mu.Unlock()
	child.writeMu.Unlock()
}

// fanoutWriterLocked returns the writer associated with the active runtime.
// Production children install one before they can receive permission answers;
// the fallback keeps focused unit tests with hand-built children observable
// without reintroducing a direct ControlServer publication path.
func (s *Supervisor) fanoutWriterLocked(child *childRuntime) *runtimeFanoutWriter {
	child.mu.Lock()
	defer child.mu.Unlock()
	return s.fanoutWriterForChildLocked(child)
}

// fanoutWriterForChildLocked requires child.mu. Callers that also need
// child.writeMu must acquire writeMu first.
func (s *Supervisor) fanoutWriterForChildLocked(child *childRuntime) *runtimeFanoutWriter {
	writer := child.fanoutWriter
	if writer == nil {
		// The fallback carries the same recorder and workflow metadata as an
		// installed writer, so an end published before any attempt installed
		// one still reaches the broker recording under the child's workflow
		// identity.
		writer = newRuntimeFanoutWriter(s, child, workflowEventMetadata(s, child), newRecorderFor(s, child.id))
	}
	return writer
}

// newRuntimeFanoutWriter builds the fanout writer for child under supervisor s.
// The supervisor is a required parameter: a child-bearing writer always has
// the supervisor that reports its lifecycle diagnostics, so production
// construction goes through this constructor and reportLifecycleDiagnostics's
// nil-owner invariant panic stays unreachable for built writers.
func newRuntimeFanoutWriter(s *Supervisor, child *childRuntime, metadata *cli.EventMetadata, recorder *broker.Recorder) *runtimeFanoutWriter {
	return &runtimeFanoutWriter{
		base:            child.eventWriter,
		runtimeID:       child.id,
		child:           child,
		supervisor:      s,
		control:         s.control,
		metadata:        metadata,
		onPermissionReq: s.permissions.cachePermissionOptions,
		recorder:        recorder,
	}
}

type runtimeFanoutWriter struct {
	base      cli.EventSink
	runtimeID string
	child     *childRuntime
	// supervisor is the owner used for lifecycle transactions; it must
	// be nonnil whenever child is nonnil.
	supervisor      *Supervisor
	control         *control.ControlServer
	metadata        *cli.EventMetadata
	onPermissionReq func(runtimeID, requestID string, options []any)
	recorder        *broker.Recorder
	beforeWriteLock func()
}

func (w *runtimeFanoutWriter) Write(ev events.Event) error {
	if w.child != nil {
		if w.beforeWriteLock != nil {
			w.beforeWriteLock()
		}
		// The diagnostic slice lives in the outer scope and is reported after
		// the locked helper unlocks, including on a sink panic.
		diagnostics := make([]error, 0, 2)
		defer func() { reportLifecycleDiagnostics(w.supervisor, w.child, diagnostics) }()
		err := w.writeHoldingWriteLock(ev, &diagnostics)
		return err
	}
	// Nil-child writers emit no child lifecycle signals, but they keep a
	// collector so an unexpected diagnostic can never be dropped.
	diagnostics := make([]error, 0, 2)
	defer func() { reportLifecycleDiagnostics(w.supervisor, w.child, diagnostics) }()
	return w.writeLocked(ev, &diagnostics)
}

// writeHoldingWriteLock scopes the writeMu acquisition so it releases before
// the outer owner reports diagnostics and returns the original IO error.
func (w *runtimeFanoutWriter) writeHoldingWriteLock(ev events.Event, diagnostics *[]error) error {
	w.child.writeMu.Lock()
	defer w.child.writeMu.Unlock()
	return w.writeLocked(ev, diagnostics)
}

// writeRunEnd publishes a run-level terminal end. A session gets at most one,
// and a child that never established a session publishes none: an empty
// session_id identifies no session to end. The writer must bear a child: the
// write lock it publishes under and the record of already-published ends both
// live on it.
func (w *runtimeFanoutWriter) writeRunEnd(ev events.Event) error {
	if w.beforeWriteLock != nil {
		w.beforeWriteLock()
	}
	diagnostics := make([]error, 0, 2)
	defer func() { reportLifecycleDiagnostics(w.supervisor, w.child, diagnostics) }()
	w.child.writeMu.Lock()
	defer w.child.writeMu.Unlock()
	if ev.SessionID == "" || w.runEndPublished(ev.SessionID) {
		return nil
	}
	if err := w.writeLockedRunEnd(ev, &diagnostics); err != nil {
		return err
	}
	w.markRunEndPublished(ev.SessionID)
	return nil
}

// runEndPublished reports whether a run-level end was already published for
// sessionID. The caller holds writeMu; the record lives under child.mu.
func (w *runtimeFanoutWriter) runEndPublished(sessionID string) bool {
	w.child.mu.Lock()
	defer w.child.mu.Unlock()
	_, published := w.child.runEnds[sessionID]
	return published
}

// markRunEndPublished records sessionID's one run-level end. The caller holds
// writeMu.
func (w *runtimeFanoutWriter) markRunEndPublished(sessionID string) {
	w.child.mu.Lock()
	defer w.child.mu.Unlock()
	if w.child.runEnds == nil {
		w.child.runEnds = make(map[string]struct{}, 1)
	}
	w.child.runEnds[sessionID] = struct{}{}
}

// reportLifecycleDiagnostics reports collected lifecycle errors outside all
// locks. It is idempotent per call site: callers report each slice once. A
// nil owner is an invariant violation, never a tolerated path: a
// child-bearing writer is built only through newRuntimeFanoutWriter, which
// requires the supervisor, and diagnostics must not be lost.
func reportLifecycleDiagnostics(s *Supervisor, child *childRuntime, diagnostics []error) {
	if s == nil {
		if child != nil || len(diagnostics) > 0 {
			id := ""
			if child != nil {
				id = child.id
			}
			panic(fmt.Sprintf("lifecycle: nil supervisor would drop %d lifecycle diagnostics for runtime %q", len(diagnostics), id))
		}
		return
	}
	for _, err := range diagnostics {
		if note, ok := err.(unrecognizedPhaseDiagnostic); ok {
			fmt.Fprintf(s.stderrWriter(), "avenor stable: %v\n", note)
			continue
		}
		s.reportLifecycleError(child, err)
	}
}

// unrecognizedPhaseDiagnostic carries a fanout unrecognized-phase note out of
// writeLocked so it is logged after every lock is released. An empty phase
// marks the one-time suppression line.
type unrecognizedPhaseDiagnostic struct {
	runtimeID string
	phase     string
}

func (e unrecognizedPhaseDiagnostic) Error() string {
	if e.phase == "" {
		return fmt.Sprintf("runtime %s %s", e.runtimeID, diagnote.SuppressedNote)
	}
	return fmt.Sprintf("runtime %s reported unrecognized phase %q", e.runtimeID, e.phase)
}

// writeLocked is the canonical event path for callers that already hold the
// child write lock. In particular, a direct permission answer must mark the
// old claim, clear its status, and publish its response as one ordered write
// relative to a reused request ID. Lifecycle errors are appended to the
// diagnostics slice before the event proceeds; publication is never suppressed
// because of a lifecycle diagnostic.
func (w *runtimeFanoutWriter) writeLocked(ev events.Event, diagnostics *[]error) error {
	return w.writeLockedTerminal(ev, diagnostics, false)
}

// writeLockedRunEnd publishes the run-level terminal end: the same
// normalization as any other event, except that it is the one write allowed to
// stamp end_kind.
func (w *runtimeFanoutWriter) writeLockedRunEnd(ev events.Event, diagnostics *[]error) error {
	return w.writeLockedTerminal(ev, diagnostics, true)
}

func (w *runtimeFanoutWriter) writeLockedTerminal(ev events.Event, diagnostics *[]error, runEnd bool) error {
	if ev.Event == "session.end" {
		stopReason, _ := ev.Fields["stop_reason"].(string)
		if ev.Fields == nil {
			ev.Fields = map[string]any{}
		}
		runtime.SetSessionEndExitCode(ev.Fields, stopReason)
	}
	// stamped is the lossless durable event (written to file/broker);
	// presentation is the bounded copy for control/status surfaces.
	stamped := cli.StampFanoutEvent(ev, w.runtimeID, w.metadata, w.control)
	if runEnd && stamped.Event == "session.end" {
		// Stamping strips a backend-supplied end_kind, so the run-level writer
		// tags its end afterwards.
		stamped.Fields["end_kind"] = "run"
	}
	presentation := events.BoundFinalOutput(stamped)
	if presentation.Event == "permission.request" && w.onPermissionReq != nil {
		if requestID, _ := presentation.Fields["request_id"].(string); requestID != "" {
			if options, _ := presentation.Fields["options"].([]any); options != nil {
				w.onPermissionReq(w.runtimeID, requestID, options)
			}
		}
	}
	// Mirror bounded presentation state onto RuntimeStatus, retaining the
	// complete reply separately for RuntimeResult.
	if w.child != nil {
		w.child.mu.Lock()
		if seq, ok := events.Int64(presentation.Fields["seq"]); ok {
			w.child.latestSeq = seq
		}
		if usage, ok := presentation.Fields["usage"].(map[string]any); ok {
			w.child.usage = make(map[string]any, len(usage))
			for k, v := range usage {
				w.child.usage[k] = v
			}
		}
		var permNotice, endNotice *parentLifecycleNotice
		switch presentation.Event {
		case "agent.status":
			if phase, _ := presentation.Fields["phase"].(string); phase != "" && w.child.phase != runstate.PhaseDone {
				// The adapter owns the agent-status presentation write; the caller's
				// done guard is the only dedup point. The label is only replaced
				// when nonempty.
				label, _ := presentation.Fields["label"].(string)
				signalPhase, recognized := runstate.ParsePhase(phase)
				if !recognized {
					signalPhase = runstate.PhaseUnknown
					if log, suppressed := w.child.unknownPhases.Admit(phase); log {
						*diagnostics = append(*diagnostics, unrecognizedPhaseDiagnostic{runtimeID: w.runtimeID, phase: phase})
					} else if suppressed {
						*diagnostics = append(*diagnostics, unrecognizedPhaseDiagnostic{runtimeID: w.runtimeID})
					}
				}
				_, _, statusErr := w.supervisor.applyLifecycle(w.child, lifecycleSignal{
					kind: signalAgentStatusObserved, class: w.child.lc.class,
					phase: signalPhase, label: label,
				})
				if statusErr != nil {
					*diagnostics = append(*diagnostics, statusErr)
				}
			}
		case "permission.request":
			w.child.pendingPermission = true
			w.child.permission = map[string]any{}
			for k, v := range presentation.Fields {
				if k == "runtime_id" || k == "run_id" || k == "run_label" || k == "ts" || k == "seq" {
					continue
				}
				w.child.permission[k] = v
			}
			// A passthrough adapter publishes only the backend's tool call. Lift
			// the flat summary before anything reads the map, so a consumer is
			// never asked to decide on a request it cannot name.
			derivePermissionDetail(w.child.permission)
			// Stamp the working directory so permission resolvers know the
			// context the command runs in.
			if w.child.dir != "" {
				w.child.permission["cwd"] = w.child.dir
			}
			// If a command is available (from tool-call correlation or
			// passthrough), analyze whether target paths escape cwd.
			// Always set path_escapes_cwd explicitly so a passthrough
			// value from the backend payload cannot persist unchallenged.
			if cmd, _ := w.child.permission["command"].(string); cmd != "" && w.child.dir != "" {
				resolved, escapes := analyzeCommandPaths(cmd, w.child.dir)
				if len(resolved) > 0 {
					w.child.permission["resolved_paths"] = resolved
				}
				w.child.permission["path_escapes_cwd"] = escapes
			}
			permNotice = capturePermissionNoticeLocked(w.child)
			if w.supervisor != nil {
				w.supervisor.syncRunActivityLocked(w.child)
			}
		case "permission.response":
			w.child.pendingPermission = false
			w.child.permission = nil
			if w.supervisor != nil {
				w.supervisor.syncRunActivityLocked(w.child)
			}
		case "session.end":
			stopReason, _ := presentation.Fields["stop_reason"].(string)
			// The adapter owns the session-end presentation (phase done and a
			// nonempty stop reason); the final-output data updates below are
			// imperative writes beside it.
			_, _, endErr := w.supervisor.applyLifecycle(w.child, lifecycleSignal{
				kind: signalSessionEndObserved, class: w.child.lc.class, stopReason: stopReason,
			})
			if endErr != nil {
				*diagnostics = append(*diagnostics, endErr)
			}
			if finalOutput, _ := presentation.Fields["final_output"].(string); finalOutput != "" {
				w.child.finalOutput = finalOutput
			}
			if fullFinalOutput, _ := stamped.Fields["final_output"].(string); fullFinalOutput != "" {
				w.child.fullFinalOutput = fullFinalOutput
				w.child.finalOutputTruncated = events.FinalOutputTruncated(fullFinalOutput)
				w.child.turnOutputReported = true
			}
			endNotice = captureSessionEndNoticeLocked(w.child, stopReason)
		case "avenor.error":
			// Only the prompt error names the provider failure a turn died of;
			// cli-sourced diagnostics (permission, cancel, teardown) must not
			// overwrite the provider excerpt the attempt records.
			if source, _ := presentation.Fields["source"].(string); source == "prompt" {
				if message, _ := presentation.Fields["message"].(string); message != "" {
					w.child.lastErrorText = events.BoundedRunes(message, maxAttemptErrorText)
				}
			}
		}
		w.child.mu.Unlock()
		if w.supervisor != nil {
			w.supervisor.notifyParentLifecycle(w.child, permNotice)
			w.supervisor.notifyParentLifecycle(w.child, endNotice)
		}
	}
	// The recorder is fed only once the durable write succeeded, so a failed
	// write cannot leave the broker holding a terminal record for a run whose
	// end the durable log rejected.
	if w.base != nil {
		if err := w.base.Write(stamped); err != nil {
			return err
		}
	}
	if w.recorder != nil {
		w.recorder.Feed(presentation)
	}
	if w.control != nil {
		w.control.PublishCanonicalEvent(stamped)
	}
	return nil
}

func (w *runtimeFanoutWriter) Close() error { return w.base.Close() }

func (w *runtimeFanoutWriter) withRecorder(r *broker.Recorder) *runtimeFanoutWriter {
	clone := *w
	clone.recorder = r
	return &clone
}

// Broker helpers.

func newRecorderFor(s *Supervisor, runID string) *broker.Recorder {
	if s.broker == nil {
		return nil
	}
	return broker.NewRecorder(s.broker, runID)
}

// resolveDirectSpawnIdentity applies workflow/roster/resume identity
// resolution to a spawn: it validates the workflow-mode selector, applies
// roster defaults for backend/agent/model/thinking, and resolves resume
// conflicts. The returned params carry the effective launch wrapper — the
// argv that will actually be exec'd — in LaunchWrapper.
func (s *Supervisor) resolveDirectSpawnIdentity(params SpawnParams) (SpawnParams, string, error) {
	workflowMode := spawnIsWorkflow(params)
	backend := params.Backend
	if backend == "" {
		backend = cli.DefaultBackend
	}
	if workflowMode {
		if params.RosterEntry != "" {
			return params, backend, fmt.Errorf("roster_entry is not valid with loop_file or team_file")
		}
		return params, backend, nil
	}
	directSupplied := effectiveIdentity{
		Backend: params.Backend, Agent: params.Agent, Model: params.Model,
		AgentProfile: params.AgentProfile, RosterFile: params.RosterFile, RosterEntry: params.RosterEntry,
		LaunchWrapper: params.LaunchWrapper,
	}
	var launch backendlaunch.Spec
	if params.RosterFile != "" {
		roster, err := rosterconfig.Load(params.RosterFile)
		if err != nil {
			return params, backend, err
		}
		entry, err := roster.Lookup(params.RosterEntry)
		if err != nil {
			return params, backend, err
		}
		backend, params.Agent, params.Model = entry.Backend, entry.Agent, entry.Model
		// Roster supplies a default; an explicitly spawned thinking level
		// wins. ValidateThinkingForBackend below sees the merged value.
		if params.Thinking == "" {
			params.Thinking = entry.Thinking
		}
		launch, err = roster.ResolveLaunch(params.RosterEntry)
		if err != nil {
			return params, backend, err
		}
		params.launchInput = entry.Input
		// The roster's persisted-session choice applies when the spawn did not
		// set its own; the nil-vs-explicit distinction is what lets a spawn
		// force ephemeral under an entry that persists.
		params.PersistSessions = rosterconfig.MergePersistChoice(params.PersistSessions, entry.PersistSessions)
		// Delegation layers the same way, through its own merge: the entry's
		// default applies only when the spawn named no choice, so the roster
		// hands its poo entries the tools without taking away a caller's
		// explicit refusal.
		params.Delegation = rosterconfig.MergeDelegationChoice(params.Delegation, entry.Delegation)
	} else {
		// No roster entry selects a launch: a backend that starts a configured
		// binary still resolves its default here.
		var err error
		launch, err = backendlaunch.Resolve(backend, "", backendlaunch.Input{})
		if err != nil {
			return params, backend, err
		}
	}
	resolved, err := s.resolveDirectResumeIdentity(params.SessionID, directSupplied, effectiveIdentity{
		Backend: backend, Agent: params.Agent, Model: params.Model,
		AgentProfile: params.AgentProfile, RosterFile: params.RosterFile, RosterEntry: params.RosterEntry,
		LaunchWrapper: params.LaunchWrapper, Launch: launch,
	})
	if err != nil {
		return params, backend, err
	}
	backend, params.Agent, params.Model, params.AgentProfile = resolved.Backend, resolved.Agent, resolved.Model, resolved.AgentProfile
	params.LaunchWrapper = resolved.LaunchWrapper
	params.RosterFile, params.RosterEntry = resolved.RosterFile, resolved.RosterEntry
	params.launch = resolved.Launch
	// Only the runtime default chose this backend when the caller named no
	// direct backend or roster entry and no resumed session supplied one.
	if err := runtime.ValidateThinkingForChosenBackend(backend, params.Thinking, s.backendSuppliedByConfig(params)); err != nil {
		return params, backend, err
	}
	return params, backend, nil
}

// errMCPLaunchWrapperDisabled is the error when raw wrapper selection is disabled.
var errMCPLaunchWrapperDisabled = errors.New("launch_wrapper: disabled for MCP on this supervisor")

// authorizeMCPLaunchFields refuses a spawn_mcp request whose effective launch
// identity the caller chose. The roster file and entry name an MCP caller
// passes are caller-authored, and command, args and settings select the
// executable, its arguments and its settings file: a caller that can set them
// runs arbitrary code with the supervisor's privileges. Only a launch the
// backend resolves for itself is allowed here, so an entry that declares none
// of the fields still spawns. The refusal names the entry and the field, or the
// backend when no entry is selected.
func (s *Supervisor) authorizeMCPLaunchFields(backend string, p SpawnParams) error {
	field := backendlaunch.Declared(p.launchInput)
	if field == "" {
		// A resume carries no roster entry of its own and inherits the session's
		// recorded launch, so compare the effective launch with the one this
		// backend resolves without any entry: anything else was configured.
		selfLaunch, err := backendlaunch.Resolve(backend, "", backendlaunch.Input{})
		if err != nil {
			return err
		}
		field = backendlaunch.Diff(p.launch, selfLaunch)
	}
	if field == "" {
		return nil
	}
	subject := fmt.Sprintf("backend %q", backend)
	if p.RosterEntry != "" {
		subject = fmt.Sprintf("roster entry %q", p.RosterEntry)
	}
	return fmt.Errorf("%s: launch fields are disabled for MCP spawns (%s)", subject, field)
}

// mcpLaunchDecision is one MCP gate's verdict on a spawn: the effective
// identity it resolved and the backend that resolution settled on. A spawn
// carrying it starts with that identity instead of resolving the roster file a
// second time.
type mcpLaunchDecision struct {
	params  SpawnParams
	backend string
}

// decideMCPLaunch resolves one MCP-originated spawn's effective identity and
// refuses a launch the caller chose. Every surface that can re-exec an
// inherited launch shares it — the spawn_mcp verb and the message tool's
// resume — so the check and the error it renders exist once. It must run before
// reservations, idempotency, or any process creation.
func (s *Supervisor) decideMCPLaunch(params SpawnParams) (mcpLaunchDecision, error) {
	resolved, backend, err := s.resolveDirectSpawnIdentity(params)
	if err != nil {
		return mcpLaunchDecision{}, err
	}
	if err := s.authorizeMCPLaunchFields(backend, resolved); err != nil {
		return mcpLaunchDecision{}, err
	}
	return mcpLaunchDecision{params: resolved, backend: backend}, nil
}

// carried hands the decision to the spawn: the params it returns carry the
// identity the gate approved instead of resolving the roster file again.
func (d mcpLaunchDecision) carried(params SpawnParams) SpawnParams {
	params.gated = &d
	return params
}

// authorizeMCPLaunchWrapper enforces the supervisor's MCP launch policy for a
// spawn_mcp request: the launch fields a selected roster entry sets and the
// launch wrapper argv. Both are taken from the effective identity — the argv and
// executable that will actually be used, after roster and resume resolution —
// so an inherited wrapper or an inherited launch is gated too. It must be called
// before reservations, idempotency, or any process creation, and the params it
// returns carry the identity it approved.
func (s *Supervisor) authorizeMCPLaunchWrapper(params SpawnParams) (SpawnParams, error) {
	policy := s.config.MCPLaunchWrapperPolicy
	hasPlacement := params.Placement != nil
	if hasPlacement {
		if params.LaunchWrapper != nil {
			return params, errors.New("placement and launch_wrapper are mutually exclusive")
		}
		var id string
		if err := json.Unmarshal(params.Placement, &id); err != nil || id == "" {
			return params, errors.New("placement: must be a non-empty string")
		}
		argv, err := policy.placementArgv(id)
		if err != nil {
			return params, err
		}
		params.LaunchWrapper = argv
		params.Placement = nil
	}
	if len(params.LaunchWrapper) > 0 {
		if err := runtime.ValidateLaunchWrapper(params.LaunchWrapper); err != nil {
			return params, fmt.Errorf("launch_wrapper: %w", err)
		}
	}
	// Resolve even when the request omits the wrapper: a resume inherits the
	// session's authoritative wrapper, and the inherited argv is the argv that
	// will be exec'd — it needs the same gate.
	decision, err := s.decideMCPLaunch(params)
	if err != nil {
		return params, err
	}
	// Placement argv went through the same identity resolution as raw
	// argv, including resume conflicts; it is authorized by ID only.
	if hasPlacement || len(decision.params.LaunchWrapper) == 0 {
		return decision.carried(params), nil
	}
	if policy == nil || len(policy.AllowedArgv) == 0 {
		return params, errMCPLaunchWrapperDisabled
	}
	if !mcpLaunchWrapperAllowed(policy, decision.params.LaunchWrapper) {
		return params, errors.New("launch_wrapper: argv is not allowed by this supervisor")
	}
	return decision.carried(params), nil
}

// SpawnMCP implements control.StableHandler for the spawn_mcp verb: an
// MCP-driven spawn whose launch fields and launch_wrapper are subject to the
// supervisor's policy. Everything else about the spawn is identical to Spawn.
func (s *Supervisor) SpawnMCP(raw json.RawMessage) (any, error) {
	p, err := parseStableSpawn(raw)
	if err != nil {
		return nil, err
	}
	// A workflow's phases resolve their own launch from the template, and a
	// template names the roster its phases select. The operator authors that on
	// the trusted spawn verb; here the caller supplies the paths, so a workflow
	// would hand the launch-field gate a pair of files the caller wrote. Workflow
	// spawns stay on the trusted verb, where the exemption was written for them.
	if spawnIsWorkflow(p) {
		return nil, errors.New("spawn_mcp: loop_file and team_file are not accepted; workflow spawns use the spawn verb")
	}
	s.applySpawnCallerParent(raw, &p)
	s.applySpawnParentRunID(&p)
	// A non-empty parent on this verb is the conversation binding or the live
	// child runtime the MCP surface's launch named, unless the MCP server
	// verified a hook-bound peer (parent_peer). For launch-bound parents, the
	// spawn requires this supervisor to hold it live so a restart or replacement
	// is reported to the host instead of minted into a ghost parent.
	p.boundParent = p.ParentRunID != "" && !p.ParentPeer
	gated, err := s.authorizeMCPLaunchWrapper(p)
	if err != nil {
		return nil, err
	}
	return s.finishSpawn(gated)
}

// parseStableSpawn parses and sanitizes a control-socket spawn payload: it
// strips workflow identity (only the internal direct-run executor may set it)
// and auto-populates ParentID from a registered caller runtime.
func parseStableSpawn(raw json.RawMessage) (SpawnParams, error) {
	var p SpawnParams
	if err := json.Unmarshal(raw, &p); err != nil {
		return p, fmt.Errorf("invalid spawn params: %w", err)
	}
	p.WorkflowID = ""
	p.NodeID = ""
	p.ActivationID = ""
	p.AttemptID = ""
	return p, nil
}

// applySpawnCallerParent auto-populates ParentID when the spawn is called by
// a known runtime: the caller embeds its own runtime_id in the spawn params;
// if it maps to a registered runtime, treat it as the parent.
func (s *Supervisor) applySpawnCallerParent(raw json.RawMessage, p *SpawnParams) {
	if p.ParentID != "" {
		return
	}
	var caller struct {
		RuntimeID string `json:"runtime_id"`
	}
	if err := json.Unmarshal(raw, &caller); err == nil && caller.RuntimeID != "" {
		s.controlMu.Lock()
		if _, ok := s.runtimes[caller.RuntimeID]; ok {
			p.ParentID = caller.RuntimeID
		}
		s.controlMu.Unlock()
	}
}

// applySpawnParentRunID records the runtime tree edge for a nested delegation
// spawn: a caller that names a live child runtime as its broker parent is that
// runtime's child, so the supervisor's tree shows the relationship a
// conversation binding would have recorded. The broker route (ParentRunID) and
// the tree edge (ParentID) name the same runtime here; ParentRunID alone stays
// broker identity when it names a record this supervisor does not run.
func (s *Supervisor) applySpawnParentRunID(p *SpawnParams) {
	if p.ParentID != "" || p.ParentRunID == "" {
		return
	}
	s.controlMu.Lock()
	if _, ok := s.runtimes[p.ParentRunID]; ok {
		p.ParentID = p.ParentRunID
	}
	s.controlMu.Unlock()
}

// finishSpawn applies idempotency and starts the runtime for a
// control-socket spawn (shared by the spawn and spawn_mcp verbs).
func (s *Supervisor) finishSpawn(p SpawnParams) (any, error) {
	if p.IdempotencyKey != "" {
		hash, err := IdempotencyHash(p)
		if err != nil {
			return nil, fmt.Errorf("idempotency hash: %w", err)
		}
		return s.idempotentSpawn(p, hash)
	}
	return s.spawn(p)
}

// StableHandler implementation.

func (s *Supervisor) Spawn(raw json.RawMessage) (any, error) {
	p, err := parseStableSpawn(raw)
	if err != nil {
		return nil, err
	}
	if p.Placement != nil {
		return nil, errors.New("placement: requires spawn_mcp")
	}
	s.applySpawnCallerParent(raw, &p)
	return s.finishSpawn(p)
}
func (s *Supervisor) List() any {
	return s.listRuntimes()
}

func (s *Supervisor) Shutdown(mode string) error {
	finish, err := s.PrepareShutdown(mode)
	if err != nil {
		return err
	}
	finish()
	return nil
}

// PrepareShutdown stops the children and returns the signal that lets Run exit.
func (s *Supervisor) PrepareShutdown(mode string) (func(), error) {
	if mode != "graceful" && mode != "kill" {
		return nil, fmt.Errorf("shutdown mode must be graceful or kill")
	}
	s.shutdown(mode)
	return func() { s.shutdownChOnce.Do(func() { close(s.shutdownCh) }) }, nil
}

func (s *Supervisor) RuntimeStatus(rtID string) (any, error) {
	s.controlMu.Lock()
	rt := s.runtimes[rtID]
	s.controlMu.Unlock()
	if rt == nil {
		return nil, &control.RuntimeNotFoundError{RuntimeID: rtID}
	}
	rt.mu.Lock()
	status := rt.lc.runtimeStatus()
	identity := s.statusIdentity(rt, rt.session.SessionID)
	entry := map[string]any{
		"runtime_id":         rt.id,
		"session_id":         rt.session.SessionID,
		"run_id":             rt.runID,
		"label":              rt.displayName,
		"agent":              identity.Agent,
		"agent_profile":      identity.AgentProfile,
		"model":              identity.Model,
		"thinking":           rt.thinking,
		"backend":            identity.Backend,
		"roster_file":        identity.RosterFile,
		"roster_entry":       identity.RosterEntry,
		"effective_agent":    identity.Agent,
		"effective_model":    identity.Model,
		"effective_backend":  identity.Backend,
		"dir":                rt.dir,
		"status":             string(status),
		"started_at":         rt.startedAt,
		"exit_code":          rt.exitCode,
		"stop_reason":        rt.lastStopReason,
		"on_event":           rt.onEvent,
		"event_path":         rt.onEvent,
		"sentinel_file":      rt.sentinelFile,
		"parent_id":          rt.parentID,
		"parent_run_id":      rt.parentRunID,
		"children":           rt.children,
		"pid":                rt.session.PID,
		"phase":              string(rt.phase),
		"phase_label":        rt.phaseLabel,
		"pending_permission": rt.pendingPermission,
		"latest_seq":         rt.latestSeq,
		"auto_approve":       rt.autoApprove,
		// True once a pending request exhausted its decider retries (harness
		// spawns or direct-model calls); it stays pending for a human gate.
		"permission_decider_exhausted": rt.permissionDeciderExhausted,
	}
	if rt.permissionDecider != nil {
		entry["permission_decider"] = rt.permissionDecider.Entry
	}
	if rt.modelDecider != nil {
		entry["permission_model_decider"] = rt.modelDecider.Provider + "/" + rt.modelDecider.Model
	}
	if rt.permission != nil {
		perm := make(map[string]any, len(rt.permission))
		for k, v := range rt.permission {
			perm[k] = v
		}
		entry["permission"] = perm
	}
	if rt.usage != nil {
		usage := make(map[string]any, len(rt.usage))
		for k, v := range rt.usage {
			usage[k] = v
		}
		entry["usage"] = usage
	}
	if rt.finalOutput != "" {
		entry["final_output"] = rt.finalOutput
	}
	if rt.finalOutputTruncated {
		entry["final_output_truncated"] = true
	}
	if rt.workflowID != "" {
		entry["workflow_id"] = rt.workflowID
		entry["node_id"] = rt.nodeID
		entry["activation_id"] = rt.activationID
		entry["attempt_id"] = rt.attemptID
	}
	rt.mu.Unlock()
	return entry, nil
}

// RuntimeResult exposes the complete terminal reply without widening the
// bounded RuntimeStatus presentation surface.
func (s *Supervisor) RuntimeResult(rtID string) (any, error) {
	s.controlMu.Lock()
	rt := s.runtimes[rtID]
	s.controlMu.Unlock()
	if rt == nil {
		return nil, fmt.Errorf("runtime %q not found", rtID)
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return map[string]any{"final_output": rt.fullFinalOutput, "sentinel_file": rt.sentinelFile}, nil
}

// RuntimeWaitTurn blocks until the runtime's next running→idle transition
// settles: an in-flight turn is waited out, and a turn prompted while the
// runtime is idle is covered too — a pre-existing idle state never returns
// on its own. The result mirrors the supervisor's own runtime state (the
// durable fullFinalOutput, the session.end stop_reason, and the session ID)
// rather than any event-delivery stream. A non-positive timeout waits
// indefinitely; control.ErrWaitTurnTimeout is returned when the timeout
// elapses first. Cancelling ctx abandons the wait, returning ctx.Err().
func (s *Supervisor) RuntimeWaitTurn(ctx context.Context, rtID string, timeout time.Duration) (any, error) {
	s.controlMu.Lock()
	child := s.runtimes[rtID]
	s.controlMu.Unlock()
	if child == nil {
		return nil, fmt.Errorf("runtime %q not found", rtID)
	}

	child.mu.Lock()
	if child.lc.isCompleted() {
		// An ended runtime has no further turn to observe.
		result := s.waitTurnResultLocked(child)
		child.mu.Unlock()
		return result, nil
	}
	// Register before deciding what to wait for: a settle cannot slip between
	// the state snapshot and the wait.
	wait := make(chan struct{})
	child.turnWaiters = append(child.turnWaiters, wait)
	child.mu.Unlock()

	var timerC <-chan time.Time
	if timeout > 0 {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		timerC = timer.C
	}
	select {
	case <-wait:
	case <-timerC:
		// The settle and the timer can become readable together; select picks
		// randomly between them, so prefer the settled result when it is
		// already available.
		select {
		case <-wait:
		default:
			child.mu.Lock()
			child.removeTurnWaiterLocked(wait)
			child.mu.Unlock()
			return nil, control.ErrWaitTurnTimeout
		}
	case <-ctx.Done():
		// The settle and the cancellation can become readable together; select
		// picks randomly between them, so prefer the settled result when it is
		// already available.
		select {
		case <-wait:
		default:
			child.mu.Lock()
			child.removeTurnWaiterLocked(wait)
			child.mu.Unlock()
			return nil, ctx.Err()
		}
	case <-child.done:
		// The runtime ended without a turn settling since registration (e.g.
		// an aborted start attempt); report the terminal snapshot.
	}
	child.mu.Lock()
	defer child.mu.Unlock()
	return s.waitTurnResultLocked(child), nil
}

// waitTurnResultLocked snapshots the turn result from the supervisor's own
// runtime state. Callers must hold child.mu.
func (s *Supervisor) waitTurnResultLocked(child *childRuntime) map[string]any {
	return map[string]any{
		"runtime_id":   child.id,
		"session_id":   child.session.SessionID,
		"stop_reason":  child.lastStopReason,
		"final_output": child.fullFinalOutput,
	}
}

func (s *Supervisor) RuntimeCancel(rtID string) error {
	return s.cancelRuntime(rtID)
}

// RuntimeCancelChild cancels one child a run spawned, on the proof that the
// caller spawned it. The credential is the cancel token the spawn result
// carries: it reaches that one caller and no other run, so a sibling holding
// the parent run id they share cannot cancel a run it did not create.
func (s *Supervisor) RuntimeCancelChild(cancelToken, rtID string) error {
	if cancelToken == "" {
		return errors.New("cancel child: the cancel token avenor spawn reported is required")
	}
	s.controlMu.Lock()
	rt := s.runtimes[rtID]
	s.controlMu.Unlock()
	if rt == nil {
		return &control.RuntimeNotFoundError{RuntimeID: rtID}
	}
	rt.mu.Lock()
	expected := rt.answerToken
	rt.mu.Unlock()
	// A refusal names what was asked and not the credential, matching the
	// answer-permission path: the caller learns it does not hold the token.
	if expected == "" || subtle.ConstantTimeCompare([]byte(expected), []byte(cancelToken)) != 1 {
		return fmt.Errorf("%w: runtime %q", control.ErrNotASpawnedChild, rtID)
	}
	return s.cancelRuntime(rtID)
}

func (s *Supervisor) RuntimePrompt(rtID, text, requestID string) error {
	return s.RuntimePromptWithMode(rtID, text, control.PromptOptions{
		Mode:      control.PromptModeFollowUp,
		RequestID: requestID,
	})
}

// RuntimePromptWithMode delivers a prompt to one runtime in the selected mode.
// Steer goes into the active turn, follow-up queues the next turn, and interrupt
// stops the current turn and runs this prompt next.
//
// With a RequestID, the call reserves the request before delivery. A duplicate
// returns nil. On failure, the call releases the reservation so a retry can run.
func (s *Supervisor) RuntimePromptWithMode(rtID, text string, opts control.PromptOptions) error {
	if opts.RequestID != "" {
		s.controlMu.Lock()
		if handled, ok := s.handledQuestions[rtID]; ok && handled.requestID == opts.RequestID {
			// The reservation covers an in-flight delivery, so a duplicate returns nil.
			s.controlMu.Unlock()
			return nil
		}
		s.handledQuestions[rtID] = handledChildQuestion{requestID: opts.RequestID, at: time.Now()}
		s.controlMu.Unlock()
	}

	err := s.deliverRuntimePrompt(rtID, text, opts)
	if err != nil && opts.RequestID != "" {
		s.controlMu.Lock()
		if handled, ok := s.handledQuestions[rtID]; ok && handled.requestID == opts.RequestID {
			delete(s.handledQuestions, rtID)
		}
		s.controlMu.Unlock()
	}
	return err
}

func (s *Supervisor) deliverRuntimePrompt(rtID, text string, opts control.PromptOptions) error {
	s.clearPendingChildQuestion(rtID, opts.RequestID)

	mode, err := control.ParsePromptMode(string(opts.Mode))
	if err != nil {
		return err
	}
	s.controlMu.Lock()
	rt := s.runtimes[rtID]
	s.controlMu.Unlock()
	if rt == nil {
		return fmt.Errorf("runtime %q not found", rtID)
	}
	switch mode {
	case control.PromptModeSteer:
		return s.steerRuntimePrompt(rt, text)
	case control.PromptModeInterrupt:
		return s.queueInterruptPrompt(rt, text, opts.KeepQueue)
	default:
		return s.queueRuntimePrompt(rt, text)
	}
}

func (s *Supervisor) queueRuntimePrompt(rt *childRuntime, text string) error {
	rt.mu.Lock()
	if rt.lc.isCompleted() {
		rt.mu.Unlock()
		return fmt.Errorf("runtime %q has ended", rt.id)
	}
	rt.promptQueue = append(rt.promptQueue, text)
	rt.mu.Unlock()
	rt.signalPrompt()
	return nil
}

func (s *Supervisor) queueInterruptPrompt(rt *childRuntime, text string, keepQueue bool) error {
	rt.mu.Lock()
	if rt.lc.isCompleted() {
		rt.mu.Unlock()
		return fmt.Errorf("runtime %q has ended", rt.id)
	}
	if !keepQueue {
		rt.promptQueue = nil
	}
	// Prepend the interrupt prompt to the front of the queue so it runs next.
	rt.promptQueue = append([]string{text}, rt.promptQueue...)
	interruptFn := rt.interruptFn
	rt.mu.Unlock()
	rt.signalPrompt()
	if interruptFn != nil {
		interruptFn()
	}
	return nil
}

func (s *Supervisor) steerRuntimePrompt(rt *childRuntime, text string) error {
	rt.writeMu.Lock()
	rt.mu.Lock()
	if rt.lc.isCompleted() {
		rt.mu.Unlock()
		rt.writeMu.Unlock()
		return fmt.Errorf("runtime %q has ended", rt.id)
	}
	if !rt.lc.isActive() || rt.provider == nil {
		// No turn is in flight: steering an idle runtime starts its next turn.
		rt.promptQueue = append(rt.promptQueue, text)
		rt.mu.Unlock()
		rt.writeMu.Unlock()
		rt.signalPrompt()
		return nil
	}
	provider := rt.provider
	if _, ok := provider.(runtime.Steerer); !ok {
		backend := rt.effectiveBackend
		if backend == "" {
			backend = rt.backend
		}
		rt.mu.Unlock()
		rt.writeMu.Unlock()
		return fmt.Errorf("steer runtime %q: backend %q: %w", rt.id, backend, runtime.ErrSteerUnsupported)
	}
	lifecycle := rt.providerLifecycle
	if lifecycle == nil || lifecycle.provider != provider {
		lifecycle = newPermissionProviderLifecycle(rt, provider, rt.session.SessionID)
		lifecycle.closing = rt.lc.isShuttingDown()
		if lifecycle.closing {
			lifecycle.cancelAnswers()
		}
		rt.providerLifecycle = lifecycle
	}
	turn := lifecycle.turn
	sessionID := rt.session.SessionID
	ctx := lifecycle.answerCtx
	rt.mu.Unlock()
	rt.writeMu.Unlock()
	if turn == nil || sessionID == "" {
		return fmt.Errorf("steer runtime %q: no active turn", rt.id)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	steerCtx, cancel := context.WithTimeout(ctx, control.SteerHandoffTimeout)
	defer cancel()
	if err := turn.Steer(steerCtx, sessionID, text); err != nil {
		return fmt.Errorf("steer runtime %q: %w", rt.id, err)
	}
	return nil
}

// RuntimePromptChild prompts a runtime the caller's run spawned. The proof is
// the prompt token the spawn result carried. That token reaches the spawner
// alone, so a run prompts only its own children, never itself or a sibling.
func (s *Supervisor) RuntimePromptChild(promptToken, rtID, text string, opts control.PromptOptions) error {
	if promptToken == "" {
		return fmt.Errorf("%w: runtime %q", control.ErrNotASpawnedChild, rtID)
	}
	s.controlMu.Lock()
	rt := s.runtimes[rtID]
	s.controlMu.Unlock()
	if rt == nil {
		return &control.RuntimeNotFoundError{RuntimeID: rtID}
	}
	rt.mu.Lock()
	expected := rt.answerToken
	rt.mu.Unlock()
	if expected == "" || subtle.ConstantTimeCompare([]byte(expected), []byte(promptToken)) != 1 {
		return fmt.Errorf("%w: runtime %q", control.ErrNotASpawnedChild, rtID)
	}
	return s.RuntimePromptWithMode(rtID, text, opts)
}

func (s *Supervisor) clearPendingChildQuestion(childID, requestID string) {
	s.controlMu.Lock()
	pq, ok := s.pendingQuestions[childID]
	if ok && requestID != "" && pq.requestID != requestID {
		s.controlMu.Unlock()
		return
	}
	if ok {
		delete(s.pendingQuestions, childID)
	}
	s.controlMu.Unlock()
	if ok && pq.timer != nil {
		pq.timer.Stop()
	}
}

func (s *Supervisor) RuntimeAnswerPermission(rtID, requestID, optionID, message string) error {
	return s.permissions.answerPermission(rtID, requestID, optionID, message)
}

// RuntimeAnswerChildPermission answers the ask a runtime is waiting on, on the
// proof that the caller spawned it. The credential is the answer token the spawn
// result carries: it reaches that one caller and no other run, so a sibling
// cannot use it, and a run cannot present its way into its own ask.
//
// A run the file handler derived is answered through its response file, which is
// the only surface that reaches that resolver; every other run is answered
// through its claim, which needs the request id the event named.
func (s *Supervisor) RuntimeAnswerChildPermission(answerToken, rtID, requestID, optionID, message string) error {
	switch {
	case answerToken == "":
		return errors.New("answer child permission: the answer token avenor spawn reported is required")
	case rtID == "":
		return errors.New("answer child permission: a runtime id is required")
	case optionID == "":
		return errors.New("answer child permission: an option id is required")
	}
	s.controlMu.Lock()
	rt := s.runtimes[rtID]
	s.controlMu.Unlock()
	if rt == nil {
		return &control.RuntimeNotFoundError{RuntimeID: rtID}
	}
	rt.mu.Lock()
	expected := rt.answerToken
	fileHandler := rt.fileHandler
	rt.mu.Unlock()
	if expected == "" || subtle.ConstantTimeCompare([]byte(expected), []byte(answerToken)) != 1 {
		// A refusal names what was asked and not the credential: the caller
		// learns it does not hold the token, and nothing else.
		return fmt.Errorf("%w: runtime %q", control.ErrNotASpawnedChild, rtID)
	}

	if fileHandler != nil {
		err := permission.Respond(fileHandler.BasePath, permission.Response{OptionID: optionID, Message: message})
		var notOffered *permission.ErrOptionNotOffered
		if err == nil || errors.As(err, &notOffered) {
			return err
		}
		if !errors.Is(err, permission.ErrRequestMissing) && !errors.Is(err, permission.ErrRequestMalformed) {
			return err
		}
		// Nothing is published at the base: the run's resolver is not the file
		// one, so the ask is answered through its claim.
	}
	if requestID == "" {
		return errors.New("answer child permission: the runtime publishes no request file, so the request id its event named is required")
	}
	return s.RuntimeAnswerPermission(rtID, requestID, optionID, message)
}

func (s *Supervisor) RuntimeSendToParent(rtID, message string) error {
	s.controlMu.Lock()
	child := s.runtimes[rtID]
	s.controlMu.Unlock()
	if child == nil {
		return fmt.Errorf("runtime %q not found", rtID)
	}
	child.mu.Lock()
	parentID := child.parentID
	childSessionID := child.session.SessionID
	child.mu.Unlock()
	if parentID == "" {
		return fmt.Errorf("runtime %q has no parent", rtID)
	}
	s.controlMu.Lock()
	parent := s.runtimes[parentID]
	s.controlMu.Unlock()
	if parent == nil {
		return fmt.Errorf("parent runtime %q not found", parentID)
	}
	parent.mu.Lock()
	parentSessionID := parent.session.SessionID
	parent.mu.Unlock()
	s.controlMu.Lock()
	s.childQuestionSeq++
	requestID := fmt.Sprintf("cq_%d", s.childQuestionSeq)
	if existing, ok := s.pendingQuestions[rtID]; ok {
		if existing.timer != nil {
			existing.timer.Stop()
		}
		delete(s.pendingQuestions, rtID)
	}
	timer := time.AfterFunc(s.childQuestionTimeout, func() {
		s.controlMu.Lock()
		pq, ok := s.pendingQuestions[rtID]
		if !ok || pq.requestID != requestID {
			s.controlMu.Unlock()
			return
		}
		delete(s.pendingQuestions, rtID)
		s.controlMu.Unlock()
		_ = s.RuntimePrompt(rtID, fmt.Sprintf("No parent response received within %s. Continue with your best judgment and state assumptions.", s.childQuestionTimeout), requestID)
	})
	s.pendingQuestions[rtID] = pendingChildQuestion{requestID: requestID, timer: timer}
	s.controlMu.Unlock()
	s.control.PublishEvent(events.Event{
		Event:     runtime.EventChildQuestion,
		SessionID: parentSessionID,
		Fields: func() map[string]any {
			fields := runtime.ChildQuestionPayload{
				RuntimeID: parentID,
				SessionID: childSessionID,
				ChildID:   rtID,
				Message:   message,
				RequestID: requestID,
			}.Fields()
			fields["parent_id"] = parentID
			fields["ts"] = time.Now().UnixMilli()
			return fields
		}(),
	})
	return nil
}

func backoffDelay(attempt int) time.Duration {
	seconds := 2 << uint(attempt-1)
	if seconds > 30 {
		seconds = 30
	}
	return time.Duration(seconds) * time.Second
}

// retryWaitTimer is the supervisor's retry wait. Tests substitute it to observe
// the delay a provider's hint produces.
var retryWaitTimer = time.After

// StableAdapter implementation — used by HTTPDebugServer for per-runtime HTTP endpoints.

// HTTPRuntimeStatus implements control.StableAdapter.  Returns the runtime
// snapshot when runtimeID is known.  Returns control.ErrRuntimeNotFound when
// the ID does not exist.
func (s *Supervisor) HTTPRuntimeStatus(runtimeID string) (any, error) {
	s.controlMu.Lock()
	rt := s.runtimes[runtimeID]
	s.controlMu.Unlock()
	if rt == nil {
		return nil, control.ErrRuntimeNotFound
	}
	snap, err := s.RuntimeStatus(runtimeID)
	if err != nil {
		return nil, err
	}
	return snap, nil
}

// HTTPCancelRuntime implements control.StableAdapter.  Returns
// control.ErrRuntimeNotFound when the ID does not exist.
func (s *Supervisor) HTTPCancelRuntime(runtimeID string) error {
	s.controlMu.Lock()
	rt := s.runtimes[runtimeID]
	s.controlMu.Unlock()
	if rt == nil {
		return control.ErrRuntimeNotFound
	}
	return s.cancelRuntime(runtimeID)
}

// analyzeCommandPaths performs a best-effort analysis of a command string to
// identify path-like arguments and determine whether any resolved path
// escapes the working directory. This is used to enrich permission.request
// metadata so resolvers can make informed safety decisions.
//
// The analysis is intentionally conservative: it only flags potential escapes
// and does not attempt to fully parse shell syntax. False positives (flagging
// a safe path) are acceptable; false negatives (missing a dangerous path) are
// not. Does not resolve symlinks; a symlink inside cwd pointing outside will
// not be flagged as an escape.
func analyzeCommandPaths(command, cwd string) (resolved []string, escapes bool) {
	cwdAbs, err := filepath.Abs(cwd)
	if err != nil {
		return nil, false
	}

	tokens := strings.Fields(command)
	for _, tok := range tokens {
		// Skip flags and options.
		if strings.HasPrefix(tok, "-") {
			continue
		}
		// Skip obvious command names (first non-flag token is usually the
		// executable).
		if len(resolved) == 0 && len(tokens) > 0 && tok == tokens[0] {
			// Only skip if it looks like a bare command name, not a path.
			if !strings.ContainsAny(tok, `/\`) {
				continue
			}
		}
		// Check if the token looks like a path (contains a separator or starts
		// with . or ~).
		if !strings.ContainsAny(tok, `/\`) && !strings.HasPrefix(tok, "~") && !strings.HasPrefix(tok, ".") {
			continue
		}

		var resolvedPath string
		if filepath.IsAbs(tok) {
			resolvedPath = filepath.Clean(tok)
		} else {
			resolvedPath = filepath.Clean(filepath.Join(cwdAbs, tok))
		}
		resolved = append(resolved, resolvedPath)

		// Check if the resolved path escapes cwd. filepath.Rel compares path
		// elements with the host's case rules (case-insensitive on Windows).
		if !pathInsideDir(cwdAbs, resolvedPath) {
			escapes = true
		}
	}
	return resolved, escapes
}

// pathInsideDir reports whether path is cwd or lies beneath it.
func pathInsideDir(cwd, path string) bool {
	rel, err := filepath.Rel(cwd, path)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// resolveWorkflowRoot returns the configured workflow root, or the default
// under the avenor state home (see appdir.StateHome for the fallback rule).
// It never creates directories; the manager creates them on first workflow
// use.
func resolveWorkflowRoot(configured string) string {
	if configured != "" {
		return configured
	}
	return filepath.Join(appdir.StateHome(), "workflows")
}

// resolveWorkflowAdapterDir returns the configured adapter manifest directory,
// or the default under the shared avenor config home (XDG_CONFIG_HOME/avenor,
// falling back to ~/.config/avenor) when unset. It never creates directories.
func resolveWorkflowAdapterDir(configured string) string {
	if configured != "" {
		return configured
	}
	return filepath.Join(appdir.ConfigHome(), "workflow-adapters")
}

// resolveWorkflowControllerDir returns the configured controller definition
// directory, or the default under the shared avenor config home
// (XDG_CONFIG_HOME/avenor, falling back to ~/.config/avenor) when unset. It
// never creates directories.
func resolveWorkflowControllerDir(configured string) string {
	if configured != "" {
		return configured
	}
	return filepath.Join(appdir.ConfigHome(), "workflow-controllers")
}

// loadWorkflowAdapters loads the adapter manifest registry from the
// configured (or default) adapter directory into the supervisor's immutable
// registry slot. A directory-level load failure leaves the registry nil —
// every adapter reports unavailable — and is logged. Per-manifest failures
// (invalid, untrusted, or duplicate IDs) are logged and skip only their own
// file; manifests are host configuration and a broken one must not disable
// the other adapters.
func (s *Supervisor) loadWorkflowAdapters() {
	dir := resolveWorkflowAdapterDir(s.config.WorkflowAdapterDir)
	reg, err := workflowcontroller.LoadAdapterRegistry(dir)
	if err != nil {
		log.Printf("workflow: adapter registry load from %s failed (adapters unavailable): %v", dir, err)
		s.workflowAdapters.Store(nil)
		return
	}
	for _, loadErr := range reg.Errors() {
		log.Printf("workflow: adapter manifest %s not loaded: %v", loadErr.File, loadErr.Err)
	}
	s.workflowAdapters.Store(reg)
}

// reconcileWorkflowControllers reconciles the host-owned controller definition
// directory into the store. A definition for an unknown controller creates it
// (disabled unless the definition says otherwise); a definition whose
// max_inflight or desired_state differs from the record updates it with a
// recorded event; a controller whose definition was removed is left alone,
// never deleted. Directory-level and per-definition failures are logged and
// skip only their own controller: definitions are host configuration and a
// broken one must not disable the other controllers.
func (s *Supervisor) reconcileWorkflowControllers(store *workflowcontroller.ControllerStore) {
	dir := resolveWorkflowControllerDir(s.config.WorkflowControllerDir)
	defs, err := workflowcontroller.LoadControllerDefinitions(dir)
	if err != nil {
		log.Printf("workflow: controller definition load from %s failed (existing controllers keep their recorded state): %v", dir, err)
		return
	}
	for _, failure := range defs.Failures {
		log.Printf("workflow: controller definition %s not applied: %v", failure.File, failure.Err)
	}
	for _, def := range defs.Definitions {
		rec, ok, err := store.Get(def.ControllerID)
		if err != nil {
			log.Printf("workflow: controller definition %s not applied: %v", def.File, err)
			continue
		}
		maxInflightReconciled := false
		if !ok {
			rec, err = store.Create(def.ControllerID, def.MaxInflight)
			if err != nil {
				log.Printf("workflow: controller definition %s not applied: %v", def.File, err)
				continue
			}
			desired := rec.DesiredState
			if def.DesiredState != "" {
				desired = def.DesiredState
			}
			log.Printf("workflow: controller %s created from definition %s (max_inflight=%d, desired_state=%s)", def.ControllerID, def.File, def.MaxInflight, desired)
		} else if rec.MaxInflight != def.MaxInflight {
			if rec, err = store.SetMaxInflight(def.ControllerID, def.MaxInflight); err != nil {
				log.Printf("workflow: controller definition %s not applied: %v", def.File, err)
				continue
			}
			maxInflightReconciled = true
			log.Printf("workflow: controller %s max_inflight reconciled from definition %s to %d", def.ControllerID, def.File, def.MaxInflight)
		}
		if def.DesiredState != "" && rec.DesiredState != def.DesiredState {
			if _, err := store.SetDesiredState(def.ControllerID, def.DesiredState, fmt.Sprintf("controller definition %s", def.File)); err != nil {
				partial := "desired_state failed"
				if maxInflightReconciled {
					partial = "max_inflight reconciled, desired_state failed"
				}
				log.Printf("workflow: controller definition %s partially applied (%s): %v", def.File, partial, err)
				continue
			}
			log.Printf("workflow: controller %s desired_state reconciled from definition %s to %s", def.ControllerID, def.File, def.DesiredState)
		}
	}
}

// workflowManager returns the workflow manager for the configured workflow
// root, running the exactly-once startup barrier on first use. Safe for
// concurrent use; every caller waits on the same barrier and shares its
// retained results.
func (s *Supervisor) workflowManager() *workflow.Manager {
	s.workflowOnce.Do(s.runWorkflowStartupBarrier)
	return s.workflowMgr
}

// hasExistingWorkflowState reports whether durable workflow or controller
// state already exists under root. It is a pure stat check and never creates
// anything.
func hasExistingWorkflowState(root string) bool {
	for _, dir := range []string{
		filepath.Join(root, "instances"),
		filepath.Join(root, "controllers"),
	} {
		if _, err := os.Stat(dir); err == nil {
			return true
		}
	}
	return false
}

// runWorkflowStartupBarrier is the exactly-once startup barrier. It constructs
// and registers the workflow manager, recovers the workflow catalog, rebuilds
// the candidate index, and recovers controller records, starting a leader loop
// for every recovered controller whose desired state is enabled. A recovery
// failure is retained as the barrier error: workflow RPCs keep serving, the
// candidate index stays not-recovered, and every controller method fails until
// the process restarts.
func (s *Supervisor) runWorkflowStartupBarrier() {
	root := resolveWorkflowRoot(s.config.WorkflowRoot)
	// Orphaned adapter staging files predate every live state; sweep them
	// before recovery hands leadership back out.
	sweepOrphanedAdapterFiles(root)
	var m *workflow.Manager
	if s.testHooks.workflowNow != nil {
		m = workflow.NewManagerWithClock(workflow.NewStoreWithClock(root, s.testHooks.workflowNow), s.testHooks.workflowNow)
	} else {
		m = workflow.NewManager(workflow.New(root))
	}
	m.RegisterExecutor(workflow.ActionRun, s.directRunExecutor())
	m.RegisterExecutor(workflow.ActionLoop, s.loopExecutor())
	m.RegisterExecutor(workflow.ActionTeam, s.teamExecutor())
	s.workflowMgr = m
	// Keep the lazy wrapper registered, not the bare manager: only the wrapper
	// routes workflow.cancel through cancelWorkflowRuntimes to terminate
	// in-flight attempt runtimes owned by this supervisor.
	s.control.SetWorkflowHandler(lazyWorkflowHandler{s})
	s.workflowControllers = workflowcontroller.NewStore(root)

	var barrierErr error
	// Catalog recovery is skipped when the workflow root does not exist: the
	// catalog is empty, and construction must stay side-effect free (Catalog
	// creates the root). The candidate index is still marked recovered-empty
	// so workflow.ready serves immediately instead of reporting a permanent
	// not-recovered error. ResumeAwaitingChildren performs the catalog
	// recovery internally, so it sequences before RebuildCandidateIndex.
	if _, err := os.Stat(root); err == nil {
		summary, err := m.ResumeAwaitingChildren()
		if err != nil {
			barrierErr = fmt.Errorf("workflow catalog recovery: %w", err)
		} else {
			log.Printf("workflow: startup composition resume: resolved=%d still_awaiting=%d errors=%d", summary.Resolved, summary.StillAwaiting, len(summary.Errors))
			if err := m.RebuildCandidateIndex(s.supervisorIdentity()); err != nil {
				barrierErr = fmt.Errorf("workflow candidate index rebuild: %w", err)
			}
		}
	} else {
		m.MarkCandidateIndexEmpty(s.supervisorIdentity())
	}
	if barrierErr == nil {
		recovered, err := s.workflowControllers.Recover()
		if err != nil {
			barrierErr = fmt.Errorf("workflow controller recovery: %w", err)
		} else {
			for _, failure := range recovered.Failures {
				log.Printf("workflow: controller recovery skipped: %v", failure)
			}
			// Reconcile the host-owned controller definitions before starting
			// leader loops, so a definition's desired_state and max_inflight
			// land before any loop observes the record.
			s.reconcileWorkflowControllers(s.workflowControllers)
			// Read the post-reconcile records: a definition may have created
			// or enabled a controller Recover did not see enabled.
			records, err := s.workflowControllers.List()
			if err != nil {
				barrierErr = fmt.Errorf("workflow controller listing: %w", err)
			}
			if barrierErr == nil {
				for _, rec := range records.Records {
					if rec.DesiredState == workflowcontroller.DesiredEnabled {
						s.startControllerLoop(s.workflowControllers, rec.ControllerID)
					}
				}
			}
		}
	}
	// Recovered enabled controllers poll adapters; load the registry here so
	// an enabled startup never runs without it.
	s.loadWorkflowAdapters()
	if barrierErr == nil && s.config.WorkflowLeaseSweepInterval > 0 {
		// The loop reads workflowMgr directly: it is assigned above and only
		// starts after the barrier has fully succeeded, so re-entering the
		// barrier's sync.Once is neither needed nor safe.
		s.startLeaseSweepLoop()
	}
	if barrierErr != nil {
		s.workflowBarrierErr = barrierErr
		log.Printf("workflow: startup barrier failed (workflow RPCs remain available; controllers disabled for this process): %v", barrierErr)
	}
}

// workflowBarrierResult returns the retained barrier outcome. It always
// includes the manager (workflow RPCs serve regardless of barrier errors) and
// reports the barrier error so callers can refuse controller activity.
func (s *Supervisor) workflowBarrierResult() (*workflow.Manager, *workflowcontroller.ControllerStore, error) {
	s.workflowOnce.Do(s.runWorkflowStartupBarrier)
	return s.workflowMgr, s.workflowControllers, s.workflowBarrierErr
}

// supervisorIdentity is this supervisor's stable owner identity, combining the
// run ID with the current PID. It stamps rebuilt candidates and identifies the
// leader-loop lease owner.
func (s *Supervisor) supervisorIdentity() string {
	return fmt.Sprintf("%s:%d", s.runID, os.Getpid())
}

// controllerLoop tracks one controller runner for a single controller in
// this process. The runner is constructed before the handle is published, so
// stop always reaches a live runner; the handle's goroutine only waits for
// the runner to exit.
type controllerLoop struct {
	done   chan struct{}
	runner *workflowcontroller.Runner
}

// stop stops the loop's runner and waits for it to release its lease and
// finish. Safe to call concurrently and on an already-stopped runner.
func (l *controllerLoop) stop() {
	l.runner.Stop()
}

// runnerStatus returns the runner's current status.
func (l *controllerLoop) runnerStatus() workflowcontroller.RunnerStatus {
	return l.runner.Status()
}

// startControllerLoop starts the process's single leader loop for controllerID
// if one is not already running. A map entry whose loop has already exited is
// replaced. Call only after a successful barrier.
func (s *Supervisor) startControllerLoop(store *workflowcontroller.ControllerStore, controllerID string) {
	s.controllerLoopsMu.Lock()
	defer s.controllerLoopsMu.Unlock()
	if s.loopsStopped {
		return
	}
	if existing, ok := s.controllerLoops[controllerID]; ok {
		select {
		case <-existing.done:
			// Stale entry from a loop that already exited on its own; the
			// exited loop's own cleanup races with us, so replace it here.
		default:
			return
		}
	}
	// The runner is constructed before the handle is published so a
	// concurrent stop always reaches a live runner. Its goroutine starts
	// before the map insert; a disable that misses the entry persists the
	// disabled state first, so the runner self-exits on its next
	// acquisition attempt. workflowMgr is read directly because both call
	// sites (the startup barrier and enable) run after the barrier has
	// assigned it; workflowManager here would re-enter the barrier's
	// sync.Once and deadlock.
	changeCh, cancelChange := s.workflowMgr.SubscribeChanges()
	capacityCh, cancelCapacity := s.SubscribeCapacityChanges()
	deps := &stableRunnerDeps{s: s, controllerID: controllerID}
	runner := workflowcontroller.NewRunner(workflowcontroller.RunnerConfig{
		Deps:          deps,
		Store:         store,
		ControllerID:  controllerID,
		OwnerID:       s.supervisorIdentity(),
		RenewInterval: s.controllerRenewInterval,
		ChangeCh:      changeCh,
		CapacityCh:    capacityCh,
		Poll:          &stablePoller{s: s, controllerID: controllerID},
		PollBaseDelay: s.controllerPollBaseDelay,
	})
	loop := &controllerLoop{done: make(chan struct{}), runner: runner}
	s.controllerLoops[controllerID] = loop
	go s.runControllerLoop(controllerID, loop, cancelChange, cancelCapacity)
}

// stopControllerLoop signals the controller's leader loop to exit and waits
// for it to release its lease and finish.
func (s *Supervisor) stopControllerLoop(controllerID string) {
	s.controllerLoopsMu.Lock()
	loop := s.controllerLoops[controllerID]
	delete(s.controllerLoops, controllerID)
	s.controllerLoopsMu.Unlock()
	if loop == nil {
		return
	}
	loop.stop()
	<-loop.done
}

// stopControllerLoops signals every leader loop to exit and waits for them to
// release their leases and finish. It is idempotent.
func (s *Supervisor) stopControllerLoops() {
	s.controllerLoopsMu.Lock()
	loops := s.controllerLoops
	s.controllerLoops = map[string]*controllerLoop{}
	s.loopsStopped = true
	s.controllerLoopsMu.Unlock()
	for _, loop := range loops {
		loop.stop()
	}
	for _, loop := range loops {
		<-loop.done
	}
}

// runControllerLoop waits for the controller's runner to exit (desired
// disabled, stop request, or a lease loss it declines to retry) and performs
// the loop's teardown. The runner releases a still-held lease on exit.
func (s *Supervisor) runControllerLoop(controllerID string, loop *controllerLoop, cancelChange, cancelCapacity func()) {
	// Self-exit cleanup: remove this loop's map entry, but only while the
	// entry still refers to this loop — a concurrent disable (or shutdown)
	// may have already deleted it, or an enable may have replaced it with a
	// fresh loop. Registration order runs this removal before close(done),
	// so a waiter in stopControllerLoop never observes a deleted-but-live
	// window.
	defer func() {
		s.controllerLoopsMu.Lock()
		if s.controllerLoops[controllerID] == loop {
			delete(s.controllerLoops, controllerID)
		}
		s.controllerLoopsMu.Unlock()
	}()
	defer close(loop.done)
	defer cancelCapacity()
	defer cancelChange()

	<-loop.runner.Done()
}

var _ control.WorkflowControllerHandler = (*Supervisor)(nil)

// controllerBarrierStore returns the barrier-recovered controller store, or
// the retained barrier error when recovery failed.
func (s *Supervisor) controllerBarrierStore() (*workflowcontroller.ControllerStore, error) {
	_, store, err := s.workflowBarrierResult()
	if err != nil {
		return nil, err
	}
	return store, nil
}

func (s *Supervisor) WorkflowControllerCreate(raw json.RawMessage) (any, error) {
	var p struct {
		ControllerID string `json:"controller_id"`
		MaxInflight  int    `json:"max_inflight"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("workflow.controller.create params: %w", err)
	}
	if p.ControllerID == "" {
		return nil, errors.New("workflow.controller.create: controller_id is required")
	}
	if p.MaxInflight <= 0 {
		return nil, errors.New("workflow.controller.create: max_inflight must be positive")
	}
	store, err := s.controllerBarrierStore()
	if err != nil {
		return nil, err
	}
	rec, err := store.Create(p.ControllerID, p.MaxInflight)
	if err != nil {
		return nil, err
	}
	return rec, nil
}

func (s *Supervisor) WorkflowControllerEnable(id string) (any, error) {
	store, err := s.controllerBarrierStore()
	if err != nil {
		return nil, err
	}
	// The adapter registry is loaded at enable and at startup and stays
	// immutable while the controller is enabled.
	s.loadWorkflowAdapters()
	// Serialize against disable (and other enables) so the final in-process
	// loop state always matches the last persisted desired state.
	s.workflowControllerMu.Lock()
	defer s.workflowControllerMu.Unlock()
	rec, err := store.SetDesiredState(id, workflowcontroller.DesiredEnabled, "")
	if err != nil {
		return nil, err
	}
	s.startControllerLoop(store, id)
	return rec, nil
}

func (s *Supervisor) WorkflowControllerDisable(id string, raw json.RawMessage) (any, error) {
	var p struct {
		Reason string `json:"reason"`
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, fmt.Errorf("workflow.controller.disable params: %w", err)
		}
	}
	if p.Reason == "" {
		return nil, errors.New("workflow.controller.disable: reason is required")
	}
	store, err := s.controllerBarrierStore()
	if err != nil {
		return nil, err
	}
	// Serialize against enable (and other disables): persist desired=disabled
	// (which durably releases any live lease) before stopping this process's
	// loop, so the final loop state matches the last persisted desired state.
	// Workflow nodes are never touched.
	s.workflowControllerMu.Lock()
	defer s.workflowControllerMu.Unlock()
	rec, err := store.SetDesiredState(id, workflowcontroller.DesiredDisabled, p.Reason)
	if err != nil {
		return nil, err
	}
	s.stopControllerLoop(id)
	return rec, nil
}

func (s *Supervisor) WorkflowControllerStatus(id string) (any, error) {
	store, err := s.controllerBarrierStore()
	if err != nil {
		return nil, err
	}
	rec, ok, err := store.Get(id)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("controller %s: %w", id, workflowcontroller.ErrNotFound)
	}
	if h := s.testHooks.controllerStatusPreNextPoll; h != nil {
		h()
	}
	var nextPollAt any
	var nextPollError string
	if earliest, has, err := store.NextPollTime(id); err == nil && has {
		nextPollAt = earliest
	} else if err != nil {
		// A failed poll-time read is not a failed controller: report the
		// record with a nil next_poll_at and the read error alongside it.
		nextPollError = err.Error()
	}
	status := controllerStatusMap(rec, s.supervisorIdentity(), s.controllerRunnerStatus(id, rec), nextPollAt)
	if nextPollError != "" {
		status["next_poll_error"] = nextPollError
	}
	return status, nil
}

// controllerRunnerStatus returns this process's live runner status for the
// controller when the record's leader is owned by this process; otherwise it
// returns nil.
func (s *Supervisor) controllerRunnerStatus(id string, rec workflowcontroller.ControllerRecord) *workflowcontroller.RunnerStatus {
	if rec.Leader == nil || rec.Leader.OwnerID != s.supervisorIdentity() {
		return nil
	}
	s.controllerLoopsMu.Lock()
	loop := s.controllerLoops[id]
	s.controllerLoopsMu.Unlock()
	if loop == nil {
		return nil
	}
	status := loop.runnerStatus()
	return &status
}

func (s *Supervisor) WorkflowControllerList() (any, error) {
	store, err := s.controllerBarrierStore()
	if err != nil {
		return nil, err
	}
	listed, err := store.List()
	if err != nil {
		return nil, err
	}
	controllers := make([]map[string]any, 0, len(listed.Records))
	for _, rec := range listed.Records {
		controllers = append(controllers, map[string]any{
			"controller_id": rec.ControllerID,
			"desired_state": string(rec.DesiredState),
			"leader":        controllerLeaderMap(rec, s.supervisorIdentity()),
		})
	}
	result := map[string]any{"controllers": controllers}
	if len(listed.Failures) > 0 {
		failures := make([]string, 0, len(listed.Failures))
		for _, failure := range listed.Failures {
			failures = append(failures, failure.Error())
		}
		result["load_failures"] = failures
	}
	return result, nil
}

func (s *Supervisor) WorkflowReady(id string, limit int) (any, error) {
	mgr, _, err := s.workflowBarrierResult()
	if err != nil {
		return nil, err
	}
	candidates, err := mgr.CandidatesForController(id, limit)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"advisory":      true,
		"controller_id": id,
		"candidates":    candidates,
	}, nil
}

// controllerDiagnosticsForWorkflow returns the controllers' recorded
// diagnostics that name workflowID (the runner records start failures under
// workflow/node/activation), sorted for stable output.
func (s *Supervisor) controllerDiagnosticsForWorkflow(workflowID string) []map[string]any {
	store, err := s.controllerBarrierStore()
	if err != nil {
		return nil
	}
	listed, err := store.List()
	if err != nil {
		return nil
	}
	prefix := workflowID + "/"
	var out []map[string]any
	for _, rec := range listed.Records {
		for key, detail := range rec.Diagnostics {
			kind, name, ok := strings.Cut(key, "/")
			if !ok || !strings.HasPrefix(name, prefix) {
				continue
			}
			out = append(out, map[string]any{
				"controller_id": rec.ControllerID,
				"kind":          kind,
				"name":          name,
				"detail":        detail,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i]["name"].(string)+out[i]["kind"].(string) < out[j]["name"].(string)+out[j]["kind"].(string)
	})
	return out
}

// controllerLeaderMap renders a record's lease for RPC results, or nil when
// the controller holds no lease.
func controllerLeaderMap(rec workflowcontroller.ControllerRecord, ownIdentity string) any {
	if rec.Leader == nil {
		return nil
	}
	return map[string]any{
		"lease_id":        rec.Leader.LeaseID,
		"owner_id":        rec.Leader.OwnerID,
		"owner_epoch":     rec.Leader.OwnerEpoch,
		"acquired_at":     rec.Leader.AcquiredAt,
		"renewed_at":      rec.Leader.RenewedAt,
		"expires_at":      rec.Leader.ExpiresAt,
		"is_this_process": rec.Leader.OwnerID == ownIdentity,
	}
}

// controllerStatusMap renders the controller status RPC result. When the
// record's leader is owned by this process and this process has a live
// runner for the controller, the reconciliation fields come from the
// runner's status; otherwise they stay nil/0.
func controllerStatusMap(rec workflowcontroller.ControllerRecord, ownIdentity string, runner *workflowcontroller.RunnerStatus, nextPollAt any) map[string]any {
	var lastReconcile any
	var dispatchBackoffUntil any
	var retryBackoffUntil any
	var lastOutcome any
	inflight := 0
	var capacityBlocked any
	var diagnostics any
	if len(rec.Diagnostics) > 0 {
		diagnostics = rec.Diagnostics
	}
	if runner != nil {
		if !runner.LastReconcile.IsZero() {
			lastReconcile = runner.LastReconcile
		}
		if !runner.DispatchBackoffUntil.IsZero() {
			dispatchBackoffUntil = runner.DispatchBackoffUntil
		}
		if !runner.RetryBackoffUntil.IsZero() {
			retryBackoffUntil = runner.RetryBackoffUntil
		}
		if runner.LastOutcome != "" {
			lastOutcome = runner.LastOutcome
		}
		inflight = runner.Inflight
		if runner.CapacityBlocked != "" {
			capacityBlocked = map[string]any{
				"source": runner.CapacityBlocked,
				"detail": runner.CapacityDetail,
			}
		}
	}
	return map[string]any{
		"controller_id":          rec.ControllerID,
		"desired_state":          string(rec.DesiredState),
		"max_inflight":           rec.MaxInflight,
		"revision":               rec.Revision,
		"owner_epoch":            rec.OwnerEpoch,
		"leader":                 controllerLeaderMap(rec, ownIdentity),
		"last_reconcile":         lastReconcile,
		"last_outcome":           lastOutcome,
		"inflight":               inflight,
		"capacity_blocked":       capacityBlocked,
		"dispatch_backoff_until": dispatchBackoffUntil,
		"retry_backoff_until":    retryBackoffUntil,
		"diagnostics":            diagnostics,
		"next_poll_at":           nextPollAt,
	}
}

// lazyWorkflowHandler forwards workflow.* methods to the supervisor's
// lazily-constructed workflow manager so the manager is only built when a
// workflow command is first issued.
type lazyWorkflowHandler struct{ s *Supervisor }

// directRunExecutor returns the Executor that dispatches a workflow run action
// to a real stable direct run, threading workflow identity through the run and
// recording attempt termination on every terminal path.
func (s *Supervisor) directRunExecutor() workflow.Executor {
	return &directRunExecutor{sup: s}
}

type directRunExecutor struct{ sup *Supervisor }

// Replacement path: when a lease expires (live detector or restart
// recovery), the activation is durably left lease_expired with no lease and
// is re-claimable; a replacement claim + start through the manager
// dispatches a new attempt to the same executor, and the kernel appends it
// to the SAME activation (prior attempts preserved). Executors are
// attempt-agnostic, so the replacement attempt is dispatchable with no
// executor change.
//
// Lease liveness: every executor starts one heartbeat goroutine per attempt
// just before spawning its runtime (see startLeaseHeartbeat). The heartbeat
// renews the attempt's lease every TTL/3 via
// workflowManager().Heartbeat(workflowID, nodeID, activationID, leaseID,
// ec.OwnerToken) and stops when the runtime reaches a terminal state (via the
// workflowTerminator callback the runtime carries from construction), when
// the spawn fails, when the lease is no longer held, or on supervisor
// shutdown — it never outlives the runtime.

// workingDir resolves the directory the supervisor works in: the configured
// one when set, otherwise the process working directory. The display label and
// a workflow attempt's default spawn directory both read it, so the two cannot
// answer the same question differently.
func (s *Supervisor) workingDir() (string, error) {
	if s.config.WorkingDir != "" {
		return s.config.WorkingDir, nil
	}
	return os.Getwd()
}

// attemptSpawnDir resolves the spawn directory for one workflow attempt:
// the dispatch-resolved working directory when the template declares one,
// else the supervisor's own working directory (the pre-existing behavior for
// templates without a working_directory declaration). A declared directory
// must exist at dispatch time — the resolved value comes from immutable
// instance params, but the directory itself may be created after
// instantiation.
func (s *Supervisor) attemptSpawnDir(ec workflow.ExecutorContext) (string, error) {
	if ec.WorkingDirectory == "" {
		if cwd, err := s.workingDir(); err == nil {
			return cwd, nil
		}
		return ".", nil
	}
	if err := workflow.CheckWorkingDirectory(ec.WorkingDirectory); err != nil {
		return "", err
	}
	return ec.WorkingDirectory, nil
}

func (e *directRunExecutor) Dispatch(ctx context.Context, ec workflow.ExecutorContext) error {
	params := SpawnParams{
		WorkflowID:   string(ec.WorkflowID),
		NodeID:       string(ec.NodeID),
		ActivationID: string(ec.ActivationID),
		AttemptID:    string(ec.AttemptID),
		Dir:          ".",
	}
	if ec.Selection != nil {
		params.Agent = ec.Selection.Agent
		params.Model = ec.Selection.Model
		params.Backend = ec.Selection.Backend
		params.Thinking = ec.Selection.Thinking
		params.AutoApprove = ec.Selection.AutoApprove
		params.PersistSessions = ec.Selection.PersistSessions
		params.Messaging = ec.Selection.Messaging
		params.PermissionDecider = ec.Selection.PermissionDecider
		params.PermissionModelDecider = ec.Selection.PermissionModelDecider
	}
	if ec.Action.Run != nil {
		params.Prompt = ec.Action.Run.Prompt
		params.PromptFile = ec.Action.Run.PromptFile
		params.Timeout = ec.Action.Run.Timeout
	}
	params.LaunchWrapper = ec.LaunchWrapper
	dir, err := e.sup.attemptSpawnDir(ec)
	if err != nil {
		// Pre-start failure: the attempt was already started durably by the
		// manager; record termination before returning so the attempt is
		// never left dangling.
		_ = e.sup.workflowManager().RecordAttemptTerminated(
			ec.WorkflowID, ec.NodeID, ec.ActivationID, ec.AttemptID, ec.LeaseID, workflow.AttemptFailed)
		return err
	}
	params.Dir = dir

	hb := e.sup.startLeaseHeartbeat(ec)
	params.workflowTerminate = e.sup.workflowTerminator(ec, hb)
	result, err := e.sup.spawnForAttempt(params, ec.Admission)
	if err != nil {
		// Provider-start (or any synchronous spawn) error: the attempt was
		// already started durably by the manager; record termination before
		// returning so the attempt is never left dangling.
		hb.StopAndWait()
		e.sup.recordAttemptStartFailure(ec, err)
		return err
	}
	if e.sup.testHooks.afterAttemptSpawn != nil {
		e.sup.testHooks.afterAttemptSpawn(result.RuntimeID)
	}
	return nil
}

// loopExecutor returns the Executor that dispatches a workflow loop action to
// a real stable loop child, threading workflow identity through the spawn and
// recording attempt termination on every terminal path.
func (s *Supervisor) loopExecutor() workflow.Executor {
	return &loopExecutor{sup: s}
}

type loopExecutor struct{ sup *Supervisor }

func (e *loopExecutor) Dispatch(ctx context.Context, ec workflow.ExecutorContext) error {
	params := SpawnParams{
		WorkflowID:   string(ec.WorkflowID),
		NodeID:       string(ec.NodeID),
		ActivationID: string(ec.ActivationID),
		AttemptID:    string(ec.AttemptID),
		Dir:          ".",
	}
	if ec.Selection != nil {
		params.Agent = ec.Selection.Agent
		params.Model = ec.Selection.Model
		params.Backend = ec.Selection.Backend
		params.Thinking = ec.Selection.Thinking
		params.AutoApprove = ec.Selection.AutoApprove
		params.PersistSessions = ec.Selection.PersistSessions
		params.Messaging = ec.Selection.Messaging
		params.PermissionDecider = ec.Selection.PermissionDecider
		params.PermissionModelDecider = ec.Selection.PermissionModelDecider
	}
	if ec.Action.Loop != nil {
		params.LoopFile = ec.Action.Loop.LoopFile
		params.Timeout = ec.Action.Loop.Timeout
	}
	params.LaunchWrapper = ec.LaunchWrapper
	dir, err := e.sup.attemptSpawnDir(ec)
	if err != nil {
		// Pre-start failure: the attempt was already started durably by the
		// manager; record termination before returning so the attempt is
		// never left dangling.
		kind, label := workflowMarkerForKind(ec.Action.Kind)
		_ = e.sup.workflowManager().RecordAttemptTerminated(
			ec.WorkflowID, ec.NodeID, ec.ActivationID, ec.AttemptID, ec.LeaseID, workflow.AttemptFailed, kind, label)
		return err
	}
	params.Dir = dir

	hb := e.sup.startLeaseHeartbeat(ec)
	params.workflowTerminate = e.sup.workflowTerminator(ec, hb)
	result, err := e.sup.spawnForAttempt(params, ec.Admission)
	if err != nil {
		// Provider-start (or any synchronous spawn) error: the attempt was
		// already started durably by the manager; record termination before
		// returning so the attempt is never left dangling.
		hb.StopAndWait()
		kind, label := workflowMarkerForKind(ec.Action.Kind)
		e.sup.recordAttemptStartFailure(ec, err, kind, label)
		return err
	}
	if e.sup.testHooks.afterAttemptSpawn != nil {
		e.sup.testHooks.afterAttemptSpawn(result.RuntimeID)
	}
	return nil
}

// teamExecutor returns the Executor that dispatches a workflow team action to
// a real stable team child, threading workflow identity through the spawn and
// recording attempt termination on every terminal path.
func (s *Supervisor) teamExecutor() workflow.Executor {
	return &teamExecutor{sup: s}
}

type teamExecutor struct{ sup *Supervisor }

func (e *teamExecutor) Dispatch(ctx context.Context, ec workflow.ExecutorContext) error {
	params := SpawnParams{
		WorkflowID:   string(ec.WorkflowID),
		NodeID:       string(ec.NodeID),
		ActivationID: string(ec.ActivationID),
		AttemptID:    string(ec.AttemptID),
		Dir:          ".",
	}
	if ec.Selection != nil {
		params.Agent = ec.Selection.Agent
		params.Model = ec.Selection.Model
		params.Backend = ec.Selection.Backend
		params.Thinking = ec.Selection.Thinking
		params.AutoApprove = ec.Selection.AutoApprove
		params.PersistSessions = ec.Selection.PersistSessions
		params.Messaging = ec.Selection.Messaging
		params.PermissionDecider = ec.Selection.PermissionDecider
		params.PermissionModelDecider = ec.Selection.PermissionModelDecider
	}
	if ec.Action.Team != nil {
		params.TeamFile = ec.Action.Team.TeamFile
		params.Timeout = ec.Action.Team.Timeout
	}
	params.LaunchWrapper = ec.LaunchWrapper
	dir, err := e.sup.attemptSpawnDir(ec)
	if err != nil {
		// Pre-start failure: the attempt was already started durably by the
		// manager; record termination before returning so the attempt is
		// never left dangling.
		kind, label := workflowMarkerForKind(ec.Action.Kind)
		_ = e.sup.workflowManager().RecordAttemptTerminated(
			ec.WorkflowID, ec.NodeID, ec.ActivationID, ec.AttemptID, ec.LeaseID, workflow.AttemptFailed, kind, label)
		return err
	}
	params.Dir = dir

	hb := e.sup.startLeaseHeartbeat(ec)
	params.workflowTerminate = e.sup.workflowTerminator(ec, hb)
	result, err := e.sup.spawnForAttempt(params, ec.Admission)
	if err != nil {
		// Provider-start (or any synchronous spawn) error: the attempt was
		// already started durably by the manager; record termination before
		// returning so the attempt is never left dangling.
		hb.StopAndWait()
		kind, label := workflowMarkerForKind(ec.Action.Kind)
		e.sup.recordAttemptStartFailure(ec, err, kind, label)
		return err
	}
	if e.sup.testHooks.afterAttemptSpawn != nil {
		e.sup.testHooks.afterAttemptSpawn(result.RuntimeID)
	}
	return nil
}

// spawnForAttempt starts one workflow attempt's runtime. When the executor
// context carries a stable admission reservation, the start consumes it
// instead of reserving admission a second time; manual and legacy starts
// self-reserve through the ordinary spawn path.
func (s *Supervisor) spawnForAttempt(params SpawnParams, admission workflow.AdmissionHandle) (SpawnResult, error) {
	params.attemptStart = true
	if res, ok := admission.(*admissionReservation); ok {
		return s.spawnReserved(params, res)
	}
	return s.spawn(params)
}

// dispatchCanceledMarkerKind and dispatchCanceledMarkerLabel are the
// attempt-level marker evidence for a workflow attempt whose provider never
// ran because the workflow was canceled before the attempt started. The
// dispatch boundary (its own context cancellation) and the refusal reads both
// stamp this one pair, so the paths record the same fact.
const (
	dispatchCanceledMarkerKind  = "dispatch"
	dispatchCanceledMarkerLabel = "dispatch_canceled"
)

// errAttemptWorkflowCanceled reports that the attempt's workflow instance was
// canceled before the attempt's provider was created. The refusal reads run
// outside the registration section, so a cancel caught by the post-publication
// re-read has a registered child, which the refusal rolls back through the
// deferred spawn cleanup.
var errAttemptWorkflowCanceled = errors.New("workflow instance canceled before the attempt started")

// isAttemptStartRefusal reports whether a runtime-start error is the
// workflow-canceled refusal — the predicate both the
// dispatch outcome mapping and the termination-fact marker override key on.
func isAttemptStartRefusal(startErr error) bool {
	return errors.Is(startErr, errAttemptWorkflowCanceled)
}

// attemptStartFailureMarker returns the marker evidence for a pre-start
// attempt termination: the dispatch-level cancellation marker when the
// refusal read won the race against the cancel commit, otherwise the
// action-level marker the executor declares. It is shared by every workflow
// executor's start failure path, so a wrapped refusal error must still match
// here.
func attemptStartFailureMarker(startErr error, marker ...string) []string {
	if isAttemptStartRefusal(startErr) {
		return []string{dispatchCanceledMarkerKind, dispatchCanceledMarkerLabel}
	}
	return marker
}

// attemptStartRefusal reports why a workflow attempt must not start its
// provider, or nil when the start can proceed. spawnReserved reads it twice
// with no supervisor lock held — before the registration critical section and
// again after the child is published — so the durable status bounds the start
// without durable I/O under controlMu. The gap between the second read and
// provider creation is covered by the cancel surface's own runtime snapshot:
// a same-process cancel that commits after the second read finds the published
// child and stops it (cancels from other supervisors sharing the root stop
// only their own runtimes). It is fail-closed: an instance whose status cannot
// be read is not treated as dispatchable, because unknown ownership must not
// be assumed safe.
func attemptStartRefusal(mgr *workflow.Manager, workflowID string) error {
	status, err := mgr.InstanceStatus(workflowID)
	if err != nil {
		return fmt.Errorf("read workflow %s status before attempt start: %w", workflowID, err)
	}
	if status == workflow.WorkflowCanceled {
		return fmt.Errorf("%w: %s", errAttemptWorkflowCanceled, workflowID)
	}
	return nil
}

// recordAttemptStartFailure records the terminal pre-start fact of an attempt
// whose runtime never started. When the abort came from a cancel that won the
// registration race, the fact carries the same dispatch-level cancellation
// marker the dispatch boundary records, so the attempt is not reported as a
// provider failure.
func (s *Supervisor) recordAttemptStartFailure(ec workflow.ExecutorContext, startErr error, marker ...string) {
	_ = s.workflowManager().RecordAttemptTerminated(
		ec.WorkflowID, ec.NodeID, ec.ActivationID, ec.AttemptID, ec.LeaseID, workflow.AttemptFailed,
		attemptStartFailureMarker(startErr, marker...)...)
}

// workflowMarkerForKind returns the action-level marker evidence recorded on
// a workflow attempt at termination. Direct runs (run) have no marker. Loop
// and team record the action-declared constant as MarkerKind because the
// aggregate child RunResult does not expose the terminal marker
// directive/label (looprunner/teamrunner keep those internal) — this is the
// decision-2 documented fallback; the parsed exit/abort/continue marker
// remains action-local and is never a kernel command.
func workflowMarkerForKind(kind workflow.ActionKind) (string, string) {
	switch kind {
	case workflow.ActionLoop:
		return "loop", ""
	case workflow.ActionTeam:
		return "team", ""
	}
	return "", ""
}

// stashWorkflowTerminalMarker records the terminal marker label a loop or
// team child observed on its exit, so the attempt's termination path can
// select a declared outcome from it. Only the exit directive is terminal.
func (child *childRuntime) stashWorkflowTerminalMarker(directive, label string) {
	if directive != "exit" || label == "" {
		return
	}
	child.mu.Lock()
	child.workflowMarkerLabel = label
	child.mu.Unlock()
}

// terminalMarkerLabel returns the stashed terminal marker label, if any.
func (child *childRuntime) terminalMarkerLabel() string {
	child.mu.Lock()
	defer child.mu.Unlock()
	return child.workflowMarkerLabel
}

// maxAttemptErrorText bounds the provider error excerpt a workflow attempt
// records, so a verbose provider dump cannot flood the durable event log.
const maxAttemptErrorText = 512

// workflowTerminator returns the termination callback a workflow attempt's
// runtime carries from construction. It runs finishWorkflowAttempt: on a
// successful auto-provider exit the lease heartbeat keeps running through the
// terminal fact and the supervisor's completion, so the lease cannot expire in
// between; on every other path it stops the heartbeat before recording the
// terminal fact.
func (s *Supervisor) workflowTerminator(ec workflow.ExecutorContext, hb *leaseHeartbeat) func(*childRuntime, workflow.AttemptStatus, string, string) {
	return func(child *childRuntime, status workflow.AttemptStatus, stopReason, errorText string) {
		s.finishWorkflowAttempt(ec, hb, status, stopReason, errorText, child)
	}
}

// recordWorkflowTermination records the terminal workflow attempt fact for a
// direct-run child before its runtime state is cleaned up. No-op when the
// child is not part of a workflow run.
func (s *Supervisor) recordWorkflowTermination(child *childRuntime, panicked bool, ctx context.Context) {
	child.mu.Lock()
	cb := child.onWorkflowTerminate
	workflowID := child.workflowID
	exitCode := child.exitCode
	stopReason := child.lastStopReason
	errorText := child.lastErrorText
	child.mu.Unlock()
	if workflowID == "" || cb == nil {
		return
	}
	status := workflow.AttemptFailed
	switch {
	case panicked:
		status = workflow.AttemptPanicked
	case exitCode == 124:
		status = workflow.AttemptTimedOut
	case ctx.Err() != nil || exitCode == 130:
		status = workflow.AttemptCanceled
	case exitCode == 0:
		status = workflow.AttemptSucceeded
	}
	if stopReason == "" && exitCode != 0 {
		// A child that died before any session.end carries its reason in the
		// exit-code map. A zero exit (a panic path) names no stop reason: an
		// AttemptPanicked fact must not read as end_turn.
		stopReason = runtime.StopReasonForExitCode(exitCode)
	}
	cb(status, stopReason, errorText)
}

func (h lazyWorkflowHandler) WorkflowCreate(p json.RawMessage) (any, error) {
	return h.s.workflowManager().WorkflowCreate(p)
}
func (h lazyWorkflowHandler) WorkflowInstantiate(p json.RawMessage) (any, error) {
	return h.s.workflowManager().WorkflowInstantiate(p)
}
func (h lazyWorkflowHandler) WorkflowStatus(id string) (any, error) {
	return h.s.workflowManager().WorkflowStatus(id)
}
func (h lazyWorkflowHandler) WorkflowWait(id string, d time.Duration) (any, error) {
	return h.s.workflowManager().WorkflowWait(id, d)
}
func (h lazyWorkflowHandler) WorkflowInspect(id string) (any, error) {
	result, err := h.s.workflowManager().WorkflowInspect(id)
	if err != nil {
		return nil, err
	}
	// Surface the controllers' diagnostics that name this workflow, so a
	// start failure's cause is readable on the workflow it blocks.
	if diags := h.s.controllerDiagnosticsForWorkflow(id); len(diags) > 0 {
		if m, ok := result.(map[string]any); ok {
			m["controller_diagnostics"] = diags
		}
	}
	return result, nil
}
func (h lazyWorkflowHandler) WorkflowEvents(id string, afterSeq int64, limit int) (any, error) {
	return h.s.workflowManager().WorkflowEvents(id, afterSeq, limit)
}

// WorkflowCancel cancels a workflow instance through the kernel and then
// cancels every in-flight attempt runtime this supervisor still owns for that
// instance. The durable cancel lands first: a runtime killed afterwards
// records its late attempt_terminated fact harmlessly on the already-canceled
// instance (the reducer records the attempt fact and skips lease/retry work).
func (h lazyWorkflowHandler) WorkflowCancel(id string, p json.RawMessage) (any, error) {
	result, err := h.s.workflowManager().WorkflowCancel(id, p)
	if err != nil {
		return nil, err
	}
	if m, ok := result.(map[string]any); ok {
		m["canceled_runtimes"] = h.s.cancelWorkflowRuntimes(id)
		result = m
	}
	return result, nil
}
func (h lazyWorkflowHandler) WorkflowCommand(id string, p json.RawMessage) (any, error) {
	return h.s.workflowManager().WorkflowCommand(id, p)
}
