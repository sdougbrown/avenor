package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/sdougbrown/avenor/internal/backendlaunch"
	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

// Provider is the interface that all ACP runtime backends must implement.
type Provider interface {
	Start(ctx context.Context, opts StartOptions) (Session, error)
	Resume(ctx context.Context, sessionID string) (Session, error)
	Prompt(ctx context.Context, sessionID string, prompt string) error
	Cancel(ctx context.Context, sessionID string) error
	Events(ctx context.Context, sessionID string) (<-chan events.Event, error)
	AnswerPermission(ctx context.Context, sessionID string, requestID string, response PermissionResponse) error
	Capabilities(ctx context.Context) (Capabilities, error)
}

// ErrSteerUnsupported reports that a backend cannot inject a prompt into an
// active turn. Callers can use follow-up or interrupt instead.
var ErrSteerUnsupported = errors.New("this backend does not support steering an active turn; use follow-up or interrupt")

// Steerer is implemented by providers that can deliver a prompt into the
// session's active turn without waiting for that turn to end. The message is
// delivered before the backend's next model call.
type Steerer interface {
	Steer(ctx context.Context, sessionID string, prompt string) error
}

// UnpromptedRuns identifies providers that can start runs without a prompt.
//
// A provider that reports true accepts the contract the supervisor's idle
// watcher relies on, and both halves are load-bearing:
//
//   - Events closes the returned channel once the context is cancelled and the
//     subscription is gone. The supervisor joins on that close to keep at most
//     one subscriber per child, and it drains the attempt's channel the same
//     way before the watcher subscribes; a channel that never closes wedges the
//     run goroutine instead of failing.
//   - Events survives a consumer that is draining after cancellation: events
//     published during the handover reach one of the two subscribers, and a
//     permission request is not lost in the gap.
//
// A backend that cannot promise both must not report it.
type UnpromptedRuns interface {
	WakesUnprompted() bool
}

// WarmMessageAdmission is the optional guard for providers that inject broker
// messages at turn boundaries. A warm resume must not overtake queued or
// in-flight messages for the session.
type WarmMessageAdmission interface {
	// LockWarmMessageAdmission returns an unlock on success. On refusal the
	// guard is not held.
	LockWarmMessageAdmission(sessionID string) (func(), bool)
}

// DenialRecovery is the optional capability for a backend that hands a denied
// or aborted tool call to the model as an ordinary tool result and lets the run
// continue. The run loop reads it before reclassifying a clean end_turn that
// followed one of those calls as ToolDeniedStopReason: for such a backend the
// model recovered, so the turn completed. A provider that does not implement it
// keeps the reclassification.
type DenialRecovery interface {
	RecoveredDenialIsCompletion() bool
}

// Placement is the metadata a delegated spawn tool may advertise.
// The supervisor retains the corresponding argv.
type Placement struct {
	ID          string
	Description string
}

// StartOptions holds options for starting a new session.
type StartOptions struct {
	Agent        string
	Label        string
	Dir          string
	ServerURL    string
	Model        string
	AgentProfile string
	Thinking     string
	// PersistSessions opts this run into a persisted session store where the
	// backend supports it (pi launches with a session directory instead of
	// --no-session, which enables post-hoc transcripts and cross-process
	// resume). Nil inherits the AVENOR_PI_SESSIONS environment; true and
	// false force the choice for this run regardless of the environment.
	PersistSessions *bool
	// Messaging is the requested poo messaging choice; MessagingOn is its resolved value.
	Messaging   *bool
	MessagingOn bool
	// Delegation gives a poo child its own delegation tools on the supervisor
	// named by ControlSocket. It is meaningful only with MessagingOn: the child
	// needs the inbox feed those tools belong alongside.
	Delegation bool
	// ControlSocket is the supervisor socket the child's own delegation tools
	// address. The supervisor that spawns the child sets it; a backend never
	// invents one.
	ControlSocket string
	// Placements are the operator-configured choices for child launches.
	Placements []Placement
	// ClaudeMCPWait holds the first prompt of a claude session until this long
	// after launch, so MCP servers Claude Code connects in the background are
	// available to the first turn. Zero sends the prompt as soon as the
	// terminal is ready.
	ClaudeMCPWait time.Duration
	// LaunchWrapper is an opaque argv prefix placed in front of the backend
	// process command at launch. Avenor does not interpret it; empty means
	// the backend is launched unwrapped. Probes and helper processes are
	// never wrapped.
	LaunchWrapper []string
	// Launch is the executable identity a backend resolved from its roster
	// entry (or from the backend's default) before this provider existed. It
	// is zero for backends that start no configured binary.
	Launch      backendlaunch.Spec
	RuntimeID   string         // supervisor-assigned runtime ID (rt_N), for parent-child routing
	Broker      *broker.Broker // optional shared broker instance; backends may create their own if nil
	BrokerToken string         // broker token for RuntimeID, so the child can poll/reply as itself
	// Provenance is the informational launch identity exported to the child
	// process. It never carries broker routing or credential meaning.
	Provenance *LaunchProvenance
}

// Session represents an active ACP session.
type Session struct {
	SessionID string
	Backend   string
	Dir       string
	PID       int // Consumed by longe halt (SIGTERM); set by opencode-acp backend. 0 otherwise.
	// MessagingOn reports the backend's effective messaging choice when non-nil.
	MessagingOn *bool
	// MessagingWarning is the one-shot reason messaging was turned off.
	MessagingWarning string
}

// MaxPermissionMessageBytes is the maximum allowed size for a write-in
// permission message. Messages are validated as UTF-8 and must not exceed
// this bound.
const MaxPermissionMessageBytes = 64 << 10 // 64 KiB

// ValidatePermissionMessage checks that a message is valid UTF-8 and within
// the size bound. Returns nil for an empty message (ordinary options).
func ValidatePermissionMessage(msg string) error {
	if len(msg) == 0 {
		return nil
	}
	if len(msg) > MaxPermissionMessageBytes {
		return fmt.Errorf("permission message exceeds %d bytes", MaxPermissionMessageBytes)
	}
	if !utf8.ValidString(msg) {
		return fmt.Errorf("permission message is not valid UTF-8")
	}
	return nil
}

// DecodePermissionMessageJSON decodes a JSON string without accepting the
// replacement behavior encoding/json applies to malformed UTF-8 or unpaired
// UTF-16 surrogate escapes.
func DecodePermissionMessageJSON(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	if !utf8.Valid(raw) || !validJSONSurrogatePairs(raw) {
		return "", fmt.Errorf("permission message is not valid UTF-8")
	}
	var message string
	if err := json.Unmarshal(raw, &message); err != nil {
		return "", fmt.Errorf("permission message is not a JSON string")
	}
	if err := ValidatePermissionMessage(message); err != nil {
		return "", err
	}
	return message, nil
}

func validJSONSurrogatePairs(raw []byte) bool {
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if i >= len(raw) {
			return false
		}
		if raw[i] != 'u' {
			continue
		}
		value, ok := jsonHexWord(raw, i+1)
		if !ok {
			return false
		}
		i += 4
		switch {
		case value >= 0xD800 && value <= 0xDBFF:
			if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
				return false
			}
			low, ok := jsonHexWord(raw, i+3)
			if !ok || low < 0xDC00 || low > 0xDFFF {
				return false
			}
			i += 6
		case value >= 0xDC00 && value <= 0xDFFF:
			return false
		}
	}
	return true
}

func jsonHexWord(raw []byte, offset int) (uint16, bool) {
	if offset < 0 || offset+4 > len(raw) {
		return 0, false
	}
	var value uint16
	for _, char := range raw[offset : offset+4] {
		value <<= 4
		switch {
		case char >= '0' && char <= '9':
			value |= uint16(char - '0')
		case char >= 'a' && char <= 'f':
			value |= uint16(char-'a') + 10
		case char >= 'A' && char <= 'F':
			value |= uint16(char-'A') + 10
		default:
			return 0, false
		}
	}
	return value, true
}

// PermissionResponse is the response to a permission request.
type PermissionResponse struct {
	Allow    bool
	OptionID string
	Message  string
}

// AgentResult holds the result of a completed agent session.
type AgentResult struct {
	SessionID   string   `json:"session_id"`
	StopReason  string   `json:"stop_reason"`
	ExitCode    int      `json:"exit_code"`
	OutputFiles []string `json:"output_files,omitempty"`
}

// Capabilities describes what a runtime backend supports.
type Capabilities struct {
	Backend             string
	Permissions         bool
	Resume              bool
	ExternalServerURL   bool
	SubprocessDiscovery bool
	ModelSelection      bool
}

// MergeStartOptions returns a new StartOptions with non-zero fields from
// override applied over base. Use this to combine provider-scoped defaults
// with per-start overrides. Provenance follows a pointer rule instead: a nil
// override keeps base's identity, and any non-nil override, including an
// empty one, replaces it whole.
func MergeStartOptions(base, override StartOptions) StartOptions {
	merged := base
	if override.Agent != "" {
		merged.Agent = override.Agent
	}
	if override.Label != "" {
		merged.Label = override.Label
	}
	if override.Dir != "" {
		merged.Dir = override.Dir
	}
	if override.ServerURL != "" {
		merged.ServerURL = override.ServerURL
	}
	if override.Model != "" {
		merged.Model = override.Model
	}
	if override.AgentProfile != "" {
		merged.AgentProfile = override.AgentProfile
	}
	if override.Thinking != "" {
		merged.Thinking = override.Thinking
	}
	if override.PersistSessions != nil {
		merged.PersistSessions = override.PersistSessions
	}
	if override.Messaging != nil || override.MessagingOn {
		merged.Messaging = override.Messaging
		merged.MessagingOn = override.MessagingOn
	}
	if override.Delegation {
		merged.Delegation = true
	}
	if override.ControlSocket != "" {
		merged.ControlSocket = override.ControlSocket
	}
	if override.Placements != nil {
		merged.Placements = override.Placements
	}
	if override.ClaudeMCPWait != 0 {
		merged.ClaudeMCPWait = override.ClaudeMCPWait
	}
	if len(override.LaunchWrapper) > 0 {
		merged.LaunchWrapper = override.LaunchWrapper
	}
	if !override.Launch.IsZero() {
		merged.Launch = override.Launch
	}
	if override.RuntimeID != "" {
		merged.RuntimeID = override.RuntimeID
	}
	if override.Broker != nil {
		merged.Broker = override.Broker
	}
	if override.BrokerToken != "" {
		merged.BrokerToken = override.BrokerToken
	}
	// An explicit provenance replaces the whole previous identity so cleared
	// phase, iteration or label never survive a merge. The stored value is a
	// snapshot: later mutation of the caller's identity cannot reach it.
	if override.Provenance != nil {
		merged.Provenance = snapshotProvenance(override.Provenance)
	} else {
		merged.Provenance = snapshotProvenance(base.Provenance)
	}
	return merged
}

func snapshotProvenance(p *LaunchProvenance) *LaunchProvenance {
	if p == nil {
		return nil
	}
	snapshot := *p
	if p.Iteration != nil {
		iteration := *p.Iteration
		snapshot.Iteration = &iteration
	}
	return &snapshot
}
