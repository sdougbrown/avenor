package runtime

import (
	"strconv"
	"strings"

	"github.com/sdougbrown/avenor/internal/token"
)

// Environment variables that describe the launch a harness child belongs to.
// They are informational: a child may forge them and nothing authorizes on
// them.
const (
	EnvRuntimeID   = "AVENOR_RUNTIME_ID"
	EnvExecutionID = "AVENOR_EXECUTION_ID"
	EnvKind        = "AVENOR_KIND"
	EnvPhase       = "AVENOR_PHASE"
	EnvIteration   = "AVENOR_ITERATION"
	EnvLabel       = "AVENOR_LABEL"
	EnvAttempt     = "AVENOR_ATTEMPT"

	// envParentRunID is superseded by EnvExecutionID. It is never emitted and
	// only scrubbed so inherited values from older harness versions go away.
	envParentRunID = "AVENOR_PARENT_RUN_ID"

	// Test-only switches. They are never emitted and are scrubbed at every
	// strip point so a child cannot inherit them.
	EnvTestHooks             = "AVENOR_TEST_HOOKS"
	EnvTestOwnerPublishDelay = "AVENOR_TEST_OWNER_PUBLISH_DELAY"

	// A host session names its Avenor attachment with these: an optional
	// supervisor socket and the native conversation it serves. A child is not
	// that conversation, so it must not inherit them. Its own tools carry the
	// coordinates they use in argv, and its messaging identity comes from the
	// broker credentials its launch provisions.
	EnvControlSocket = "AVENOR_SOCKET"
	EnvBindHost      = "AVENOR_BIND_HOST"
	EnvBindSession   = "AVENOR_BIND_SESSION"
)

var identityEnvNames = []string{
	EnvRuntimeID,
	EnvExecutionID,
	EnvKind,
	EnvPhase,
	EnvIteration,
	EnvLabel,
	EnvAttempt,
	envParentRunID,
}

// brokerEnvNames lists the test-only switches and the broker's parent-link and
// advertised-address configuration and credentials. No agent ever receives
// them; the supervisor launcher forwards a chosen few to a supervisor it starts.
// The credentials grant broker access, a lone parent URL makes nested
// supervisor startup fail, and an inherited advertised URL would make a nested
// supervisor's broker claim its ancestor's public address, which routes relays
// into the wrong branch.
var brokerEnvNames = []string{
	EnvTestHooks,
	EnvTestOwnerPublishDelay,
	token.EnvBrokerParentToken,
	token.EnvBrokerParentURL,
	token.EnvBrokerAdvertiseURL,
	token.EnvBrokerOperatorToken,
	token.EnvBrokerObserverToken,
}

// BrokerEnvNames returns the test-only switches and the broker's parent-link
// and advertised-address configuration names. A strip point that assembles a
// child environment by hand builds its strip list from this instead of
// re-enumerating the names.
func BrokerEnvNames() []string {
	return append([]string(nil), brokerEnvNames...)
}

// Poo provisioning variables identify manifests created for a particular launch,
// and declare which names its model-invoked tools must not see.
const (
	EnvPooFeedsPath       = "POO_FEEDS_PATH"
	EnvPooCLIRegistryPath = "POO_CLI_REGISTRY_PATH"
	EnvPooCredentialEnv   = "POO_CREDENTIAL_ENV"
	// EnvPooObserveSocket names the local observe socket a feed manifest
	// asked poo for. A child must not inherit its parent conversation's socket.
	EnvPooObserveSocket = "POO_OBSERVE_SOCKET"
)

// scrubbedEnvNames excludes launch identity, the broker and test names, the
// retired label spelling, and the avenor peer credential vocabulary from
// children. An inherited peer credential makes the child join the broker as a
// run another live session already holds, so it is stripped here rather than by
// each backend: a launcher that forgets an extra call still cannot hand it down.
// Poo's provisioning variables are also stripped: an operator's or parent
// session's manifests must not reach children, which need their own paths when
// provisioned instead of an inherited set.
var scrubbedEnvNames = append(
	append(append([]string(nil), identityEnvNames...), brokerEnvNames...),
	append([]string{envRetiredPeerName, EnvPooFeedsPath, EnvPooCLIRegistryPath, EnvPooCredentialEnv, EnvPooObserveSocket, EnvControlSocket, EnvBindHost, EnvBindSession}, peerEnvNames...)...,
)

var identityEnvKeys = func() map[string]struct{} {
	keys := make(map[string]struct{}, len(scrubbedEnvNames))
	for _, name := range scrubbedEnvNames {
		keys[name] = struct{}{}
	}
	return keys
}()

// ScrubbedEnvNames returns every environment name a child must not inherit:
// launch identity, the test-only switches, the parent-link URL and credential,
// the broker's advertised address, the retired label spelling, and the avenor
// peer credentials and poo provisioning paths. A shell launcher that assembles
// its child's environment by hand unsets these instead of calling
// ScrubIdentityEnv. A launch that provisions credentials or paths appends them
// after this scrub, never through it.
func ScrubbedEnvNames() []string {
	return append([]string(nil), scrubbedEnvNames...)
}

// IsScrubbedEnvName reports whether name is one a child must not inherit.
// Callers pass a name, not a NAME=VALUE entry.
func IsScrubbedEnvName(name string) bool {
	_, ok := identityEnvKeys[name]
	return ok
}

// Launch kinds reported in LaunchProvenance.Kind.
const (
	LaunchKindRun  = "run"
	LaunchKindTeam = "team"
	LaunchKindLoop = "loop"
)

// LaunchProvenance is the informational identity of one harness launch. It is
// separate from the broker RuntimeID in StartOptions, which keeps its routing
// meaning.
type LaunchProvenance struct {
	RuntimeID   string // supervisor child runtime ID, or the CLI run ID
	ExecutionID string // containing execution: CLI run ID or supervisor runtime ID
	Kind        string // containing phase runner: run, team or loop
	Phase       string // member or phase name; empty for a direct run
	Iteration   *int   // loop iteration, including zero for pre/post; nil when not a loop
	Label       string
	Attempt     int // 1-based launch-attempt ordinal; 0 means unset
}

// DirectLaunchProvenance reports the identity of a direct launch attempt. The
// attempt is already counted; a direct launch has no phase or iteration.
func DirectLaunchProvenance(runID, label string, attempt int) *LaunchProvenance {
	return &LaunchProvenance{
		RuntimeID:   runID,
		ExecutionID: runID,
		Kind:        LaunchKindRun,
		Label:       label,
		Attempt:     attempt,
	}
}

// PhaseLaunchProvenance reports the identity of one phase launch. ordinal is
// the zero-based launch ordinal a runner hands to its attempt callback, so the
// reported attempt is always 1-based.
func PhaseLaunchProvenance(runID, kind, phase, label string, iteration *int, ordinal int) *LaunchProvenance {
	return &LaunchProvenance{
		RuntimeID:   runID,
		ExecutionID: runID,
		Kind:        kind,
		Phase:       phase,
		Iteration:   iteration,
		Label:       label,
		Attempt:     ordinal + 1,
	}
}

// IdentityEnv returns the KEY=VALUE entries for the present identity fields in
// a stable order. A nil provenance yields no entries.
func (p *LaunchProvenance) IdentityEnv() []string {
	if p == nil {
		return nil
	}
	env := make([]string, 0, 7)
	if p.RuntimeID != "" {
		env = append(env, EnvRuntimeID+"="+p.RuntimeID)
	}
	if p.ExecutionID != "" {
		env = append(env, EnvExecutionID+"="+p.ExecutionID)
	}
	if p.Kind != "" {
		env = append(env, EnvKind+"="+p.Kind)
	}
	if p.Phase != "" {
		env = append(env, EnvPhase+"="+p.Phase)
	}
	if p.Iteration != nil && *p.Iteration >= 0 {
		env = append(env, EnvIteration+"="+strconv.Itoa(*p.Iteration))
	}
	if p.Label != "" {
		env = append(env, EnvLabel+"="+p.Label)
	}
	if p.Attempt > 0 {
		env = append(env, EnvAttempt+"="+strconv.Itoa(p.Attempt))
	}
	return env
}

// LaunchEnv returns environ with the full ScrubbedEnvNames set removed,
// followed by p's identity. Scrubbing first keeps the launch's own values and
// strips both an inherited peer credential and an inherited parent-link pair; a
// nil p yields the scrubbed environment alone. Peer credentials a launch
// provisions are appended after this, the same way identity is.
func LaunchEnv(environ []string, p *LaunchProvenance) []string {
	return append(ScrubIdentityEnv(environ), p.IdentityEnv()...)
}

// ScrubIdentityEnv returns environ without the names a child must not inherit
// (ScrubbedEnvNames): launch identity, the test-only switches, the parent-link
// URL and credential, the broker's advertised address, the avenor peer
// credentials and poo provisioning paths. Matching is on the exact key, so
// duplicates and bare-key entries are removed too, while near-miss names and
// every other variable keep their order.
func ScrubIdentityEnv(environ []string) []string {
	return scrubEnv(environ, func(key string) bool {
		_, drop := identityEnvKeys[key]
		return drop
	})
}

// scrubEnv is the one exact-key filter every scrub in this package composes:
// duplicates and bare-key entries are dropped too, while near-miss names and
// every other variable keep their order.
func scrubEnv(environ []string, drop func(key string) bool) []string {
	if len(environ) == 0 {
		return nil
	}
	kept := make([]string, 0, len(environ))
	for _, entry := range environ {
		key, _, _ := strings.Cut(entry, "=")
		if drop(key) {
			continue
		}
		kept = append(kept, entry)
	}
	return kept
}
