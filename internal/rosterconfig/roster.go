// Package rosterconfig loads and resolves backend/agent/model roster entries.
package rosterconfig

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/sdougbrown/avenor/internal/backendlaunch"
	"github.com/sdougbrown/avenor/internal/configfile"
	"github.com/sdougbrown/avenor/internal/thinkingpolicy"
)

// Entry is one complete roster identity. Backend is required; an entry must
// also provide an agent, a model, or both. An agent may intentionally omit a
// model so the selected backend can apply its default.
//
// Thinking is optional and acts as the entry's default thinking level. It is
// not part of the resolved identity: an explicit run-level thinking value
// wins, so a roster only supplies the level when the caller did not. Keeping
// it here lets the level travel with the backend it was chosen for, which is
// the pair that thinking validity actually depends on.
//
// Command, Args and Settings are launch fields owned by the backend that reads
// them; they travel in the embedded Input. A backend declares them through
// backendlaunch.Register; every other backend rejects an entry that sets them,
// so a roster can never attach a launch configuration the backend ignores.
type Entry struct {
	Backend  string `json:"backend"`
	Agent    string `json:"agent,omitempty"`
	Model    string `json:"model,omitempty"`
	Thinking string `json:"thinking,omitempty"`
	backendlaunch.Input
	// PersistSessions opts runs of this entry into a persisted session
	// store where the backend supports it (pi: a session directory instead
	// of --no-session). Nil inherits the environment; true and false force
	// the choice for the entry's runs unless the spawn sets its own.
	PersistSessions *bool `json:"persist_sessions,omitempty"`
	// Delegation gives runs of this entry their own nested delegation tools
	// where the backend supports them. Poo offers avenor_spawn, avenor_status,
	// avenor_await, avenor_result, avenor_prompt, avenor_cancel and
	// avenor_answer_permission on the supervisor that runs them. Nil leaves
	// the choice to each run's spawn, which keeps it off. True and false force
	// the choice for the entry's runs unless the spawn sets its own. Only poo
	// can honor it, so true on any other backend is rejected when the entry is
	// validated.
	Delegation *bool `json:"delegation,omitempty"`
}

// Config is the top-level roster map, keyed by roster entry name.
type Config map[string]Entry

// Load reads and validates a roster file. The top-level value must be a JSON
// object and all objects are decoded with unknown fields rejected. This keeps
// deferred fields such as system from silently becoming no-ops.
func Load(path string) (*Config, error) {
	var config Config
	if err := configfile.Load(path, &config); err != nil {
		return nil, fmt.Errorf("load roster config %s: %w", path, err)
	}
	if config == nil {
		return nil, fmt.Errorf("decode roster config %s: top-level value must be an object", path)
	}

	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("validate roster config %s: %w", path, err)
	}
	return &config, nil
}

// LoadForConfig resolves the effective roster for a workflow config. A
// declared roster path is relative to configPath; when absent, inherited takes
// precedence over fallbackPath.
func LoadForConfig(configPath, declaredPath string, inherited *Config, fallbackPath string) (*Config, error) {
	rosterPath := declaredPath
	if rosterPath != "" {
		if !filepath.IsAbs(rosterPath) {
			rosterPath = filepath.Join(filepath.Dir(configPath), rosterPath)
		}
	} else if inherited != nil {
		return inherited, nil
	} else {
		rosterPath = fallbackPath
	}
	if rosterPath == "" {
		return nil, nil
	}
	return Load(rosterPath)
}

// Validate checks every roster name and entry in the configuration.
func (c Config) Validate() error {
	for name, entry := range c {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("entry name must not be empty")
		}
		if err := entry.Validate(); err != nil {
			return fmt.Errorf("entry %q: %w", name, err)
		}
	}
	return nil
}

// Validate checks the structural requirements for an entry. It does not
// verify whether Backend is supported or instantiate any provider.
func (e Entry) Validate() error {
	if strings.TrimSpace(e.Backend) == "" {
		return fmt.Errorf("backend must not be empty")
	}
	if strings.TrimSpace(e.Agent) == "" && strings.TrimSpace(e.Model) == "" {
		return fmt.Errorf("at least one of agent or model must be set")
	}
	if err := backendlaunch.Validate(e.Backend, e.Input); err != nil {
		return err
	}
	// Canonical form only. The backend policy check stays downstream, where
	// the resolved backend and the run's start-versus-resume mode are both
	// known; catching a misspelled level here names the offending entry
	// instead of failing much later with only a backend to go on.
	if err := thinkingpolicy.ValidateCanonical(e.Thinking); err != nil {
		return fmt.Errorf("thinking: %w", err)
	}
	// Nested delegation is poo's: it injects the four tools into that
	// backend's tool registry. Unlike thinking, this needs only the backend
	// the entry already names, so an entry that requests tools its backend
	// can never receive is refused while the roster loads, where the entry
	// is still named. False stays allowed on every backend: it records the
	// default, which is what a spawn without an opinion inherits.
	if e.Delegation != nil && *e.Delegation && e.Backend != DelegationBackend {
		return fmt.Errorf("delegation: nested delegation requires the %s backend, and this entry selects %q", DelegationBackend, e.Backend)
	}
	return nil
}

// DelegationBackend is the one backend that injects nested delegation tools.
// Roster validation and the surfaces that report they cannot provide them
// name it from here instead of each spelling it out.
const DelegationBackend = "poo"

// RequestsDelegation reports whether the entry's own default asks for nested
// delegation tools. A surface that cannot hand them out refuses an entry for
// which this is true instead of running it without the tools the entry named.
func (e Entry) RequestsDelegation() bool {
	return ResolveDelegation(e.Delegation)
}

// Lookup returns the named roster entry. Missing names are reported as
// configuration errors rather than falling back to a different identity.
func (c Config) Lookup(entryName string) (Entry, error) {
	if strings.TrimSpace(entryName) == "" {
		return Entry{}, fmt.Errorf("roster entry name must not be empty")
	}
	entry, ok := c[entryName]
	if !ok {
		return Entry{}, fmt.Errorf("roster entry %q not found", entryName)
	}
	if err := entry.Validate(); err != nil {
		return Entry{}, fmt.Errorf("roster entry %q: %w", entryName, err)
	}
	return entry, nil
}

// ResolveLaunch resolves the executable identity the named entry's backend
// owns. It is the direct-selection counterpart of the launch field Resolve
// carries on a resolved selection.
func (c Config) ResolveLaunch(entryName string) (backendlaunch.Spec, error) {
	entry, err := c.Lookup(entryName)
	if err != nil {
		return backendlaunch.Spec{}, err
	}
	return backendlaunch.Resolve(entry.Backend, entryName, entry.Input)
}

// ResolveInput contains the run-level identity context and any phase-local
// inline overrides. AgentProfile and Thinking are deliberately context only:
// neither is part of the resolved identity and Resolve does not read or
// change either.
type ResolveInput struct {
	Backend      string
	Agent        string
	Model        string
	AgentProfile string
	Thinking     string

	InlineAgent string
	InlineModel string

	// Roster selects a complete identity when non-nil. RosterEntry is its key in
	// the roster map, used only to name the entry in a launch error; it is empty
	// when the selection did not come from a roster entry.
	Roster      *Entry
	RosterEntry string
	// Loop rejects inline phase agent/model overrides. A roster entry remains
	// valid for a loop phase.
	Loop bool
}

// ResolvedSelection is the effective backend/agent/model identity. Run-level
// agent_profile and thinking remain outside this type as orthogonal execution
// context: Resolve never reads or mutates them.
//
// Thinking carries the selected roster entry's default level so phase
// selection can apply it. It is empty when no roster entry supplies one, and
// callers still merge it with their run-level value (an explicit run-level
// level wins).
type ResolvedSelection struct {
	Backend  string
	Agent    string
	Model    string
	Thinking string
	// Launch is the executable identity the selected backend resolves from its
	// roster entry. It is zero for backends that start no configured binary.
	Launch backendlaunch.Spec
	// PersistSessions carries the selected roster entry's persisted-session
	// choice; nil when the entry sets none.
	PersistSessions *bool
	// Delegation carries the selected roster entry's nested-delegation
	// choice; nil when the entry sets none. A phase selection is the roster
	// consumer that cannot hand out the tools, so it carries the request here
	// to refuse the entry by name instead of running it without them.
	Delegation *bool
}

// Resolve applies roster and phase selection precedence without mutating any
// serialized configuration:
//
//   - a roster entry supplies the complete identity and wins over run-level
//     identity;
//   - phase-local inline agent/model fields are rejected with a roster entry;
//   - without a roster, inline team overrides retain their existing behavior;
//   - loop phases reject inline agent/model fields.
func Resolve(input ResolveInput) (ResolvedSelection, error) {
	if input.Roster != nil {
		if hasValue(input.InlineAgent) || hasValue(input.InlineModel) {
			return ResolvedSelection{}, fmt.Errorf("inline agent/model overrides are not allowed with a roster entry")
		}
		if err := input.Roster.Validate(); err != nil {
			return ResolvedSelection{}, fmt.Errorf("roster entry: %w", err)
		}
		launch, err := backendlaunch.Resolve(input.Roster.Backend, input.RosterEntry, input.Roster.Input)
		if err != nil {
			return ResolvedSelection{}, err
		}
		return ResolvedSelection{
			Backend:         input.Roster.Backend,
			Agent:           input.Roster.Agent,
			Model:           input.Roster.Model,
			Thinking:        input.Roster.Thinking,
			Launch:          launch,
			PersistSessions: input.Roster.PersistSessions,
			Delegation:      input.Roster.Delegation,
		}, nil
	}

	if input.Loop && (hasValue(input.InlineAgent) || hasValue(input.InlineModel)) {
		return ResolvedSelection{}, fmt.Errorf("loop phases do not support inline agent/model overrides")
	}

	selection := ResolvedSelection{
		Backend: input.Backend,
		Agent:   input.Agent,
		Model:   input.Model,
	}
	if hasValue(input.InlineAgent) {
		selection.Agent = input.InlineAgent
	}
	if hasValue(input.InlineModel) {
		selection.Model = input.InlineModel
	}
	launch, err := backendlaunch.Resolve(selection.Backend, "", backendlaunch.Input{})
	if err != nil {
		return ResolvedSelection{}, err
	}
	selection.Launch = launch
	return selection, nil
}

func hasValue(value string) bool {
	return strings.TrimSpace(value) != ""
}

// MergePersistChoice layers the spawn request's tri-state persisted-session
// choice over the roster entry's: an explicit request wins — matching every
// sibling identity merge (thinking, backend, model) — the entry's choice
// fills the gap, and nil on both inherits the environment. Every surface
// that reads a roster entry's persist_sessions merges through here, so the
// precedence has one home.
func MergePersistChoice(request, entry *bool) *bool {
	if request != nil {
		return request
	}
	return entry
}

// MergeDelegationChoice layers the spawn request's tri-state delegation choice
// over the roster entry's, with the same precedence MergePersistChoice applies
// to the persisted-session choice: an explicit request wins, so a spawn can
// refuse a delegating entry as well as accept one; the entry's choice fills the
// gap; nil on both leaves the spawn's default of off.
func MergeDelegationChoice(request, entry *bool) *bool {
	if request != nil {
		return request
	}
	return entry
}

// ResolveDelegation reports whether a merged delegation choice asks for the
// tools. Nil is the ordinary off default, so every surface that reads a choice
// asks this instead of dereferencing it.
func ResolveDelegation(choice *bool) bool {
	return choice != nil && *choice
}
