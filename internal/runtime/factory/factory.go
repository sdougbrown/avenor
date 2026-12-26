// Package factory constructs runtime.Provider instances by backend name.
//
// Supported backends:
//   - opencode-acp: spawns opencode acp subprocess, owns lifecycle.
//   - opencode-http: talks to a running opencode serve instance over HTTP/SSE.
//   - codex-app-server: spawns Codex app-server subprocess via JSON-RPC over stdio.
//   - gemini-acp: spawns gemini --acp subprocess, owns lifecycle.
//   - cursor-acp: spawns agent acp subprocess, owns lifecycle.
//   - dsh: spawns dsh --profile acp subprocess, owns lifecycle.
//   - fx: spawns fx acp subprocess, owns lifecycle.
//   - pi: spawns pi --mode rpc subprocess, owns lifecycle.
//   - poo: spawns a poo binary subprocess and drives it over its stdio protocol.
//   - claude: Claude Code backend; PTY by default, AVENOR_CLAUDE_TERMINAL=tmux for tmux.
package factory

import (
	"fmt"
	"maps"
	"slices"

	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runtime/agy"
	"github.com/sdougbrown/avenor/internal/runtime/claude"
	"github.com/sdougbrown/avenor/internal/runtime/codexappserver"
	"github.com/sdougbrown/avenor/internal/runtime/cursoracp"
	"github.com/sdougbrown/avenor/internal/runtime/dshacp"
	"github.com/sdougbrown/avenor/internal/runtime/fxacp"
	"github.com/sdougbrown/avenor/internal/runtime/geminiacp"
	"github.com/sdougbrown/avenor/internal/runtime/opencodeacp"
	"github.com/sdougbrown/avenor/internal/runtime/opencodehttp"
	"github.com/sdougbrown/avenor/internal/runtime/pi"
	"github.com/sdougbrown/avenor/internal/runtime/poo"
)

// providers is the one place a backend is registered: IsKnown, KnownBackends
// and NewProvider all read it, so a name cannot be known without being
// constructible. A backend whose constructor cannot fail is wrapped by a
// closure; opencode-http already returns its own error.
var providers = map[string]func(runtime.StartOptions) (runtime.Provider, error){
	"opencode-acp": func(o runtime.StartOptions) (runtime.Provider, error) {
		return opencodeacp.NewWithOptions(o), nil
	},
	"opencode-http": opencodehttp.NewWithOptions,
	"codex-app-server": func(o runtime.StartOptions) (runtime.Provider, error) {
		return codexappserver.NewWithOptions(o), nil
	},
	"gemini-acp": func(o runtime.StartOptions) (runtime.Provider, error) {
		return geminiacp.NewWithOptions(o), nil
	},
	"agy": func(o runtime.StartOptions) (runtime.Provider, error) {
		return agy.NewWithOptions(o), nil
	},
	"cursor-acp": func(o runtime.StartOptions) (runtime.Provider, error) {
		return cursoracp.NewWithOptions(o), nil
	},
	"dsh": func(o runtime.StartOptions) (runtime.Provider, error) {
		return dshacp.NewWithOptions(o), nil
	},
	"fx": func(o runtime.StartOptions) (runtime.Provider, error) {
		return fxacp.NewWithOptions(o), nil
	},
	"pi": func(o runtime.StartOptions) (runtime.Provider, error) {
		return pi.NewWithOptions(o), nil
	},
	"poo": func(o runtime.StartOptions) (runtime.Provider, error) {
		return poo.NewWithOptions(o), nil
	},
	"claude": func(o runtime.StartOptions) (runtime.Provider, error) {
		return claude.NewWithOptions(o), nil
	},
}

// IsKnown reports whether this build registers the backend. It answers the
// question a caller otherwise re-lists by hand before a provider exists.
func IsKnown(backend string) bool {
	return providers[backend] != nil
}

// KnownBackends returns every backend name this build registers, sorted, so a
// caller that must cover all of them iterates this instead of re-listing them.
func KnownBackends() []string {
	return slices.Sorted(maps.Keys(providers))
}

// removedBackends is the tombstone table for backends this build dropped:
// a removed name is not in providers, so it is unknown, but errors name its
// replacement rather than a bare unknown-backend. Both the factory and the
// CLI's backend selection read this one fact.
var removedBackends = map[string]string{
	"pony": "poo",
}

// RemovedReplacement reports the backend that replaced a removed backend.
func RemovedReplacement(backend string) (replacement string, removed bool) {
	replacement, removed = removedBackends[backend]
	return replacement, removed
}

// parentTargetBackends records, for every registered backend, whether a child
// gets a messaging tool that resolves the "parent" target.
var parentTargetBackends = map[string]bool{
	"agy":              true,
	"claude":           true,
	"codex-app-server": false,
	"cursor-acp":       false,
	"dsh":              false,
	"fx":               false,
	"gemini-acp":       false,
	"opencode-acp":     true,
	"opencode-http":    false,
	"pi":               true,
	"poo":              true,
}

// SupportsParentTarget reports whether a child on backend can message "parent".
// A poo child can only when its session started with messaging on.
func SupportsParentTarget(backend string, messagingOn bool) bool {
	return parentTargetBackends[backend] && (backend != "poo" || messagingOn)
}

// noProcessBackends connect to an already-running or in-process runtime and
// never exec a child process, so a launch wrapper has nothing to prefix.
var noProcessBackends = map[string]bool{
	"opencode-http": true,
}

func NewProvider(startOpts runtime.StartOptions, backend string) (runtime.Provider, error) {
	if len(startOpts.LaunchWrapper) > 0 && noProcessBackends[backend] {
		return nil, fmt.Errorf("launch_wrapper: not supported for backend %s (spawns no process to wrap)", backend)
	}
	construct := providers[backend]
	if construct == nil {
		if replacement, removed := removedBackends[backend]; removed {
			return nil, fmt.Errorf("unknown backend %q (removed; use %q instead)", backend, replacement)
		}
		return nil, fmt.Errorf("unknown backend %q", backend)
	}
	return construct(startOpts)
}

// ResolvesPersistedSessions reports whether the backend can continue a prior
// run's session in a fresh process under this spawn's persisted-session
// choice. pi qualifies when the choice or the environment opts in; every
// other backend's resume path handles its own eligibility, so the resume
// gate in the supervisor consults the factory rather than importing a
// concrete backend.
func ResolvesPersistedSessions(backend string, opt *bool) bool {
	if backend != "pi" {
		return true
	}
	return pi.ResolvePersistSessions(opt)
}
