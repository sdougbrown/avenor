package stable

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/phaseconfig"
	"github.com/sdougbrown/avenor/internal/rosterconfig"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/workflow"
)

// writeDelegationRoster writes a roster whose poo entry carries the given
// delegation field, and returns its path.
func writeDelegationRoster(t *testing.T, delegation string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "roster.json")
	body := `{"reviewer":{"backend":"poo","agent":"review-manager","model":"m"` + delegation + `}}`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// spawnWithRoster spawns a child from a roster entry and returns the launch
// options its provider was constructed with.
func spawnWithRoster(t *testing.T, rosterPath string, params SpawnParams) (runtime.StartOptions, error) {
	t.Helper()
	sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "roster-delegation"), MaxRuntimes: 1})
	observed := make(chan runtime.StartOptions, 1)
	sup.newProviderFunc = func(opts runtime.StartOptions, _ string) (runtime.Provider, error) {
		observed <- opts
		return &plainResumeProvider{}, nil
	}
	params.Prompt, params.Dir = "work", t.TempDir()
	params.RosterFile, params.RosterEntry = rosterPath, "reviewer"
	if _, err := sup.spawn(params); err != nil {
		return runtime.StartOptions{}, err
	}
	select {
	case opts := <-observed:
		return opts, nil
	case <-time.After(2 * time.Second):
		t.Fatal("provider not constructed")
		return runtime.StartOptions{}, nil
	}
}

// TestSpawnRosterDelegationReachesProvider pins the roster default on the
// spawn path: an entry that delegates hands the child the tools and the
// supervisor socket they address without the caller repeating the flag.
func TestSpawnRosterDelegationReachesProvider(t *testing.T) {
	t.Parallel()
	opts, err := spawnWithRoster(t, writeDelegationRoster(t, `,"delegation":true`), SpawnParams{})
	if err != nil {
		t.Fatal(err)
	}
	if !opts.Delegation || opts.ControlSocket == "" || !opts.MessagingOn {
		t.Fatalf("launch options = delegation %v socket %q messaging %v, want the entry's delegation on a supervisor socket with messaging",
			opts.Delegation, opts.ControlSocket, opts.MessagingOn)
	}
}

// TestSpawnDelegationOverridesRosterEntry pins the merge in both directions:
// an explicit spawn choice beats the entry's, and an entry that declines does
// not take a way the spawn asked for.
func TestSpawnDelegationOverridesRosterEntry(t *testing.T) {
	t.Parallel()
	opts, err := spawnWithRoster(t, writeDelegationRoster(t, `,"delegation":true`), SpawnParams{Delegation: boolPtr(false)})
	if err != nil {
		t.Fatal(err)
	}
	if opts.Delegation {
		t.Fatal("explicit delegation: false did not override the entry's delegation: true")
	}

	for name, entry := range map[string]string{
		"declined by the entry": `,"delegation":false`,
		"omitted by the entry":  ``,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			opts, err := spawnWithRoster(t, writeDelegationRoster(t, entry), SpawnParams{Delegation: boolPtr(true)})
			if err != nil {
				t.Fatal(err)
			}
			if !opts.Delegation || opts.ControlSocket == "" {
				t.Fatalf("launch options = delegation %v socket %q, want the spawn's explicit delegation", opts.Delegation, opts.ControlSocket)
			}
		})
	}
}

// TestSpawnRosterDelegationRefusedWithoutMessaging pins that the roster
// default travels through the same precondition an explicit flag does: a
// spawn that turns messaging off cannot inherit delegation tools from its
// entry, and saying so beats launching a child that cannot delegate.
func TestSpawnRosterDelegationRefusedWithoutMessaging(t *testing.T) {
	t.Parallel()
	_, err := spawnWithRoster(t, writeDelegationRoster(t, `,"delegation":true`), SpawnParams{Messaging: boolPtr(false)})
	if err == nil || !strings.Contains(err.Error(), "delegation requires messaging") {
		t.Fatalf("error = %v, want the messaging precondition", err)
	}
}

// TestColdResumeKeepsRefusedRosterDelegationOff pins the resume precedence: a
// run started with delegation refused stays without the tools even when its
// roster entry delegates now, because a resume continues the prior run's
// choice rather than re-deriving it from the entry.
func TestColdResumeKeepsRefusedRosterDelegationOff(t *testing.T) {
	t.Parallel()
	sup, provider := newStage2Supervisor(t, 8)
	dir := t.TempDir()
	sentinel := filepath.Join(dir, "prior.env")
	prior, err := sup.spawn(SpawnParams{
		Prompt: "start", Dir: dir, Label: "prior",
		RosterFile: writeDelegationRoster(t, `,"delegation":true`), RosterEntry: "reviewer",
		SentinelFile: sentinel, Delegation: boolPtr(false),
	})
	if err != nil {
		t.Fatal(err)
	}
	finishResumeFixture(t, sup, prior, sentinel, false)
	result, err := sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue",
		SentinelFile: filepath.Join(dir, "next.env"), EventLog: filepath.Join(dir, "next.log"),
	})
	if err != nil {
		t.Fatal(err)
	}
	child := sup.runtimeByID(result.RuntimeID)
	child.mu.Lock()
	delegation := child.delegation
	child.mu.Unlock()
	if delegation {
		t.Fatal("the resume took the roster entry's delegation the prior run refused")
	}
	provider.mu.Lock()
	starts := append([]runtime.StartOptions(nil), provider.starts...)
	provider.mu.Unlock()
	if len(starts) == 0 {
		t.Fatal("the cold resume started no runtime")
	}
	if starts[len(starts)-1].Delegation {
		t.Fatal("the resumed launch asked for delegation the prior run refused")
	}
}

// TestPhaseAndWorkflowRefuseDelegatingRosterEntry pins the two roster
// consumers that run an entry without a supervisor spawn: an entry asking for
// delegation tools is refused where it is selected instead of being run
// without what it declared.
func TestPhaseAndWorkflowRefuseDelegatingRosterEntry(t *testing.T) {
	t.Parallel()
	rosterPath := writeDelegationRoster(t, `,"delegation":true`)
	roster, err := rosterconfig.Load(rosterPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = resolveStablePhaseSelection(roster, "poo", "", "", phaseconfig.Phase{Name: "review", Prompt: "review", RosterEntry: "reviewer"}, true)
	if err == nil || !strings.Contains(err.Error(), "nested delegation is not supported for loop and team phases") {
		t.Fatalf("phase selection error = %v, want the loop/team delegation refusal", err)
	}
	_, err = resolveAssignmentSelection(&workflow.Assignment{
		RosterFile:  rosterPath,
		RosterEntry: "reviewer",
	})
	if err == nil || !strings.Contains(err.Error(), "nested delegation is not supported for workflow nodes") {
		t.Fatalf("assignment selection error = %v, want the workflow-node delegation refusal", err)
	}
}
