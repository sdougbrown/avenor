package stable

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/runtime"
)

func mcpTestSupervisor(t *testing.T, policy *MCPLaunchWrapperPolicy) (*Supervisor, *[]string) {
	t.Helper()
	sup := newTestSupervisor(t, Config{
		ControlSocket:          "/tmp/launch-wrapper-mcp-test.sock",
		MaxRuntimes:            1,
		MCPLaunchWrapperPolicy: policy,
	})
	var got []string
	sup.newProviderFunc = func(startOpts runtime.StartOptions, _ string) (runtime.Provider, error) {
		got = startOpts.LaunchWrapper
		return scriptedStage5Provider("ses_mcp_wrapper", "end_turn"), nil
	}
	t.Cleanup(func() { sup.Shutdown("kill") })
	return sup, &got
}

func runtimeCount(sup *Supervisor) int {
	sup.controlMu.Lock()
	defer sup.controlMu.Unlock()
	return len(sup.runtimes)
}

// TestSpawnMCPDeniesWrapperWithoutPolicy pins the default-deny posture: a
// supervisor without an MCP policy rejects every MCP spawn carrying a
// launch_wrapper, creates no process, and registers no runtime.
func TestSpawnMCPDeniesWrapperWithoutPolicy(t *testing.T) {
	t.Parallel()
	sup, got := mcpTestSupervisor(t, nil)
	_, err := sup.SpawnMCP(mustJSON(t, map[string]any{
		"dir": t.TempDir(), "launch_wrapper": []string{"nice", "-n", "5"},
	}))
	if err == nil {
		t.Fatal("SpawnMCP() = nil, want disabled error")
	}
	if err.Error() != "launch_wrapper: disabled for MCP on this supervisor" {
		t.Fatalf("error = %q, want exact disabled error", err)
	}
	if len(*got) != 0 {
		t.Fatal("provider was created for a denied spawn")
	}
	if runtimeCount(sup) != 0 {
		t.Fatal("runtime was registered for a denied spawn")
	}
}

// TestSpawnMCPAllowlistEnforcement covers exact-match authorization and the
// denial of every non-exact variant.
func TestSpawnMCPAllowlistEnforcement(t *testing.T) {
	t.Parallel()
	policy, err := LoadMCPLaunchWrapperPolicy(writePolicyFile(t, hostAbsJSON(`{
		"allowed_argv":[["/usr/bin/nice","-n","5"]],
		"launch_wrappers":[{"id":"review-ro","description":"Review read-only","argv":["/bin/wrap","--ro"]}]
	}`)))
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name    string
		wrapper []string
		wantErr string
	}{
		{"exact match", []string{platformAbs("/usr/bin/nice"), "-n", "5"}, ""},
		{"basename vs absolute", []string{"nice", "-n", "5"}, "launch_wrapper: argv is not allowed by this supervisor"},
		{"changed flag value", []string{platformAbs("/usr/bin/nice"), "-n", "10"}, "launch_wrapper: argv is not allowed by this supervisor"},
		{"reordered args", []string{"-n", "5", platformAbs("/usr/bin/nice")}, "launch_wrapper: argv is not allowed by this supervisor"},
		{"extra arg", []string{platformAbs("/usr/bin/nice"), "-n", "5", "x"}, "launch_wrapper: argv is not allowed by this supervisor"},
		{"missing arg", []string{platformAbs("/usr/bin/nice"), "-n"}, "launch_wrapper: argv is not allowed by this supervisor"},
		{"different executable", []string{platformAbs("/bin/sh"), "-n", "5"}, "launch_wrapper: argv is not allowed by this supervisor"},
		{"named wrapper's argv", []string{platformAbs("/bin/wrap"), "--ro"}, "launch_wrapper: argv is not allowed by this supervisor"},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			sup, got := mcpTestSupervisor(t, policy)
			raw := mustJSON(t, map[string]any{
				"dir": t.TempDir(), "prompt": "hi", "launch_wrapper": tt.wrapper,
			})
			_, err := sup.SpawnMCP(raw)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("SpawnMCP() = %v, want nil", err)
				}
				if strings.Join(*got, " ") != strings.Join(tt.wrapper, " ") {
					t.Fatalf("provider wrapper = %v, want %v", *got, tt.wrapper)
				}
				return
			}
			if err == nil || err.Error() != tt.wantErr {
				t.Fatalf("SpawnMCP() error = %v, want %q", err, tt.wantErr)
			}
			if len(*got) != 0 {
				t.Fatal("provider was created for a denied wrapper")
			}
			if runtimeCount(sup) != 0 {
				t.Fatal("runtime was registered for a denied wrapper")
			}
		})
	}
}

// TestSpawnMCPDeniesInheritedWrapperOnResume proves the gate sees the
// effective (inherited) wrapper: resuming a wrapped session without supplying
// a wrapper is still subject to the MCP policy.
func TestSpawnMCPDeniesInheritedWrapperOnResume(t *testing.T) {
	t.Parallel()
	sup, _ := mcpTestSupervisor(t, nil)
	dir := t.TempDir()
	if _, err := sup.spawn(SpawnParams{Dir: dir, Prompt: "hi", LaunchWrapper: []string{"nice", "-n", "5"}}); err != nil {
		t.Fatalf("seed spawn: %v", err)
	}
	// The resume path resolves the authoritative wrapper from the registered
	// session identity; wait for the seed provider's session registration.
	deadline := time.Now().Add(5 * time.Second)
	for {
		sup.sessionIdentityMu.Lock()
		_, ok := sup.sessionIdentities["ses_mcp_wrapper"]
		sup.sessionIdentityMu.Unlock()
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("seed session identity never registered")
		}
		time.Sleep(5 * time.Millisecond)
	}

	_, err := sup.SpawnMCP(mustJSON(t, map[string]any{
		"dir": dir, "prompt": "hi", "session_id": "ses_mcp_wrapper",
	}))
	if err == nil || err.Error() != "launch_wrapper: disabled for MCP on this supervisor" {
		t.Fatalf("SpawnMCP() error = %v, want exact disabled error for inherited wrapper", err)
	}
}

// TestSpawnMCPUnwrappedAlwaysAllowed proves an MCP spawn without a wrapper is
// never gated by the policy.
func TestSpawnMCPUnwrappedAlwaysAllowed(t *testing.T) {
	t.Parallel()
	sup, got := mcpTestSupervisor(t, nil)
	if _, err := sup.SpawnMCP(mustJSON(t, map[string]any{"dir": t.TempDir(), "prompt": "hi"})); err != nil {
		t.Fatalf("SpawnMCP() = %v, want nil", err)
	}
	if len(*got) != 0 {
		t.Fatal("unwrapped spawn must not carry a wrapper")
	}
}

func TestSpawnMCPPlacement(t *testing.T) {
	const policyJSON = `{"launch_wrappers":[{"id":"review-ro","description":"Review read-only","argv":["/bin/wrap","--ro"]}]}`
	rosterPath := writeStage5Roster(t, t.TempDir(), fmt.Sprintf(`{"tool":{"backend":"poo","agent":"search","command":%q}}`, platformAbs("/bin/other")))
	for _, tc := range []struct {
		name, fields, wantError string
		wantWrapper             []string
	}{
		{"selected", `,"placement":"review-ro"`, "", []string{platformAbs("/bin/wrap"), "--ro"}},
		{"omitted", "", "", nil},
		{"unknown", `,"placement":"stale"`, `placement: unknown ID "stale"`, nil},
		{"direct is not reserved", `,"placement":"direct"`, `placement: unknown ID "direct"`, nil},
		{"empty", `,"placement":""`, "placement: must be a non-empty string", nil},
		{"null", `,"placement":null`, "placement: must be a non-empty string", nil},
		{"raw plus placement", `,"launch_wrapper":["/bin/wrap","--ro"],"placement":"review-ro"`, "placement and launch_wrapper are mutually exclusive", nil},
		{"empty raw plus placement", `,"launch_wrapper":[],"placement":"review-ro"`, "placement and launch_wrapper are mutually exclusive", nil},
		{"raw named argv", `,"launch_wrapper":["/bin/wrap","--ro"]`, "disabled for MCP", nil},
		{"workflow", `,"loop_file":"loop.json","placement":"review-ro"`, "loop_file and team_file are not accepted", nil},
		{"missing parent", `,"parent_run_id":"rt_gone","placement":"review-ro"`, "reconnect", nil},
		{"custom roster command", fmt.Sprintf(`,"roster_file":%q,"roster_entry":"tool","placement":"review-ro"`, rosterPath), "launch fields are disabled for MCP spawns (command)", nil},
		{"conflicting resume wrapper", `,"session_id":"ses_other_wrapper","placement":"review-ro"`, `cannot resume session "ses_other_wrapper" with launch_wrapper`, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy, err := LoadMCPLaunchWrapperPolicy(writePolicyFile(t, hostAbsJSON(policyJSON)))
			if err != nil {
				t.Fatal(err)
			}
			sup, got := mcpTestSupervisor(t, policy)
			sup.rememberSessionIdentity("ses_other_wrapper", effectiveIdentity{
				Backend: "pi", LaunchWrapper: []string{platformAbs("/bin/other")},
			}, nil)
			raw := fmt.Appendf(nil, `{"dir":%q,"prompt":"hi"%s}`, t.TempDir(), hostAbsJSON(tc.fields))
			_, err = sup.SpawnMCP(raw)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("SpawnMCP = %v, want %q", err, tc.wantError)
				}
				if runtimeCount(sup) != 0 || len(*got) != 0 {
					t.Fatal("denied request launched a runtime")
				}
				return
			}
			if err != nil || !slices.Equal(*got, tc.wantWrapper) {
				t.Fatalf("SpawnMCP = %v, provider wrapper = %q, want %q", err, *got, tc.wantWrapper)
			}
		})
	}
}
