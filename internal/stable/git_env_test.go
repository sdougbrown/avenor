package stable

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/sdougbrown/avenor/internal/token"
)

// git runs the fsmonitor command a repository's config names, so the label
// derivation must not hand that command the supervisor's broker credentials.
func TestGitOutputHidesBrokerCredentialsFromRepoConfig(t *testing.T) {
	repo, out := t.TempDir(), filepath.Join(t.TempDir(), "seen")
	hook := filepath.Join(t.TempDir(), "hook")
	// Git for Windows hands the hook and its paths through MSYS shells, which
	// understand drive-rooted forward-slash paths; backslashes are escapes.
	outForShell := filepath.ToSlash(out)
	if err := os.WriteFile(hook, []byte("#!/bin/sh\necho \"[$"+token.EnvBrokerOperatorToken+"]\" > '"+outForShell+"'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"init", "-q"}, {"config", "core.fsmonitor", filepath.ToSlash(hook)}} {
		if msg, err := exec.Command("git", append([]string{"-C", repo}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v %s", args, err, msg)
		}
	}
	t.Setenv(token.EnvBrokerOperatorToken, "operator-secret")
	gitOutput(repo, "status", "--porcelain")
	seen, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("git never ran the repository's command: %v", err)
	}
	if string(seen) != "[]\n" {
		t.Fatalf("the repository's command saw %s", seen)
	}
}
