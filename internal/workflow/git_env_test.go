package workflow

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/sdougbrown/avenor/internal/token"
)

// An agent can edit its worktree's git config, and git runs the fsmonitor
// command that config names. The completion check must not hand that command
// the supervisor's broker credentials.
func TestGitContractHidesBrokerCredentialsFromRepoConfig(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX #!/bin/sh fsmonitor hook is not directly executable on Windows")
	}
	repo, out := t.TempDir(), filepath.Join(t.TempDir(), "seen")
	hook := filepath.Join(t.TempDir(), "hook")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\necho \"[$"+token.EnvBrokerOperatorToken+"]\" > '"+out+"'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"init", "-q"}, {"config", "core.fsmonitor", hook}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		if msg, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v %s", args, err, msg)
		}
	}
	t.Setenv(token.EnvBrokerOperatorToken, "operator-secret")
	if err := evalGitContract(&GitRequirement{Clean: true}, repo); err != nil {
		t.Fatal(err)
	}
	seen, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("git never ran the repository's command: %v", err)
	}
	if string(seen) != "[]\n" {
		t.Fatalf("the repository's command saw %s", seen)
	}
}
