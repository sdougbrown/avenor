package phaseconfig

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/sdougbrown/avenor/internal/token"
)

// git runs the fsmonitor command an agent's worktree config names, so the diff
// must not hand that command the supervisor's broker credentials.
func TestRunGitHidesBrokerCredentialsFromRepoConfig(t *testing.T) {
	repo, out := t.TempDir(), filepath.Join(t.TempDir(), "seen")
	hook := filepath.Join(t.TempDir(), "hook")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\necho \"[$"+token.EnvBrokerOperatorToken+"]\" > '"+out+"'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"init", "-q"},
		{"-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "--allow-empty", "-m", "base"},
		{"config", "core.fsmonitor", hook},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		if msg, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v %s", args, err, msg)
		}
	}
	t.Setenv(token.EnvBrokerOperatorToken, "operator-secret")
	if _, err := runGit(repo, "diff", "--stat", "HEAD"); err != nil {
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
