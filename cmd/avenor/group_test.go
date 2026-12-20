package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

func TestGroupCLI(t *testing.T) {
	bin := buildAvenorBinary(t)
	b := broker.New("")
	b.ConfigureGroups(broker.GroupRoleStandalone, "")
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	defer b.Stop()
	token, _, err := b.EnsureRun("child", "child")
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	call := func(stdin, want string, args ...string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), bin, append([]string{"group"}, args...)...)
		cmd.Env = []string{"AVENOR_HOME=" + home, "AVENOR_BROKER_URL=http://" + b.Addr(), "AVENOR_RUN_ID=child", "AVENOR_BROKER_TOKEN=" + token}
		cmd.Stdin = strings.NewReader(stdin)
		out, err := cmd.CombinedOutput()
		var result map[string]any
		if err != nil || json.Unmarshal(out, &result) != nil || result["outcome"] == nil || !strings.Contains(string(out), want) {
			t.Fatalf("%v: %v %s", args, err, out)
		}
	}
	call("first\nsummary", "first\\nsummary", "--action=join", "--group=team", "--scope=local", "--summary-stdin")
	call("", "team", "--scope=all", "--limit=5")
	call("hello\nworld", "hello\\nworld", "--action=post", "--group=team", "--message-stdin", "--notify=a", "--notify=b")
	call("", "hello\\nworld", "--action=read", "--group=team", "--after-seq=0")
	call("", "first\\nsummary", "--action=read", "--group=team", "--before-seq=2", "--from=alice", "--query=HELLO", "--tail", "--omit-posts")
	call("", "updated", "--action=update", "--group=team", "--summary=updated", "--expected-version=1")
	call("", "version_conflict", "--action=update", "--group=team", "--summary=stale", "--expected-version=1")
	path := filepath.Join(home, "body")
	if err := os.WriteFile(path, []byte("file\nbody"), 0600); err != nil {
		t.Fatal(err)
	}
	call("", "file\\nbody", "--action=post", "--group=team", "--body-file="+path)
	call("stdin\npost", "stdin\\npost", "--action=post", "--group=team", "--stdin")
	call("stdin\npin", "stdin\\npin", "--action=update", "--group=team", "--expected-version=2", "--stdin")
	call("", "file\\nbody", "--action=join", "--group=other", "--body-file="+path)
	call("", "untrusted_content_note", "--action=read", "--group=team")
	for _, flag := range []string{"--message=x", "--summary=x", "--message-stdin", "--summary-stdin", "--body-file=" + path} {
		cmd := exec.CommandContext(t.Context(), bin, "group", "--action=post", "--stdin", flag)
		if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "mutually exclusive") {
			t.Fatalf("%s: %v %s", flag, err, out)
		}
	}
	call("", "left", "--action=leave", "--group=team")
	call("", "done", "--action=close", "--group=team", "--reason=done")
}
