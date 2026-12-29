//go:build unix

package poo

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/askclaim"
	avenorfeed "github.com/sdougbrown/avenor/internal/feed"
	"github.com/sdougbrown/avenor/internal/manifest"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
	poofeed "github.com/sdougbrown/poo/feed"
	"github.com/sdougbrown/poo/tool/cliregistry"
)

func TestMessagingManifests(t *testing.T) {
	root := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	content, err := renderManifests(root, "http://example.com:80", "run", "", false)
	if err != nil {
		t.Fatal(err)
	}
	paths, err := publishManifests(root, content)
	if err != nil {
		t.Fatal(err)
	}
	asks, err := askclaim.DefaultDir(root, "http://example.com:80", "run")
	if err != nil {
		t.Fatal(err)
	}
	feeds, err := poofeed.Load(paths.feeds)
	if err != nil {
		t.Fatal(err)
	}
	specs := feeds.Specs()
	if len(specs) != 1 {
		t.Fatalf("feeds: %+v", specs)
	}
	want := []string{exe, "feed", "broker", "--lock-dir=" + filepath.Join(root, "feed-locks"), "--asks-dir=" + asks}
	if !reflect.DeepEqual(specs[0].Command, want) {
		t.Fatalf("feed: %+v", specs[0])
	}
	catalog, err := cliregistry.Load(paths.registry)
	if err != nil {
		t.Fatal(err)
	}
	group, err := catalog.Plan("avenor_group", map[string]any{"action": "post", "group": "team", "message": "-a\nb", "notify": []any{"one", "two"}, "notify_members": true})
	if err != nil {
		t.Fatal(err)
	}
	if group.Stdin == nil || *group.Stdin != "-a\nb" || !slices.Equal(group.Argv, []string{exe, "group", "--action=post", "--group=team", "--message-stdin", "--notify=one", "--notify=two", "--notify-members"}) {
		t.Fatalf("group plan: %+v", group)
	}
	read, err := catalog.Plan("avenor_group", map[string]any{"action": "read", "group": "team", "before_seq": 9, "from": "Alice", "query": "a b", "tail": true, "omit_posts": true})
	if err != nil || !slices.Equal(read.Argv, []string{exe, "group", "--action=read", "--before-seq=9", "--from=Alice", "--group=team", "--omit-posts", "--query=a b", "--tail"}) {
		t.Fatalf("read plan: %+v %v", read, err)
	}
	// The registry accepts only one stdin binding per tool.
	join, err := catalog.Plan("avenor_group", map[string]any{"action": "join", "group": "team", "summary": "a\nb"})
	if err != nil || join.Stdin != nil || !slices.Contains(join.Argv, "--summary=a\nb") {
		t.Fatalf("join plan: %+v %v", join, err)
	}
	// The message binding rides stdin: a present message — even an explicitly
	// empty one — emits --message-stdin and carries the text off argv, while an
	// absent message (withdraw, a message-less ask) emits no flag at all.
	for _, tc := range []struct {
		args  map[string]any
		flags []string
		stdin *string
	}{
		{map[string]any{"action": "tell", "target": "-peer", "message": "-hello\nworld"}, []string{"--action=tell", "--message-stdin", "--target=-peer"}, ptr("-hello\nworld")},
		{map[string]any{"action": "tell", "target": "-peer", "message": ""}, []string{"--action=tell", "--message-stdin", "--target=-peer"}, ptr("")},
		{map[string]any{"action": "ask", "return_if_busy": false}, []string{"--action=ask"}, nil},
		{map[string]any{"action": "ask", "return_if_busy": true}, []string{"--action=ask", "--return-if-busy"}, nil},
		{map[string]any{"action": "ask", "timeout_ms": 600000}, []string{"--action=ask", "--timeout-ms=600000"}, nil},
		{map[string]any{"action": "reply", "reply_to": "id", "message": "..."}, []string{"--action=reply", "--message-stdin", "--reply-to=id"}, ptr("...")},
		{map[string]any{"action": "withdraw", "message_id": "id"}, []string{"--action=withdraw", "--message-id=id"}, nil},
	} {
		plan, err := catalog.Plan("avenor_message", tc.args)
		if err != nil {
			t.Fatal(err)
		}
		want := append([]string{exe, "message", "--asks-dir=" + asks}, tc.flags...)
		if !reflect.DeepEqual(plan.Argv, want) || plan.Timeout != manifest.MessageTimeout() {
			t.Errorf("plan: %+v want %q", plan, want)
		}
		switch {
		case tc.stdin == nil && plan.Stdin != nil:
			t.Errorf("%v: stdin = %q, want none", tc.args, *plan.Stdin)
		case tc.stdin != nil && plan.Stdin == nil:
			t.Errorf("%v: stdin missing, want %q", tc.args, *tc.stdin)
		case tc.stdin != nil && *plan.Stdin != *tc.stdin:
			t.Errorf("%v: stdin = %q, want %q", tc.args, *plan.Stdin, *tc.stdin)
		}
		for _, arg := range plan.Argv {
			if tc.stdin != nil && *tc.stdin != "" && strings.Contains(arg, *tc.stdin) {
				t.Errorf("argv %q carries the message text", arg)
			}
		}
	}
	for _, args := range []map[string]any{{}, {"action": "bad"}, {"action": "ask", "timeout_ms": -1}, {"action": "ask", "timeout_ms": 600001}, {"action": "ask", "timeout_ms": 1.5}, {"action": "tell", "extra": "x"}} {
		if _, err := catalog.Plan("avenor_message", args); err == nil {
			t.Errorf("accepted %v", args)
		}
	}
}

func TestMessageManifestContract(t *testing.T) {
	content, err := renderManifests(t.TempDir(), "http://example.com:80", "run", "", false)
	if err != nil {
		t.Fatal(err)
	}
	var registry struct {
		Tools map[string]struct {
			InputSchema struct {
				Properties map[string]struct {
					Type string   `json:"type"`
					Enum []string `json:"enum"`
				} `json:"properties"`
				Required []string `json:"required"`
			} `json:"inputSchema"`
			Bindings []struct {
				Property string `json:"property"`
			} `json:"bindings"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(content.registry, &registry); err != nil {
		t.Fatal(err)
	}
	tool, ok := registry.Tools["avenor_message"]
	if !ok {
		t.Fatal("avenor_message is missing")
	}
	properties := tool.InputSchema.Properties
	bindings := make(map[string]bool)
	for _, binding := range tool.Bindings {
		bindings[binding.Property] = true
		if _, ok := properties[binding.Property]; !ok {
			t.Errorf("binding %q has no schema property", binding.Property)
		}
	}
	for name := range properties {
		if !bindings[name] {
			t.Errorf("schema property %q has no binding", name)
		}
	}
	// The router enforces per-action requiredness; this flat schema only
	// requires action and must make each permitted property reachable.
	if !slices.Contains(tool.InputSchema.Required, "action") {
		t.Error("action is not required")
	}
	actions := properties["action"].Enum
	if len(actions) == 0 {
		t.Fatal("action enum is empty")
	}
	contract := messaging.ApplicabilityTable()
	for _, action := range actions {
		entry, ok := contract[action]
		if !ok {
			t.Errorf("action %q is absent from messaging contract", action)
			continue
		}
		for _, name := range entry.Permitted {
			property, ok := properties[name]
			if !ok {
				t.Errorf("action %q permits %q, missing from schema", action, name)
				continue
			}
			if property.Type != entry.Types[name] {
				t.Errorf("action %q property %q has type %q, want %q", action, name, property.Type, entry.Types[name])
			}
			if !bindings[name] {
				t.Errorf("action %q property %q has no binding", action, name)
			}
		}
	}
}

func TestPublishManifestsPrunesOldDigests(t *testing.T) {
	root := t.TempDir()
	content := manifestContent{[]byte("feed"), []byte("registry")}
	current, err := publishManifests(root, content)
	if err != nil {
		t.Fatal(err)
	}
	base := filepath.Dir(filepath.Dir(current.feeds))
	old := filepath.Join(base, strings.Repeat("a", 64))
	fresh := filepath.Join(base, strings.Repeat("b", 64))
	nonHex := filepath.Join(base, "G"+strings.Repeat("0", 63))
	for _, dir := range []string{old, fresh, nonHex} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	past := time.Now().Add(-8 * 24 * time.Hour)
	for _, dir := range []string{old, nonHex, filepath.Dir(current.feeds)} {
		if err := os.Chtimes(dir, past, past); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := publishManifests(root, content); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatalf("old digest remains: %v", err)
	}
	for _, dir := range []string{fresh, nonHex, filepath.Dir(current.feeds)} {
		if _, err := os.Stat(dir); err != nil {
			t.Fatalf("kept digest %s: %v", dir, err)
		}
	}
	if _, err := publishManifests(root, manifestContent{[]byte("another"), []byte("registry")}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Dir(current.feeds)); err != nil {
		t.Fatalf("reused digest pruned: %v", err)
	}
}

func TestPublishManifestsRepublishesAfterPruneRace(t *testing.T) {
	root := t.TempDir()
	content := manifestContent{[]byte("feed"), []byte("registry")}
	paths, err := publishManifests(root, content)
	if err != nil {
		t.Fatal(err)
	}
	original := manifestChtimes
	manifestChtimes = func(path string, atime, mtime time.Time) error {
		manifestChtimes = original
		if err := os.RemoveAll(path); err != nil {
			t.Fatal(err)
		}
		return original(path, atime, mtime)
	}
	t.Cleanup(func() { manifestChtimes = original })
	got, err := publishManifests(root, content)
	if err != nil || got != paths {
		t.Fatalf("republish: %v %v", got, err)
	}
	data, err := os.ReadFile(filepath.Join(got.feeds, "avenor.json"))
	if err != nil || string(data) != "feed" {
		t.Fatalf("republished feed: %q %v", data, err)
	}
}

func TestPublishManifestsIgnoresPruneFailure(t *testing.T) {
	root := t.TempDir()
	content := manifestContent{[]byte("feed"), []byte("registry")}
	current, err := publishManifests(root, content)
	if err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(filepath.Dir(filepath.Dir(current.feeds)), strings.Repeat("a", 64))
	if err := os.Mkdir(old, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(old, "file"), []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-8 * 24 * time.Hour)
	if err := os.Chtimes(old, past, past); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(old, 0500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(old, 0700) })
	if _, err := publishManifests(root, content); err != nil {
		t.Fatalf("unrelated prune failure prevented publication: %v", err)
	}
}

func TestPublishManifestsConcurrent(t *testing.T) {
	root := t.TempDir()
	content, err := renderManifests(root, "http://example.com", "run", "", false)
	if err != nil {
		t.Fatal(err)
	}
	const n = 16
	paths := make(chan manifestPaths, n)
	errors := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); p, e := publishManifests(root, content); paths <- p; errors <- e }()
	}
	wg.Wait()
	close(paths)
	close(errors)
	for e := range errors {
		if e != nil {
			t.Fatal(e)
		}
	}
	var first manifestPaths
	for p := range paths {
		if first.feeds == "" {
			first = p
		}
		if p != first {
			t.Fatalf("different paths: %v %v", p, first)
		}
	}
	entries, err := os.ReadDir(filepath.Join(root, "poo", "manifests"))
	if err != nil || len(entries) != 1 {
		t.Fatalf("entries %v: %v", entries, err)
	}
	other, err := renderManifests(root, "http://example.com", "another", "", false)
	if err != nil {
		t.Fatal(err)
	}
	p, err := publishManifests(root, other)
	if err != nil || p == first {
		t.Fatalf("digest paths: %v %v", p, err)
	}
}

type lineWriter chan []byte

func (w lineWriter) Write(p []byte) (int, error) { w <- append([]byte(nil), p...); return len(p), nil }

func TestFeedInstructionMatchesManifest(t *testing.T) {
	b := broker.New("")
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	defer b.Stop()
	token, _, err := b.EnsureRun("receiver", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = b.EnsureRun("sender", ""); err != nil {
		t.Fatal(err)
	}
	if err = b.SendTo("sender", "receiver", "agent_message", json.RawMessage(`{"id":"ask-id","message":"question","expects_reply":true}`), "ask-id"); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	content, err := renderManifests(root, b.URL(), "receiver", "", false)
	if err != nil {
		t.Fatal(err)
	}
	paths, err := publishManifests(root, content)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := cliregistry.Load(paths.registry)
	if err != nil {
		t.Fatal(err)
	}
	output := make(lineWriter, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		done <- (avenorfeed.Broker{RunID: "receiver", Token: token, BrokerURL: b.URL(), LockDir: filepath.Join(root, "locks"), AsksDir: filepath.Join(root, "asks"), Out: output, Log: os.Stderr, RequestTimeout: 100 * time.Millisecond}).Run(ctx)
	}()
	defer func() { cancel(); <-done }()
	var line []byte
	select {
	case line = <-output:
	case <-time.After(5 * time.Second):
		t.Fatal("feed did not deliver")
	}
	var msg struct {
		Text string `json:"text"`
	}
	if err = json.Unmarshal(line, &msg); err != nil {
		t.Fatal(err)
	}
	start := strings.Index(msg.Text, `{"command":`)
	end := strings.LastIndex(msg.Text, "}.")
	if start < 0 || end < start {
		t.Fatalf("instruction %q", msg.Text)
	}
	var call struct {
		Command string         `json:"command"`
		Args    map[string]any `json:"args"`
	}
	if err = json.Unmarshal([]byte(msg.Text[start:end+1]), &call); err != nil {
		t.Fatal(err)
	}
	// Both forms the note gives must plan to the same reply: the direct
	// avenor_message tool takes the entry's arguments unwrapped, and the
	// call_cli fallback wraps them.
	planReply := func(name string, args map[string]any) {
		t.Helper()
		plan, err := catalog.Plan(name, args)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(plan.Argv, "\n"); !strings.Contains(got, fmt.Sprintf("--reply-to=%s", "ask-id")) || !strings.Contains(got, "--message-stdin") || strings.Contains(got, "--message=") || !strings.Contains(got, "--action=reply") {
			t.Fatal(plan.Argv)
		}
		if plan.Stdin == nil || *plan.Stdin != "..." {
			t.Fatalf("stdin = %v, want the reply text", plan.Stdin)
		}
	}
	planReply(call.Command, call.Args)
	const direct = "call avenor_message with "
	directStart := strings.Index(msg.Text, direct)
	if directStart < 0 {
		t.Fatalf("instruction %q", msg.Text)
	}
	directStart += len(direct)
	directEnd := strings.Index(msg.Text[directStart:], "}.")
	if directEnd < 0 {
		t.Fatalf("instruction %q", msg.Text)
	}
	var directArgs map[string]any
	if err = json.Unmarshal([]byte(msg.Text[directStart:directStart+directEnd+1]), &directArgs); err != nil {
		t.Fatal(err)
	}
	planReply("avenor_message", directArgs)
}

// ptr returns a pointer to its argument, for stdin expectations.
func ptr(s string) *string { return &s }

// Both child types receive messaging and peer discovery. Delegation adds
// commands whose supervisor and parent come from the manifest, outside the
// model's input.
func TestDelegationManifests(t *testing.T) {
	root := t.TempDir()
	leaf, err := renderManifests(root, "http://example.com:80", "rt_leaf", "/tmp/supervisor.sock", false)
	if err != nil {
		t.Fatal(err)
	}
	leafPaths, err := publishManifests(root, leaf)
	if err != nil {
		t.Fatal(err)
	}
	leafCatalog, err := cliregistry.Load(leafPaths.registry)
	if err != nil {
		t.Fatal(err)
	}
	if names := leafCatalog.Names(); !slices.Equal(names, []string{"avenor_group", "avenor_message", "avenor_peers"}) {
		t.Fatalf("leaf tools = %v, want group, message and peers", names)
	}
	if _, err := renderManifests(root, "http://example.com:80", "rt_leaf", "", true); err == nil {
		t.Fatal("a delegating manifest rendered without the supervisor socket its tools address")
	}

	delegating, err := renderManifests(root, "http://example.com:80", "rt_parent", "/tmp/supervisor.sock", true)
	if err != nil {
		t.Fatal(err)
	}
	paths, err := publishManifests(root, delegating)
	if err != nil {
		t.Fatal(err)
	}
	if paths == leafPaths {
		t.Fatal("a delegating manifest reused the leaf manifest's directory")
	}
	catalog, err := cliregistry.Load(paths.registry)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"avenor_group", "avenor_message", "avenor_peers", "avenor_spawn", "avenor_status", "avenor_await", "avenor_result", "avenor_prompt", "avenor_answer_permission"} {
		if !slices.Contains(catalog.Names(), name) {
			t.Fatalf("delegating tools = %v, missing %s", catalog.Names(), name)
		}
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// The parent id is the run the manifest was rendered for, and the socket is
	// the supervisor that run lives on: neither is a model argument.
	for _, tc := range []struct {
		tool string
		args map[string]any
		want []string
	}{
		{"avenor_spawn", map[string]any{"prompt": "work", "dir": "/tmp/work"}, []string{"spawn", "--socket=/tmp/supervisor.sock", "--parent-run-id=rt_parent", "--backend=poo"}},
		{"avenor_status", map[string]any{"runtime": "rt_child"}, []string{"status", "--socket=/tmp/supervisor.sock", "--parent-run-id=rt_parent"}},
		// The cancel entry carries the child's token on stdin, like the answer
		// entry: the supervisor holds the cancel to the token, so the token never
		// appears in argv and a sibling never holds one.
		{"avenor_cancel", map[string]any{"runtime": "rt_child", "cancel_token": "tok_child"}, []string{"cancel", "--socket=/tmp/supervisor.sock", "--parent-run-id=rt_parent", "--cancel-token-stdin", "--runtime=rt_child"}},
		{"avenor_result", map[string]any{"runtime": "rt_child"}, []string{"result", "--socket=/tmp/supervisor.sock", "--parent-run-id=rt_parent"}},
		{"avenor_prompt", map[string]any{"runtime": "rt_child", "prompt": "change course", "mode": "steer", "prompt_token": "tok_child"}, []string{"prompt", "--socket=/tmp/supervisor.sock", "--parent-run-id=rt_parent", "--mode=steer", "--prompt=change course", "--prompt-token-stdin", "--runtime=rt_child"}},
		// The answer entry carries the caller's own run as its parent and the
		// child's token on stdin: the supervisor holds the answer to the token,
		// so the token never appears in argv and a sibling never holds one.
		{"avenor_answer_permission", map[string]any{"answer_token": "tok_child", "runtime": "rt_child", "option": "allow"}, []string{"control", "--socket=/tmp/supervisor.sock", "answer-child-permission", "--answer-token-stdin", "--option=allow", "--runtime=rt_child"}},
		{"avenor_answer_permission", map[string]any{"answer_token": "tok_child", "runtime": "rt_child", "option": "deny", "message": "use the test harness"}, []string{"control", "--socket=/tmp/supervisor.sock", "answer-child-permission", "--answer-token-stdin", "--message=use the test harness", "--option=deny", "--runtime=rt_child"}},
	} {
		plan, err := catalog.Plan(tc.tool, tc.args)
		if err != nil {
			t.Fatalf("%s: %v", tc.tool, err)
		}
		if len(plan.Argv) < 1+len(tc.want) || plan.Argv[0] != exe || !reflect.DeepEqual(plan.Argv[1:1+len(tc.want)], tc.want) {
			t.Fatalf("%s argv = %v, want %v after the executable", tc.tool, plan.Argv, tc.want)
		}
	}

	promptPlan, err := catalog.Plan("avenor_prompt", map[string]any{
		"runtime": "rt_child", "prompt": "change course", "mode": "interrupt", "prompt_token": "tok_child",
	})
	if err != nil {
		t.Fatal(err)
	}
	if promptPlan.Stdin == nil || *promptPlan.Stdin != "tok_child" {
		t.Fatalf("the prompt token does not ride stdin: %v", promptPlan.Stdin)
	}

	answerPlan, err := catalog.Plan("avenor_answer_permission", map[string]any{
		"answer_token": "tok_child", "runtime": "rt_child", "option": "allow",
	})
	if err != nil {
		t.Fatal(err)
	}
	if answerPlan.Stdin == nil || *answerPlan.Stdin != "tok_child" {
		t.Fatalf("the answer token does not ride stdin: %v", answerPlan.Stdin)
	}
	for _, arg := range answerPlan.Argv {
		if strings.Contains(arg, "tok_child") {
			t.Fatalf("the answer token reached argv: %q", arg)
		}
	}

	// The canonical spawn forwards the model and thinking overrides a caller
	// names, so the run-scoped registry does not silently drop them.
	modelPlan, err := catalog.Plan("avenor_spawn", map[string]any{
		"prompt": "work", "dir": "/tmp/work", "model": "openai-codex/gpt-6.2-sol", "thinking": "high",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, flag := range []string{"--model=openai-codex/gpt-6.2-sol", "--thinking=high"} {
		if !slices.Contains(modelPlan.Argv, flag) {
			t.Fatalf("avenor_spawn argv = %v, missing %s", modelPlan.Argv, flag)
		}
	}

	awaitPlan, err := catalog.Plan("avenor_await", map[string]any{"target": "rt_child"})
	if err != nil {
		t.Fatal(err)
	}
	wantAwait := []string{exe, "await", "--socket=/tmp/supervisor.sock", "--until=done", "--print-output", "--format=result", "--timeout=35m", "rt_child"}
	if !reflect.DeepEqual(awaitPlan.Argv, wantAwait) {
		t.Fatalf("avenor_await argv = %v, want %v", awaitPlan.Argv, wantAwait)
	}

	// Delegation is opt-in per child: a plan without the field emits no flag,
	// and one with it emits the bare switch.
	for _, tc := range []struct {
		args map[string]any
		want bool
	}{
		{map[string]any{"prompt": "work", "dir": "/tmp/work"}, false},
		{map[string]any{"prompt": "work", "dir": "/tmp/work", "delegation": true}, true},
		{map[string]any{"prompt": "work", "dir": "/tmp/work", "delegation": false}, false},
	} {
		plan, err := catalog.Plan("avenor_spawn", tc.args)
		if err != nil {
			t.Fatal(err)
		}
		got := slices.Contains(plan.Argv, "--delegation")
		if got != tc.want {
			t.Fatalf("avenor_spawn %v argv = %v, delegation = %v, want %v", tc.args, plan.Argv, got, tc.want)
		}
	}

	// The fixed coordinates are not reachable from a tool argument.
	for _, args := range []map[string]any{
		{"prompt": "work", "dir": "/tmp/work", "parent_run_id": "rt_other"},
		{"prompt": "work", "dir": "/tmp/work", "socket": "/tmp/other.sock"},
		{"prompt": "work", "dir": "/tmp/work", "backend": "pi"},
		{"prompt": "work", "dir": "/tmp/work", "placement": "review-ro"},
	} {
		if _, err := catalog.Plan("avenor_spawn", args); err == nil {
			t.Fatalf("avenor_spawn accepted a forged coordinate: %v", args)
		}
	}
}

func TestDelegationManifestAdvertisesPlacements(t *testing.T) {
	root := t.TempDir()
	choices := []runtime.Placement{
		{ID: "review-ro", Description: `Read the "review" checkout`},
		{ID: "edit-rw", Description: "Edit the selected worktree"},
	}
	leaf, err := renderManifests(root, "http://example.com:80", "rt_leaf", "/tmp/supervisor.sock", false, choices...)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(leaf.registry), "avenor_spawn") {
		t.Fatal("configured wrapper choices enabled delegation for a leaf")
	}
	content, err := renderManifests(root, "http://example.com:80", "rt_parent", "/tmp/supervisor.sock", true, choices...)
	if err != nil {
		t.Fatal(err)
	}
	paths, err := publishManifests(root, content)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := cliregistry.Load(paths.registry)
	if err != nil {
		t.Fatal(err)
	}
	var schema struct {
		Properties map[string]struct {
			Type        string
			Description string
			Enum        []string
		}
		Required []string
	}
	for _, tool := range cliregistry.NewCall(catalog).Tools() {
		spec := tool.Spec()
		if spec.Name == "avenor_spawn" {
			if err := json.Unmarshal(spec.Schema, &schema); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	field := schema.Properties["placement"]
	if field.Type != "string" || !slices.Equal(field.Enum, []string{"review-ro", "edit-rw"}) ||
		slices.Contains(schema.Required, "placement") {
		t.Fatalf("spawn schema does not offer an optional string enum: %+v", schema)
	}
	for _, choice := range choices {
		if !strings.Contains(field.Description, choice.ID+": "+choice.Description) {
			t.Fatalf("description %q omits %q", field.Description, choice.Description)
		}
	}

	for _, tc := range []struct {
		id   string
		flag string
	}{
		{"review-ro", "--placement=review-ro"},
		{"", ""},
		{"unknown", ""},
	} {
		args := map[string]any{"prompt": "work", "dir": "/tmp/work"}
		if tc.id != "" {
			args["placement"] = tc.id
		}
		plan, err := catalog.Plan("avenor_spawn", args)
		if tc.id == "unknown" {
			if err == nil {
				t.Fatal("unknown placement passed Poo tool validation")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		var flag string
		for _, arg := range plan.Argv {
			if strings.HasPrefix(arg, "--placement") {
				flag = arg
			}
		}
		if flag != tc.flag || !slices.Contains(plan.Argv, "--dir=/tmp/work") {
			t.Fatalf("spawn plan = %v, want placement flag %q and original directory", plan.Argv, tc.flag)
		}
	}
}
