package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/sdougbrown/avenor/internal/manifest"
	poofeed "github.com/sdougbrown/poo/feed"
	"github.com/sdougbrown/poo/tool/cliregistry"
)

type renderedFeed struct {
	Version int `json:"version"`
	Feeds   map[string]struct {
		Command []string          `json:"command"`
		Env     map[string]string `json:"env"`
	} `json:"feeds"`
}

type renderedTool struct {
	Command []string          `json:"command"`
	Env     map[string]string `json:"env"`
	Timeout string            `json:"timeout"`
	Schema  struct {
		Properties map[string]any `json:"properties"`
		Required   []string       `json:"required"`
	} `json:"inputSchema"`
	Bindings []struct {
		Property string `json:"property"`
		Style    string `json:"style"`
		Flag     string `json:"flag"`
	} `json:"bindings"`
}

type renderedRegistry struct {
	Version int                     `json:"version"`
	Tools   map[string]renderedTool `json:"tools"`
}

// renderManifest runs one manifest verb and returns its raw stdout.
func renderManifest(t *testing.T, args ...string) []byte {
	t.Helper()
	var stdout, stderr bytes.Buffer
	if code := runDeclared(append([]string{"manifest"}, args...), &stdout, &stderr); code != 0 {
		t.Fatalf("manifest %v exit = %d, stderr = %s", args, code, &stderr)
	}
	return stdout.Bytes()
}

func decodeFeed(t *testing.T, data []byte) renderedFeed {
	t.Helper()
	var feed renderedFeed
	if err := json.Unmarshal(data, &feed); err != nil {
		t.Fatalf("feed is not valid JSON: %v\n%s", err, data)
	}
	if feed.Version != 1 {
		t.Fatalf("feed version = %d, want 1", feed.Version)
	}
	return feed
}

func decodeRegistry(t *testing.T, data []byte) renderedRegistry {
	t.Helper()
	var registry renderedRegistry
	if err := json.Unmarshal(data, &registry); err != nil {
		t.Fatalf("registry is not valid JSON: %v\n%s", err, data)
	}
	if registry.Version != 1 {
		t.Fatalf("registry version = %d, want 1", registry.Version)
	}
	return registry
}

func TestManifestFeedBoundConversation(t *testing.T) {
	feed := decodeFeed(t, renderManifest(t, "feed", "--bind-host", "poo"))
	entry, ok := feed.Feeds["avenor-inbox"]
	if !ok {
		t.Fatalf("feed = %+v, want avenor-inbox", feed)
	}
	if want := []string{"avenor", "feed", "broker"}; !reflect.DeepEqual(entry.Command, want) {
		t.Fatalf("feed command = %v, want %v", entry.Command, want)
	}
	wantEnv := map[string]string{"AVENOR_BIND_HOST": "poo", "AVENOR_BIND_SESSION": sessionIDReference}
	if !reflect.DeepEqual(entry.Env, wantEnv) {
		t.Fatalf("feed env = %v, want %v", entry.Env, wantEnv)
	}
}

func TestManifestFeedObserveAsksPooForItsObserverSocket(t *testing.T) {
	entry := decodeFeed(t, renderManifest(t, "feed", "--bind-host", "poo", "--observe")).Feeds["avenor-inbox"]
	if got := entry.Env[envPooObserveSocket]; got != observeSocketReference {
		t.Fatalf("feed env = %v, want %s=%s", entry.Env, envPooObserveSocket, observeSocketReference)
	}
	var stdout, stderr bytes.Buffer
	if code := runDeclared([]string{"manifest", "feed", "--broker-env", "--observe"}, &stdout, &stderr); code == 0 {
		t.Fatalf("--observe without a poo binding rendered %s", &stdout)
	}
}

func TestManifestFeedCarriesAttachmentAndParentBroker(t *testing.T) {
	data := renderManifest(t, "feed",
		"--bind-host", "poo",
		"--parent-broker-env",
		"--socket", "/run/conversation.sock",
		"--lock-dir", "/state/locks",
		"--asks-dir", "/state/asks",
	)
	feed := decodeFeed(t, data)
	entry := feed.Feeds["avenor-inbox"]
	wantCommand := []string{"avenor", "feed", "broker", "--socket=/run/conversation.sock", "--lock-dir=/state/locks", "--asks-dir=/state/asks"}
	if !reflect.DeepEqual(entry.Command, wantCommand) {
		t.Fatalf("feed command = %v, want %v", entry.Command, wantCommand)
	}
	path := filepath.Join(t.TempDir(), "avenor.json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	set, err := poofeed.Load(path)
	if err != nil {
		t.Fatalf("poo rejects the feed manifest: %v", err)
	}
	for _, tc := range []struct {
		name string
		host map[string]string
	}{
		{name: "standalone"},
		{name: "parent broker", host: map[string]string{
			"AVENOR_PARENT_BROKER_URL":   "http://127.0.0.1:8787",
			"AVENOR_PARENT_BROKER_TOKEN": "test-parent-token",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, err := set.Specs()[0].ResolveEnvScoped(func(name string) (string, bool) {
				value, present := tc.host[name]
				return value, present
			}, func(scope, name string) (string, error) {
				if scope != "session" || name != "id" {
					t.Fatalf("unexpected scoped reference %s:%s", scope, name)
				}
				return "poo-session", nil
			})
			if err != nil {
				t.Fatal(err)
			}
			want := []string{"AVENOR_BIND_HOST=poo", "AVENOR_BIND_SESSION=poo-session"}
			for name, value := range tc.host {
				want = append(want, name+"="+value)
			}
			slices.Sort(env)
			slices.Sort(want)
			if !slices.Equal(env, want) {
				t.Fatalf("resolved env = %v, want %v", env, want)
			}
		})
	}
}

func TestManifestFeedTopLevelAddsPeerModeAndClientConfig(t *testing.T) {
	data := renderManifest(t, "feed", "--bind-host", "poo", "--top-level")
	feed := decodeFeed(t, data)
	entry := feed.Feeds["avenor-inbox"]
	wantCommand := []string{"avenor", "feed", "broker", "--top-level"}
	if !reflect.DeepEqual(entry.Command, wantCommand) {
		t.Fatalf("feed command = %v, want %v", entry.Command, wantCommand)
	}
	if entry.Env["AVENOR_CLIENT_CONFIG"] != "env?:AVENOR_CLIENT_CONFIG" {
		t.Fatalf("client config env = %q", entry.Env["AVENOR_CLIENT_CONFIG"])
	}
	if _, ok := entry.Env["AVENOR_PARENT_BROKER_URL"]; ok {
		t.Fatal("top-level feed also carried the legacy parent broker env")
	}
}

func TestManifestFeedBrokerEnvironment(t *testing.T) {
	feed := decodeFeed(t, renderManifest(t, "feed", "--broker-env"))
	entry := feed.Feeds["avenor-inbox"]
	wantEnv := map[string]string{
		"AVENOR_BROKER_URL":   "env:AVENOR_BROKER_URL",
		"AVENOR_RUN_ID":       "env:AVENOR_RUN_ID",
		"AVENOR_BROKER_TOKEN": "env:AVENOR_BROKER_TOKEN",
	}
	if !reflect.DeepEqual(entry.Env, wantEnv) {
		t.Fatalf("feed env = %v, want the broker trio", entry.Env)
	}
	for _, unwanted := range []string{"AVENOR_BIND_HOST", "AVENOR_BIND_SESSION"} {
		if _, ok := entry.Env[unwanted]; ok {
			t.Errorf("feed env carries %s in --broker-env mode", unwanted)
		}
	}
}

func TestManifestAttachmentRefusals(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"neither", []string{"feed"}, "--bind-host or --broker-env is required"},
		{"both", []string{"feed", "--bind-host", "poo", "--broker-env"}, "--bind-host and --broker-env are mutually exclusive"},
		{"registry neither", []string{"cli-registry"}, "--bind-host or --broker-env is required"},
		{"registry delegation alone", []string{"cli-registry", "--delegation"}, "--bind-host or --broker-env is required"},
		{"registry broker env with delegation", []string{"cli-registry", "--broker-env", "--delegation"}, "--delegation requires bind coordinates"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := runDeclared(append([]string{"manifest"}, tc.args...), &stdout, &stderr); code != 2 {
				t.Fatalf("exit = %d, want usage exit 2; stderr = %s", code, &stderr)
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("stderr = %q, want %q", stderr.String(), tc.want)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want nothing on a usage refusal", stdout.String())
			}
		})
	}
}

func TestManifestCLIRegistryModelFacingSchemas(t *testing.T) {
	var registry struct {
		Tools map[string]struct {
			Schema map[string]any `json:"inputSchema"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(renderManifest(t, "cli-registry", "--bind-host", "poo", "--delegation"), &registry); err != nil {
		t.Fatal(err)
	}
	for name, tool := range registry.Tools {
		for property, value := range tool.Schema["properties"].(map[string]any) {
			description, _ := value.(map[string]any)["description"].(string)
			if strings.TrimSpace(description) == "" {
				t.Errorf("%s property %s has no description", name, property)
			}
		}
	}
	for _, name := range []string{"avenor_group", "avenor_message", "avenor_peers"} {
		schema := registry.Tools[name].Schema
		for _, key := range []string{"$schema", "$id", "title", "description"} {
			if _, ok := schema[key]; ok {
				t.Errorf("%s schema contains %s", name, key)
			}
		}
	}
	properties := registry.Tools["avenor_message"].Schema["properties"].(map[string]any)
	actions := properties["action"].(map[string]any)["enum"]
	if !reflect.DeepEqual(actions, []any{"tell", "ask", "reply", "withdraw"}) {
		t.Errorf("message actions = %v", actions)
	}
	for _, name := range []string{"idempotency_key", "label", "payload"} {
		if _, ok := properties[name]; ok {
			t.Errorf("message schema exposes unsupported property %s", name)
		}
	}
	for _, value := range properties {
		description, _ := value.(map[string]any)["description"].(string)
		for _, forbidden := range []string{"resume", "control", "Prior run"} {
			if strings.Contains(strings.ToLower(description), strings.ToLower(forbidden)) {
				t.Errorf("message property description exposes unsupported action: %q", description)
			}
		}
	}
}

func TestManifestCLIRegistryMessagingByDefault(t *testing.T) {
	registry := decodeRegistry(t, renderManifest(t, "cli-registry", "--bind-host", "poo"))
	if names := sortedToolNames(registry); !reflect.DeepEqual(names, []string{"avenor_group", "avenor_message", "avenor_peers"}) {
		t.Fatalf("tools = %v, want group, message and peers", names)
	}
	message := registry.Tools["avenor_message"]
	if want := []string{"avenor", "message"}; !reflect.DeepEqual(message.Command, want) {
		t.Fatalf("message command = %v, want %v", message.Command, want)
	}
	wantEnv := map[string]string{"AVENOR_BIND_HOST": "poo", "AVENOR_BIND_SESSION": sessionIDReference}
	if !reflect.DeepEqual(message.Env, wantEnv) {
		t.Fatalf("message env = %v, want %v", message.Env, wantEnv)
	}
	if message.Timeout != manifest.MessageTimeout().String() {
		t.Fatalf("message timeout = %q", message.Timeout)
	}
	peers := registry.Tools["avenor_peers"]
	if !reflect.DeepEqual(peers.Command, []string{"avenor", "peers"}) || !reflect.DeepEqual(peers.Env, wantEnv) {
		t.Fatalf("peers must address the same conversation as message: argv=%v env=%v", peers.Command, peers.Env)
	}
}

func TestManifestCLIRegistryDelegationBound(t *testing.T) {
	data := renderManifest(t, "cli-registry", "--bind-host", "poo", "--delegation")
	registry := decodeRegistry(t, data)
	want := []string{"avenor_answer_permission", "avenor_await", "avenor_cancel", "avenor_group", "avenor_message", "avenor_peers", "avenor_prompt", "avenor_result", "avenor_spawn", "avenor_status"}
	if names := sortedToolNames(registry); !reflect.DeepEqual(names, want) {
		t.Fatalf("tools = %v, want %v", names, want)
	}
	wantEnv := map[string]string{"AVENOR_BIND_HOST": "poo", "AVENOR_BIND_SESSION": sessionIDReference}
	for name, tool := range registry.Tools {
		if !reflect.DeepEqual(tool.Env, wantEnv) {
			t.Errorf("%s env = %v, want the bind coordinates", name, tool.Env)
		}
	}
	spawn := registry.Tools["avenor_spawn"]
	if want := []string{"avenor", "spawn"}; !reflect.DeepEqual(spawn.Command, want) {
		t.Fatalf("spawn command = %v, want %v", spawn.Command, want)
	}
	for _, forbidden := range []string{"--backend=poo", "--parent-run-id="} {
		if slices.ContainsFunc(spawn.Command, func(arg string) bool { return strings.HasPrefix(arg, forbidden) }) {
			t.Fatalf("spawn command %v hardcodes %s", spawn.Command, forbidden)
		}
	}
	// The model-facing spawn forwards both overrides; the run-scoped manifest
	// used to drop them, so they are the canonical surface now.
	for _, property := range []string{"model", "thinking"} {
		if _, ok := spawn.Schema.Properties[property]; !ok {
			t.Errorf("spawn schema is missing %q", property)
		}
		if !hasBinding(spawn, property) {
			t.Errorf("spawn schema property %q has no binding", property)
		}
	}
	if got := registry.Tools["avenor_answer_permission"].Command; !reflect.DeepEqual(got, []string{"avenor", "control", "answer-child-permission"}) {
		t.Fatalf("answer command = %v, want avenor control answer-child-permission", got)
	}
	// Every emitted entry names the fixed supervisor, not just the commands
	// asserted individually above.
	socket := "/run/conversation.sock"
	socketed := decodeRegistry(t, renderManifest(t, "cli-registry", "--bind-host", "poo", "--socket", socket, "--delegation"))
	for _, name := range want {
		tool := socketed.Tools[name]
		if !slices.Contains(tool.Command, "--socket="+socket) {
			t.Errorf("%s command = %v, missing --socket=%s", name, tool.Command, socket)
		}
	}

	binDir := t.TempDir()
	stub := filepath.Join(binDir, "avenor")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	path := filepath.Join(t.TempDir(), "avenor.json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	catalog, err := cliregistry.Load(path)
	if err != nil {
		t.Fatalf("poo rejects the CLI-registry manifest: %v", err)
	}
	plan, err := catalog.Plan("avenor_spawn", map[string]any{
		"prompt": "work", "dir": "/work", "model": "openai-codex/gpt-6.2-sol", "thinking": "high",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, flag := range []string{"--model=openai-codex/gpt-6.2-sol", "--thinking=high"} {
		if !slices.Contains(plan.Argv, flag) {
			t.Errorf("spawn argv = %v, missing %s", plan.Argv, flag)
		}
	}
	cancel, err := catalog.Plan("avenor_cancel", map[string]any{"runtime": "rt_child", "cancel_token": "tok_child"})
	if err != nil || !slices.Equal(cancel.Argv[1:], []string{"cancel", "--cancel-token-stdin", "--runtime=rt_child"}) {
		t.Fatalf("cancel plan = %v, %v", cancel, err)
	}
	if cancel.Stdin == nil || *cancel.Stdin != "tok_child" {
		t.Fatalf("the cancel token does not ride stdin: %v", cancel.Stdin)
	}
	answer, err := catalog.Plan("avenor_answer_permission", map[string]any{
		"answer_token": "tok_child", "runtime": "rt_child", "option": "allow",
	})
	if err != nil {
		t.Fatal(err)
	}
	if answer.Stdin == nil || *answer.Stdin != "tok_child" {
		t.Fatalf("answer token does not ride stdin: %v", answer.Stdin)
	}
	await, err := catalog.Plan("avenor_await", map[string]any{"target": "rt_child"})
	if err != nil {
		t.Fatal(err)
	}
	wantAwait := []string{"avenor", "await", "--until=done", "--print-output", "--format=result", "--timeout=35m", "rt_child"}
	// The loader resolves the manifest's bare executable against PATH, so only
	// the arguments are compared literally.
	if len(await.Argv) != len(wantAwait) || !reflect.DeepEqual(await.Argv[1:], wantAwait[1:]) {
		t.Fatalf("await argv = %v, want %v", await.Argv, wantAwait)
	}
	message, err := catalog.Plan("avenor_message", map[string]any{"action": "ask", "target": "peer", "message": "question", "timeout_ms": 1000})
	if err != nil {
		t.Fatal(err)
	}
	for _, flag := range []string{"--action=ask", "--target=peer", "--timeout-ms=1000", "--message-stdin"} {
		if !slices.Contains(message.Argv, flag) {
			t.Errorf("message argv = %v, missing %s", message.Argv, flag)
		}
	}
	if message.Stdin == nil || *message.Stdin != "question" {
		t.Errorf("message stdin = %v, want question", message.Stdin)
	}
	list, err := catalog.Plan("avenor_peers", map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(list.Argv[1:], []string{"peers"}) {
		t.Fatalf("default peers argv = %v, want no action or filters", list.Argv)
	}
	peers, err := catalog.Plan("avenor_peers", map[string]any{"action": "search", "query": "-release work", "harness": "poo"})
	if err != nil {
		t.Fatal(err)
	}
	for _, flag := range []string{"--action=search", "--query=-release work", "--harness=poo"} {
		if !slices.Contains(peers.Argv, flag) {
			t.Errorf("peers argv = %v, missing %s", peers.Argv, flag)
		}
	}
}

func TestManifestCLIRegistryBrokerEnvironment(t *testing.T) {
	registry := decodeRegistry(t, renderManifest(t, "cli-registry", "--broker-env"))
	if names := sortedToolNames(registry); !reflect.DeepEqual(names, []string{"avenor_group", "avenor_message", "avenor_peers"}) {
		t.Fatalf("tools = %v, want group, message and peers", names)
	}
	wantEnv := map[string]string{
		"AVENOR_BROKER_URL":   "env:AVENOR_BROKER_URL",
		"AVENOR_RUN_ID":       "env:AVENOR_RUN_ID",
		"AVENOR_BROKER_TOKEN": "env:AVENOR_BROKER_TOKEN",
	}
	message := registry.Tools["avenor_message"]
	if !reflect.DeepEqual(message.Env, wantEnv) {
		t.Fatalf("message env = %v, want the broker trio", message.Env)
	}
	if got := message.Command; !reflect.DeepEqual(got, []string{"avenor", "message"}) {
		t.Fatalf("message command = %v", got)
	}
}

func TestManifestExecutableAndSocketOverride(t *testing.T) {
	feed := decodeFeed(t, renderManifest(t, "feed", "--bind-host", "poo", "--executable", "/opt/avenor", "--socket", "/run/s.sock"))
	entry := feed.Feeds["avenor-inbox"]
	if entry.Command[0] != "/opt/avenor" || !slices.Contains(entry.Command, "--socket=/run/s.sock") {
		t.Fatalf("feed command = %v, want /opt/avenor with the fixed socket", entry.Command)
	}
	registry := decodeRegistry(t, renderManifest(t, "cli-registry", "--bind-host", "poo", "--executable", "/opt/avenor", "--socket", "/run/s.sock", "--delegation"))
	if got := registry.Tools["avenor_spawn"].Command; !reflect.DeepEqual(got, []string{"/opt/avenor", "spawn", "--socket=/run/s.sock"}) {
		t.Fatalf("spawn command = %v", got)
	}
	if got := registry.Tools["avenor_answer_permission"].Command; !reflect.DeepEqual(got, []string{"/opt/avenor", "control", "--socket=/run/s.sock", "answer-child-permission"}) {
		t.Fatalf("answer command = %v", got)
	}
	if got := registry.Tools["avenor_message"].Command; !reflect.DeepEqual(got, []string{"/opt/avenor", "message", "--socket=/run/s.sock"}) {
		t.Fatalf("message command = %v", got)
	}
}

func sortedToolNames(registry renderedRegistry) []string {
	names := make([]string, 0, len(registry.Tools))
	for name := range registry.Tools {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func hasBinding(tool renderedTool, property string) bool {
	for _, binding := range tool.Bindings {
		if binding.Property == property {
			return true
		}
	}
	return false
}
