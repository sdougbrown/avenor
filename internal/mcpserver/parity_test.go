package mcpserver

import (
	"context"
	"encoding/json"
	"reflect"
	"sort"
	"strings"
	"testing"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/sdougbrown/avenor/internal/spawnselection"
)

// tsToolNames lists the unprefixed owner-surface tool names the shared contract
// defines, which the TypeScript MCP server adopts in slice 15 of the 356 stack.
// TestToolNameParity checks this Go server's own registration against this list,
// not against the TypeScript source.
//
// The owner MCP surface registers the unprefixed contract names, while the child
// channel servers publish avenor_message/avenor_peers into their backends' own
// tool namespace and keep the prefix, and the extension surfaces keep the prefix
// because they share a flat namespace.
var tsToolNames = []string{
	"spawn",
	"status",
	"result",
	"answer_permission",
	"message",
	"peers",
	"group",
	"events",
	"kill",
	"prompt",
	"shutdown",
	"workflow",
}

func TestToolNameParity(t *testing.T) {
	s, err := NewServer(Options{
		Transport:     "stdio",
		NoAutostart:   true,
		ControlClient: &fakeClient{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	wanted := append([]string{}, tsToolNames...)
	wantedSet := make(map[string]bool, len(wanted))
	for _, n := range wanted {
		wantedSet[n] = true
	}

	// Query registered tool names from the actual server instance.
	registeredNames := make(map[string]bool)
	for _, name := range s.RegisteredToolNames() {
		registeredNames[name] = true
	}

	if len(registeredNames) != len(wanted) {
		t.Errorf("registered tool count %d != expected %d", len(registeredNames), len(wanted))
	}

	for _, name := range wanted {
		if !registeredNames[name] {
			t.Errorf("registered tools missing tool: %s", name)
		}
	}

	// Also verify no tools are registered outside the union of the TS reference
	// and the Go-only workflow surface.
	for name := range registeredNames {
		if !wantedSet[name] {
			t.Errorf("registered tool not in TS reference or workflow surface: %s", name)
		}
	}
}

// TestSchemaFieldParity verifies the required/optional field contracts for
// each Go MCP tool's input schema. The shared fields match the TypeScript
// reference; Go-only fields are intentionally covered by the Go expectations.
//
// The Go struct definitions (spawnArgs, statusArgs, etc.) encode these
// contracts via json and jsonschema struct tags. This test verifies both
// the property names and the required fields match the expected contracts.
func TestSchemaFieldParity(t *testing.T) {
	t.Run("spawn", func(t *testing.T) {
		// spawnArgs — dir is required.
		// agent and model are independently optional; omitting both uses runtime defaults.
		// All remaining fields are optional.
		allowed := []string{"agent", "dir", "prompt", "prompt_file", "label", "timeout", "model", "thinking", "backend", "roster_file", "roster_entry", "server_url", "supervisor_id", "idempotency_key", "launch_wrapper", "auto_approve", "persist_sessions", "messaging", "delegation", "park"}
		required := []string{"dir"}
		assertFields(t, "spawnArgs", allowed, required)
	})

	t.Run("status", func(t *testing.T) {
		// statusArgs — all optional: run_id, view, wait_for, timeout, supervisor_id
		allowed := []string{"run_id", "view", "wait_for", "timeout", "supervisor_id"}
		assertFields(t, "statusArgs", allowed, nil)
	})

	t.Run("result", func(t *testing.T) {
		// resultArgs — required: run_id; optional: wait, timeout, supervisor_id
		allowed := []string{"run_id", "wait", "timeout", "supervisor_id"}
		required := []string{"run_id"}
		assertFields(t, "resultArgs", allowed, required)
	})

	t.Run("answer_permission", func(t *testing.T) {
		// permissionArgs — required: run_id, option_id
		// optional: request_id, supervisor_id, message
		allowed := []string{"run_id", "option_id", "request_id", "supervisor_id", "message"}
		required := []string{"run_id", "option_id"}
		assertFields(t, "permissionArgs", allowed, required)
	})

	t.Run("events", func(t *testing.T) {
		// eventsArgs — required: run_id
		// optional: types, limit, after_seq, supervisor_id
		allowed := []string{"run_id", "types", "limit", "after_seq", "supervisor_id"}
		required := []string{"run_id"}
		assertFields(t, "eventsArgs", allowed, required)
	})

	t.Run("kill", func(t *testing.T) {
		// killArgs — required: run_id; optional: supervisor_id
		allowed := []string{"run_id", "supervisor_id"}
		required := []string{"run_id"}
		assertFields(t, "killArgs", allowed, required)
	})

	t.Run("prompt", func(t *testing.T) {
		// promptArgs — required: run_id, prompt; optional: mode, supervisor_id
		allowed := []string{"run_id", "prompt", "mode", "supervisor_id"}
		required := []string{"run_id", "prompt"}
		assertFields(t, "promptArgs", allowed, required)
	})

	t.Run("shutdown", func(t *testing.T) {
		// shutdownArgs — all optional: supervisor_id, force
		allowed := []string{"supervisor_id", "force"}
		assertFields(t, "shutdownArgs", allowed, nil)
	})

}

// assertFields verifies that the Go struct's JSON fields match the
// expected allowed/required fields. It builds JSON objects and unmarshals
// them into the struct to confirm field mapping.
func loadConformanceCases(t *testing.T) []spawnselection.ConformanceCase {
	t.Helper()
	cases, err := spawnselection.LoadConformanceCases("../../schemas/spawn_selection.conformance.json")
	if err != nil {
		t.Fatalf("load conformance fixture: %v", err)
	}
	if len(cases) == 0 {
		t.Fatal("conformance fixture has no cases")
	}
	return cases
}

func TestSpawnSelectorParity(t *testing.T) {
	// The Go MCP server is a strict raw boundary. Drive it through the same
	// shared conformance fixture (ValidateJSON rejects unknown selector keys)
	// as packages/core/src/spawn-selection.test.ts so both share one fixture.
	for _, c := range loadConformanceCases(t) {
		t.Run(c.Name, func(t *testing.T) {
			err := spawnselection.ValidateJSON(c.Input, c.RosterConfigured)
			if (err != nil) == c.Valid {
				t.Fatalf("ValidateJSON() error = %v, want valid=%v", err, c.Valid)
			}
		})
	}
}

// TestSpawnArgsRejectsUnknownKeys verifies the Go MCP spawn tool is a strict
// raw boundary: unknown/deferred/misspelled keys (including selector look-alikes)
// are rejected while every declared provider option remains accepted.
//
// Rejection cases are driven from the shared conformance fixture's strictOnly
// cases so the test stays in lockstep with the fixture. Strict-only cases may
// carry keys that are known spawnArgs provider options (e.g. thinking) — those
// are accepted at the raw boundary and only rejected later by selector
// validation. Cases with truly unknown keys (system, rosterFile) must be
// rejected by spawnArgs.UnmarshalJSON.
func TestSpawnArgsRejectsUnknownKeys(t *testing.T) {
	knownFields := knownSpawnArgsFieldSet()
	for _, c := range loadConformanceCases(t) {
		if !c.StrictOnly {
			continue
		}
		t.Run(c.Name, func(t *testing.T) {
			var args spawnArgs
			err := json.Unmarshal(c.Input, &args)

			// Determine whether the input contains only known spawnArgs fields.
			var raw map[string]json.RawMessage
			if e := json.Unmarshal(c.Input, &raw); e != nil {
				t.Errorf("parse input: %v", e)
				return
			}
			hasUnknown := false
			for key := range raw {
				if !knownFields[key] {
					hasUnknown = true
					break
				}
			}
			if hasUnknown && err == nil {
				t.Errorf("spawnArgs accepted unknown key in: %s", c.Input)
			}
			if !hasUnknown && err != nil {
				t.Errorf("spawnArgs rejected known-key input: %s: %v", c.Input, err)
			}
		})
	}

	// The old name is not silently accepted: a client written against the
	// pre-0.47.0 contract sends repo_dir, and the strict decoder refuses it
	// instead of spawning a run with no directory.
	t.Run("renamed dir field", func(t *testing.T) {
		var args spawnArgs
		if err := json.Unmarshal([]byte(`{"repo_dir":"/tmp/r"}`), &args); err == nil {
			t.Error("spawnArgs accepted repo_dir, which 0.47.0 renamed to dir")
		}
		if err := json.Unmarshal([]byte(`{"dir":"/tmp/r"}`), &args); err != nil {
			t.Errorf("spawnArgs rejected dir: %v", err)
		}
	})

	// Mixed input: a known provider option coexisting with an unknown key must
	// still be rejected — the strict boundary does not relax for familiar keys.
	t.Run("known plus unknown key", func(t *testing.T) {
		var args spawnArgs
		data := `{"dir":"/tmp/r","thinking":"high","system":"deferred"}`
		if err := json.Unmarshal([]byte(data), &args); err == nil {
			t.Errorf("spawnArgs accepted unknown key alongside known field: %s", data)
		}
	})

	// Declared provider-specific options must remain accepted — asserted
	// individually so a failure names the exact field.
	acceptedIndividual := []struct {
		name string
		data string
	}{
		{"dir only", `{"dir":"/tmp/r"}`},
		{"agent", `{"dir":"/tmp/r","agent":"reviewer"}`},
		{"model", `{"dir":"/tmp/r","model":"provider/model"}`},
		{"backend", `{"dir":"/tmp/r","backend":"opencode-acp"}`},
		{"roster_file", `{"dir":"/tmp/r","roster_file":"/repo/r.json"}`},
		{"roster_entry", `{"dir":"/tmp/r","roster_entry":"planner"}`},
		{"prompt", `{"dir":"/tmp/r","prompt":"hi"}`},
		{"prompt_file", `{"dir":"/tmp/r","prompt_file":"/tmp/p"}`},
		{"label", `{"dir":"/tmp/r","label":"l"}`},
		{"timeout", `{"dir":"/tmp/r","timeout":"5m"}`},
		{"thinking", `{"dir":"/tmp/r","thinking":"high"}`},
		{"server_url", `{"dir":"/tmp/r","server_url":"http://x"}`},
		{"supervisor_id", `{"dir":"/tmp/r","supervisor_id":"s"}`},
		{"auto_approve", `{"dir":"/tmp/r","auto_approve":true}`},
		{"park opt-out", `{"dir":"/tmp/r","park":false}`},
		// Combined: all provider options together to verify no interactions
		// cause unexpected rejection.
		{"all provider options", `{"dir":"/tmp/r","agent":"reviewer","model":"provider/model","backend":"opencode-acp","prompt":"hi","prompt_file":"/tmp/p","label":"l","timeout":"5m","thinking":"high","server_url":"http://x","supervisor_id":"s","auto_approve":true}`},
	}
	for _, tt := range acceptedIndividual {
		t.Run("accepts/"+tt.name, func(t *testing.T) {
			var args spawnArgs
			if err := json.Unmarshal([]byte(tt.data), &args); err != nil {
				t.Errorf("spawnArgs rejected %s: %v", tt.name, err)
			}
		})
	}

	// The go-sdk decodes raw tool arguments into the typed struct through the
	// same json.Unmarshaler contract exercised above (segmentio/encoding/json
	// and encoding/json both honor UnmarshalJSON), so the strict boundary holds
	// on the real wire path, not just under encoding/json.
}

// knownSpawnArgsFieldSet derives the accepted JSON field names from the
// spawnArgs struct tags so the set stays in sync with the struct definition.
func knownSpawnArgsFieldSet() map[string]bool {
	set := make(map[string]bool)
	t := reflect.TypeOf(spawnArgs{})
	for i := 0; i < t.NumField(); i++ {
		tag := t.Field(i).Tag.Get("json")
		name := strings.Split(tag, ",")[0]
		if name != "" && name != "-" {
			set[name] = true
		}
	}
	return set
}

func assertFields(t *testing.T, structName string, allowed, required []string) {
	t.Helper()

	// Build a JSON object with all allowed fields to verify they unmarshal
	// without error into the struct.
	obj := make(map[string]any)
	for _, f := range allowed {
		if f == "auto_approve" || f == "wait" || f == "persist_sessions" || f == "messaging" || f == "delegation" || f == "park" {
			obj[f] = true
			continue
		}
		if f == "launch_wrapper" {
			obj[f] = []string{"test"}
			continue
		}
		obj[f] = "test"
	}
	data, err := json.Marshal(obj)
	if err != nil {
		t.Fatalf("%s: marshal: %v", structName, err)
	}

	switch structName {
	case "spawnArgs":
		var a spawnArgs
		if err := json.Unmarshal(data, &a); err != nil {
			t.Fatalf("%s: unmarshal: %v", structName, err)
		}
		// Verify required fields are populated
		if a.Agent != "test" {
			t.Errorf("%s: agent not populated", structName)
		}
		if a.RosterFile != "test" || a.RosterEntry != "test" {
			t.Errorf("%s: roster selector fields not populated", structName)
		}
		if a.Dir != "test" {
			t.Errorf("%s: dir not populated", structName)
		}
		if !a.AutoApprove {
			t.Errorf("%s: auto_approve not populated", structName)
		}
		if a.PersistSession == nil || !*a.PersistSession {
			t.Errorf("%s: persist_sessions not populated", structName)
		}
		if a.Park == nil || !*a.Park {
			t.Errorf("%s: park not populated", structName)
		}
		if !reflect.DeepEqual(a.LaunchWrapper, []string{"test"}) {
			t.Errorf("%s: launch_wrapper not populated: %v", structName, a.LaunchWrapper)
		}
	case "statusArgs":
		var a statusArgs
		if err := json.Unmarshal(data, &a); err != nil {
			t.Fatalf("%s: unmarshal: %v", structName, err)
		}
	case "resultArgs":
		var a resultArgs
		if err := json.Unmarshal(data, &a); err != nil {
			t.Fatalf("%s: unmarshal: %v", structName, err)
		}
		if a.RunID != "test" || a.Wait == nil || !*a.Wait {
			t.Errorf("%s: fields not populated correctly", structName)
		}
	case "permissionArgs":
		data := map[string]any{"run_id": "r", "option_id": "o", "request_id": "req", "supervisor_id": "s", "message": "typed"}
		b, _ := json.Marshal(data)
		var a permissionArgs
		if err := json.Unmarshal(b, &a); err != nil {
			t.Fatalf("%s: unmarshal: %v", structName, err)
		}
		if a.RunID != "r" || a.OptionID != "o" || a.RequestID != "req" || a.SupervisorID != "s" || a.Message != "typed" {
			t.Errorf("%s: fields not populated correctly", structName)
		}
	case "promptArgs":
		data := map[string]any{"run_id": "r", "prompt": "go", "mode": "steer", "supervisor_id": "s"}
		b, _ := json.Marshal(data)
		var a promptArgs
		if err := json.Unmarshal(b, &a); err != nil {
			t.Fatalf("%s: unmarshal: %v", structName, err)
		}
		if a.RunID != "r" || a.Prompt != "go" || a.Mode != "steer" || a.SupervisorID != "s" {
			t.Errorf("%s: fields not populated correctly", structName)
		}
	case "eventsArgs":
		data := map[string]any{"run_id": "r", "types": []string{"a"}, "limit": float64(10), "supervisor_id": "s"}
		b, _ := json.Marshal(data)
		var a eventsArgs
		if err := json.Unmarshal(b, &a); err != nil {
			t.Fatalf("%s: unmarshal: %v", structName, err)
		}
		if a.RunID != "r" || a.Limit != 10 || a.SupervisorID != "s" {
			t.Errorf("%s: fields not populated correctly", structName)
		}
	case "killArgs":
		data := map[string]any{"run_id": "r", "supervisor_id": "s"}
		b, _ := json.Marshal(data)
		var a killArgs
		if err := json.Unmarshal(b, &a); err != nil {
			t.Fatalf("%s: unmarshal: %v", structName, err)
		}
		if a.RunID != "r" || a.SupervisorID != "s" {
			t.Errorf("%s: fields not populated correctly", structName)
		}
	case "shutdownArgs":
		data := map[string]any{"supervisor_id": "s", "force": true}
		b, _ := json.Marshal(data)
		var a shutdownArgs
		if err := json.Unmarshal(b, &a); err != nil {
			t.Fatalf("%s: unmarshal: %v", structName, err)
		}
		if a.SupervisorID != "s" || !a.Force {
			t.Errorf("%s: fields not populated correctly", structName)
		}

	}

	// Verify required fields: send JSON without required fields and confirm
	// that the jsonschema tags mark them as required and optional fields as
	// optional. This protects the generated MCP input schema contract.
	assertSchemaTags(t, structName, allowed, required)
}

func assertSchemaTags(t *testing.T, structName string, allowed, required []string) {
	t.Helper()
	requiredSet := make(map[string]bool, len(required))
	for _, f := range required {
		requiredSet[f] = true
	}

	var typ reflect.Type
	switch structName {
	case "spawnArgs":
		typ = reflect.TypeOf(spawnArgs{})
	case "statusArgs":
		typ = reflect.TypeOf(statusArgs{})
	case "resultArgs":
		typ = reflect.TypeOf(resultArgs{})
	case "permissionArgs":
		typ = reflect.TypeOf(permissionArgs{})
	case "promptArgs":
		typ = reflect.TypeOf(promptArgs{})
	case "eventsArgs":
		typ = reflect.TypeOf(eventsArgs{})
	case "killArgs":
		typ = reflect.TypeOf(killArgs{})
	case "shutdownArgs":
		typ = reflect.TypeOf(shutdownArgs{})
	default:
		t.Fatalf("unknown struct: %s", structName)
	}

	seen := make(map[string]bool, typ.NumField())
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		jsonName := strings.Split(field.Tag.Get("json"), ",")[0]
		if jsonName == "" || jsonName == "-" {
			continue
		}
		seen[jsonName] = true
		// spawnArgs carries no jsonschema tag: the spawn tool publishes
		// schemas/spawn.input.json, and TestSpawnSchemaMatchesStruct holds the
		// struct to that file. Requiredness still comes from the json tag here,
		// which publishedSpawnInputSchema reads for the published required list.
		if structName == "spawnArgs" {
			continue
		}
		schemaTag := field.Tag.Get("jsonschema")
		if requiredSet[jsonName] {
			if !strings.Contains(schemaTag, "required") {
				t.Errorf("%s.%s missing required jsonschema tag", structName, jsonName)
			}
			continue
		}
		if !strings.Contains(schemaTag, "optional") {
			t.Errorf("%s.%s missing optional jsonschema tag", structName, jsonName)
		}
	}
	for _, f := range allowed {
		if !seen[f] {
			t.Errorf("%s: expected field %q not present", structName, f)
		}
	}
	if len(seen) != len(allowed) {
		t.Errorf("%s: field count %d != expected %d", structName, len(seen), len(allowed))
	}
}

// TestMCPStdioHandshake verifies that a NewServer with a fake client
// registers the full tool surface (the seven TypeScript-reference tools plus
// the six Go-only workflow tools) with the correct names, matching the Go MCP
// surface. Uses in-process server inspection instead of spawning a subprocess.
func TestPermissionArgsRejectsUnpairedSurrogateMessage(t *testing.T) {
	var args permissionArgs
	if err := json.Unmarshal([]byte(`{"run_id":"r","option_id":"o","message":"\uD800"}`), &args); err == nil {
		t.Fatal("permissionArgs accepted malformed write-in")
	}
}

func TestMCPStdioHandshake(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	s, err := NewServer(Options{
		Transport:     "stdio",
		NoAutostart:   true,
		ControlClient: &fakeClient{},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer s.Close()

	registeredNames := make(map[string]bool)
	for _, name := range s.RegisteredToolNames() {
		registeredNames[name] = true
	}

	expected := append([]string{}, tsToolNames...)
	if len(registeredNames) != len(expected) {
		t.Fatalf("expected %d registered tools, got %d", len(expected), len(registeredNames))
	}
	for _, name := range expected {
		if !registeredNames[name] {
			t.Errorf("missing tool: %s", name)
		}
	}
}

// TestMergedSchemaPublished pins the property names the merged tools publish
// against an explicit literal list, so the published surface is checked
// independently of the shared contract that compiles it.
func TestMergedSchemaPublished(t *testing.T) {
	s, err := NewServer(Options{Transport: "stdio", NoAutostart: true, ControlClient: &fakeClient{}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ctx := context.Background()
	serverTransport, clientTransport := mcpsdk.NewInMemoryTransports()
	serverSession, err := s.mcpServer.Connect(ctx, serverTransport, nil)
	if err != nil {
		t.Fatalf("connect server: %v", err)
	}
	defer serverSession.Close()
	client := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "test-client", Version: "dev"}, nil)
	clientSession, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	defer clientSession.Close()

	tools, err := clientSession.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("list tools: %v", err)
	}
	published := map[string]any{}
	for _, tool := range tools.Tools {
		switch tool.Name {
		case "message", "peers", "group", "spawn", "workflow":
			published[tool.Name] = tool.InputSchema
		}
	}
	for name, want := range map[string][]string{
		"message": {"action", "idempotency_key", "label", "message", "message_id", "node", "payload", "reply_to", "return_if_busy", "target", "timeout_ms"},
		"group":   {"action", "after_seq", "before_seq", "cursor", "expected_version", "from", "group", "include_closed", "limit", "message", "node", "notify", "notify_members", "omit_posts", "query", "reason", "role", "scope", "summary", "tail"},
		"peers":   {"action", "harness", "name", "node", "query", "repo", "session_id", "target", "working_on"},
		"spawn": {"agent", "auto_approve", "backend", "idempotency_key", "label", "launch_wrapper",
			"messaging", "delegation", "model", "park", "persist_sessions", "prompt", "prompt_file", "dir",
			"roster_entry", "roster_file", "server_url", "supervisor_id", "thinking", "timeout"},
		"workflow": {"action", "activation_id", "actor", "after_seq", "artifacts", "attempt_id", "controller_id", "evidence_ids", "gate_id", "lease_id", "limit", "node_id", "observed_at", "operation", "outcome", "outputs", "owner_token", "poll_id", "reason", "response_hash", "result", "source", "subject", "supervisor_id", "timeout", "workflow_id"},
	} {
		schema, ok := published[name].(map[string]any)
		if !ok {
			t.Fatalf("%s tool not published with an object schema", name)
		}
		if got := schema["type"]; got != "object" {
			t.Errorf("%s schema type = %v, want object", name, got)
		}
		properties, ok := schema["properties"].(map[string]any)
		if !ok {
			t.Fatalf("%s schema has no properties object", name)
		}
		got := make([]string, 0, len(properties))
		for property := range properties {
			got = append(got, property)
		}
		sort.Strings(got)
		sort.Strings(want)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s published properties = %v, want %v", name, got, want)
		}
	}
}
