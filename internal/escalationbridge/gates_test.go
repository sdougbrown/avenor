package escalationbridge

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/sdougbrown/avenor/internal/workflow"
)

func TestHumanGatesMatchWorkflowTemplate(t *testing.T) {
	path := filepath.Join("..", "..", "templates", "escalation-bridge", "demo.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var template workflow.Template
	if err := json.Unmarshal(data, &template); err != nil {
		t.Fatal(err)
	}
	got, err := LoadHumanGates(path)
	if err != nil {
		t.Fatal(err)
	}
	want := make(map[string][]GateDefinition)
	for _, node := range template.Nodes {
		for _, gate := range node.Gates {
			if gate.Type != workflow.GateHuman {
				continue
			}
			g := GateDefinition{ID: string(gate.ID), Name: &gate.Name, Type: string(gate.Type), Required: gate.Required, SubjectType: gate.SubjectType}
			for _, outcome := range gate.AllowedOutcomes {
				g.AllowedOutcomes = append(g.AllowedOutcomes, string(outcome))
			}
			if gate.SubjectBinding != nil {
				g.SubjectBinding = json.RawMessage(`{}`)
			}
			id := string(node.ID)
			want[id] = append(want[id], g)
		}
	}
	for _, gates := range got {
		for i := range gates {
			if gates[i].Bound() {
				gates[i].SubjectBinding = json.RawMessage(`{}`)
			}
		}
	}
	if len(want) == 0 || !reflect.DeepEqual(got, want) {
		t.Fatalf("bridge gates = %+v, workflow gates = %+v", got, want)
	}
}

func mergeAuthGate() GateDefinition {
	return GateDefinition{
		ID:              "merge-authorization",
		Name:            stringPtr("Merge authorization"),
		Type:            "human",
		Required:        true,
		SubjectType:     "pull_request",
		AllowedOutcomes: []string{"authorized"},
	}
}

func stringPtr(value string) *string { return &value }

func parkedActivation(actID, nodeID string) map[string]any {
	return map[string]any{
		"activation_id":    actID,
		"node_id":          nodeID,
		"status":           "awaiting_gate",
		"selected_outcome": "authorized",
	}
}

func TestPendingHumanGates(t *testing.T) {
	gates := map[string][]GateDefinition{"merge-auth": {mergeAuthGate()}}

	t.Run("yields parked required human gate", func(t *testing.T) {
		detail := map[string]any{"activations": []any{parkedActivation("act_1", "merge-auth")}, "gates": nil}
		found := PendingHumanGates(detail, gates)
		if len(found) != 1 {
			t.Fatalf("pending = %d, want 1", len(found))
		}
		if found[0].Activation["activation_id"] != "act_1" || found[0].Gate.ID != "merge-authorization" {
			t.Fatalf("pending = %+v", found[0])
		}
	})

	t.Run("skips unparked activations", func(t *testing.T) {
		act := parkedActivation("act_1", "merge-auth")
		act["status"] = "satisfied"
		detail := map[string]any{"activations": []any{act}, "gates": nil}
		if found := PendingHumanGates(detail, gates); len(found) != 0 {
			t.Fatalf("pending = %+v, want none", found)
		}
	})

	for _, settledStatus := range []string{"passed", "waived"} {
		t.Run("skips settled gate instances "+settledStatus, func(t *testing.T) {
			detail := map[string]any{
				"activations": []any{parkedActivation("act_1", "merge-auth")},
				"gates": []any{map[string]any{
					"activation_id": "act_1",
					"gate_id":       "merge-authorization",
					"status":        settledStatus,
				}},
			}
			if found := PendingHumanGates(detail, gates); len(found) != 0 {
				t.Fatalf("pending = %+v, want none", found)
			}
		})
	}

	t.Run("skips unrequired gates", func(t *testing.T) {
		gate := mergeAuthGate()
		gate.Required = false
		detail := map[string]any{"activations": []any{parkedActivation("act_1", "merge-auth")}, "gates": nil}
		if found := PendingHumanGates(detail, map[string][]GateDefinition{"merge-auth": {gate}}); len(found) != 0 {
			t.Fatalf("pending = %+v, want none", found)
		}
	})

	t.Run("tolerates null lists", func(t *testing.T) {
		if found := PendingHumanGates(map[string]any{}, gates); len(found) != 0 {
			t.Fatalf("pending = %+v, want none", found)
		}
	})
}

func TestLoadHumanGates(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "template.json")
	data := `{"nodes": [
		{"id": "a", "gates": [{"id": "g1", "type": "human"}, {"id": "g2", "type": "external"}]},
		{"id": "b", "gates": [{"id": "g3", "type": "external"}]},
		{"id": "c"}
	]}`
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	gates, err := LoadHumanGates(path)
	if err != nil {
		t.Fatalf("LoadHumanGates: %v", err)
	}
	if len(gates) != 1 || len(gates["a"]) != 1 || gates["a"][0].ID != "g1" {
		t.Fatalf("gates = %+v", gates)
	}

	missingID := filepath.Join(dir, "missing-id.json")
	if err := os.WriteFile(missingID, []byte(`{"nodes":[{"gates":[{"id":"g1","type":"human"}]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHumanGates(missingID); err == nil {
		t.Fatal("LoadHumanGates accepted a node with human gates and no id")
	}

	malformed := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(malformed, []byte("not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHumanGates(malformed); err == nil {
		t.Fatal("LoadHumanGates accepted malformed JSON")
	}
	if _, err := LoadHumanGates(filepath.Join(dir, "nope.json")); err == nil {
		t.Fatal("LoadHumanGates accepted a missing template")
	}
}

func TestLatestOutputs(t *testing.T) {
	detail := map[string]any{
		"outputs": []any{
			map[string]any{"definition_id": "head_sha", "revision": 1, "value": `"old"`},
			map[string]any{"definition_id": "head_sha", "revision": 2, "value": `"abc123"`},
			map[string]any{"definition_id": "pull_number", "revision": 1, "value": "123"},
		},
	}
	got := LatestOutputs(detail)
	want := map[string]any{"head_sha": "abc123", "pull_number": json.Number("123")}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("LatestOutputs = %#v, want %#v", got, want)
	}

	tolerated := map[string]any{
		"outputs": []any{
			map[string]any{"definition_id": "x", "revision": 1, "value": nil},
			map[string]any{"definition_id": "y", "revision": 1, "value": "not json"},
		},
	}
	if got := LatestOutputs(tolerated); !reflect.DeepEqual(got, map[string]any{"x": nil, "y": "not json"}) {
		t.Fatalf("LatestOutputs(raw) = %#v", got)
	}

	tied := map[string]any{
		"outputs": []any{
			map[string]any{"definition_id": "head_sha", "revision": 2, "value": `"first"`},
			map[string]any{"definition_id": "head_sha", "revision": 2, "value": `"second"`},
		},
	}
	if got := LatestOutputs(tied); got["head_sha"] != "second" {
		t.Fatalf("LatestOutputs(tie) = %#v, want later entry to win", got)
	}

	big := map[string]any{
		"outputs": []any{map[string]any{"definition_id": "big", "revision": 1, "value": "9007199254740993"}},
	}
	if got := LatestOutputs(big); got["big"] != json.Number("9007199254740993") {
		t.Fatalf("LatestOutputs(big) = %#v, want exact json.Number", got)
	}
}

func TestPinnedSubject(t *testing.T) {
	t.Run("resolved", func(t *testing.T) {
		act := map[string]any{
			"activation_id": "act_1",
			"resolved_gates": map[string]any{
				"g1": map[string]any{"subject": map[string]any{
					"type": "pull_request", "repository": "org/repo", "pull_request": 123, "revision": "abc123",
				}},
			},
		}
		got := PinnedSubject(act, "g1")
		want := map[string]any{
			"type": "pull_request", "repository": "org/repo", "pull_request": 123, "revision": "abc123",
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("PinnedSubject = %#v, want %#v", got, want)
		}
	})
	t.Run("unresolved", func(t *testing.T) {
		act := map[string]any{"activation_id": "act_1", "resolved_gates": map[string]any{
			"g1": map[string]any{"unresolved": []any{"subject.repository"}},
		}}
		if got := PinnedSubject(act, "g1"); got != nil {
			t.Fatalf("PinnedSubject = %#v, want nil", got)
		}
	})
	t.Run("gate absent", func(t *testing.T) {
		act := map[string]any{"activation_id": "act_1", "resolved_gates": map[string]any{
			"other": map[string]any{"subject": map[string]any{}},
		}}
		if got := PinnedSubject(act, "g1"); got != nil {
			t.Fatalf("PinnedSubject = %#v, want nil", got)
		}
	})
	t.Run("no resolved gates", func(t *testing.T) {
		if got := PinnedSubject(map[string]any{"activation_id": "act_1"}, "g1"); got != nil {
			t.Fatalf("PinnedSubject = %#v, want nil", got)
		}
	})
}

func TestAssertSafeID(t *testing.T) {
	for _, valid := range []string{"act_1", "g1", "a.b-c_D9"} {
		if err := AssertSafeID(valid, "id"); err != nil {
			t.Errorf("AssertSafeID(%q) = %v, want nil", valid, err)
		}
	}
	for _, invalid := range []string{"", "a/b", "a b", "a\n", "a\x00b", "../../evil"} {
		if err := AssertSafeID(invalid, "gate id"); err == nil {
			t.Errorf("AssertSafeID(%q) = nil, want error", invalid)
		}
	}
}
