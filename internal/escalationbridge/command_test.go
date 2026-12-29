package escalationbridge

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func baseDecision() map[string]any {
	return map[string]any{
		"decision": "satisfy",
		"actor":    "austin",
		"reason":   "Diff reviewed; approved",
		"evidence": "https://slack.com/archives/C123/p1650",
		"subject": map[string]any{
			"type":         "pull_request",
			"repository":   "org/repo",
			"pull_request": 123,
			"revision":     "abc123",
		},
	}
}

func TestBuildGateCommandValidSatisfy(t *testing.T) {
	command, err := BuildGateCommand("merge-auth", "act_1", mergeAuthGate(), baseDecision(), nil)
	if err != nil {
		t.Fatalf("BuildGateCommand: %v", err)
	}
	if command.Op != "gate" || command.Operation != "satisfy" || command.Actor != "austin" {
		t.Fatalf("command = %+v", command)
	}
	if command.NodeID != "merge-auth" || command.ActivationID != "act_1" || command.GateID != "merge-authorization" {
		t.Fatalf("command ids = %+v", command)
	}
	if command.Source != "escalation-bridge" {
		t.Fatalf("source = %q", command.Source)
	}
	if len(command.EvidenceIDs) != 1 || !strings.HasPrefix(command.EvidenceIDs[0], "ev_bridge_") {
		t.Fatalf("evidence_ids = %#v", command.EvidenceIDs)
	}
	if !strings.Contains(command.Reason, "slack.com/archives") {
		t.Fatalf("reason = %q", command.Reason)
	}
	subject, ok := command.Subject.(map[string]any)
	if !ok || subject["revision"] != "abc123" {
		t.Fatalf("subject = %#v", command.Subject)
	}
	wantHash, _ := DecisionResponseHash(baseDecision())
	if command.ResponseHash != wantHash {
		t.Fatalf("response_hash = %s, want %s", command.ResponseHash, wantHash)
	}
}

func TestBuildGateCommandValidReject(t *testing.T) {
	decision := map[string]any{
		"decision": "reject",
		"actor":    "austin",
		"reason":   "Unsafe to merge",
		"subject": map[string]any{
			"type":         "pull_request",
			"repository":   "org/repo",
			"pull_request": 123,
			"revision":     "abc123",
		},
	}
	command, err := BuildGateCommand("merge-auth", "act_1", mergeAuthGate(), decision, nil)
	if err != nil {
		t.Fatalf("BuildGateCommand: %v", err)
	}
	if command.Operation != "reject" {
		t.Fatalf("operation = %q, want reject", command.Operation)
	}
	if len(command.ResponseHash) != 32 {
		t.Fatalf("response_hash length = %d, want 32", len(command.ResponseHash))
	}
	if len(command.EvidenceIDs) != 1 || !strings.HasPrefix(command.EvidenceIDs[0], "ev_bridge_") {
		t.Fatalf("evidence_ids = %#v", command.EvidenceIDs)
	}
}

func TestBuildGateCommandResponseHashStablePerDecision(t *testing.T) {
	gate := mergeAuthGate()
	first, err := BuildGateCommand("n", "act_1", gate, baseDecision(), nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := BuildGateCommand("n", "act_1", gate, baseDecision(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if first.ResponseHash != second.ResponseHash {
		t.Fatalf("hashes differ: %s vs %s", first.ResponseHash, second.ResponseHash)
	}
	other := baseDecision()
	other["reason"] = "declined after review"
	third, err := BuildGateCommand("n", "act_1", gate, other, nil)
	if err != nil {
		t.Fatal(err)
	}
	if third.ResponseHash == first.ResponseHash {
		t.Fatal("different decisions produced the same response_hash")
	}
	if third.ResponseHash != "0a6cb8478c16d02dfd71219c1d6b4980" {
		t.Fatalf("third response_hash = %s", third.ResponseHash)
	}
}

func TestBuildGateCommandValidation(t *testing.T) {
	gate := mergeAuthGate()
	t.Run("rejects invalid operation", func(t *testing.T) {
		decision := baseDecision()
		decision["decision"] = "approve"
		if _, err := BuildGateCommand("n", "act_1", gate, decision, nil); err == nil {
			t.Fatal("accepted invalid operation")
		}
	})
	for _, field := range []string{"actor", "reason"} {
		t.Run("rejects missing "+field, func(t *testing.T) {
			decision := baseDecision()
			delete(decision, field)
			if _, err := BuildGateCommand("n", "act_1", gate, decision, nil); err == nil {
				t.Fatalf("accepted decision missing %s", field)
			}
		})
	}
	t.Run("subject required when gate declares subject_type", func(t *testing.T) {
		decision := baseDecision()
		delete(decision, "subject")
		if _, err := BuildGateCommand("n", "act_1", gate, decision, nil); err == nil {
			t.Fatal("accepted decision without subject")
		}
	})
	t.Run("subject type must match declaration", func(t *testing.T) {
		decision := baseDecision()
		decision["subject"].(map[string]any)["type"] = "commit"
		if _, err := BuildGateCommand("n", "act_1", gate, decision, nil); err == nil {
			t.Fatal("accepted mismatched subject type")
		}
	})
	t.Run("empty subject type fails when declared", func(t *testing.T) {
		decision := baseDecision()
		decision["subject"].(map[string]any)["type"] = ""
		if _, err := BuildGateCommand("n", "act_1", gate, decision, nil); err == nil {
			t.Fatal("accepted empty subject type")
		}
	})
	t.Run("subject type enforced only when declared", func(t *testing.T) {
		untyped := mergeAuthGate()
		untyped.SubjectType = ""
		command, err := BuildGateCommand("n", "act_1", untyped, map[string]any{
			"decision": "satisfy", "actor": "a", "reason": "r",
		}, nil)
		if err != nil {
			t.Fatalf("BuildGateCommand: %v", err)
		}
		if command.Subject != nil {
			t.Fatalf("subject = %#v, want nil", command.Subject)
		}
	})
	t.Run("empty subject object emits no subject", func(t *testing.T) {
		untyped := mergeAuthGate()
		untyped.SubjectType = ""
		command, err := BuildGateCommand("n", "act_1", untyped, map[string]any{
			"decision": "satisfy", "actor": "a", "reason": "r", "subject": map[string]any{},
		}, nil)
		if err != nil {
			t.Fatalf("BuildGateCommand: %v", err)
		}
		if command.Subject != nil {
			t.Fatalf("subject = %#v, want nil", command.Subject)
		}
	})
	t.Run("outcome passthrough", func(t *testing.T) {
		decision := baseDecision()
		decision["outcome"] = "authorized"
		command, err := BuildGateCommand("n", "act_1", gate, decision, nil)
		if err != nil {
			t.Fatal(err)
		}
		if command.Outcome != "authorized" {
			t.Fatalf("outcome = %v", command.Outcome)
		}
	})
}

func TestBuildGateCommandBoundGate(t *testing.T) {
	gate := mergeAuthGate()
	pinned := map[string]any{
		"type": "pull_request", "repository": "org/repo", "pull_request": 123, "revision": "abc123",
	}
	t.Run("submits pinned subject not transport's", func(t *testing.T) {
		decision := baseDecision()
		decision["subject"] = map[string]any{
			"type": "pull_request", "repository": "wrong/repo", "pull_request": 999, "revision": "deadbeef",
		}
		command, err := BuildGateCommand("n", "act_1", gate, decision, pinned)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(command.Subject, pinned) {
			t.Fatalf("subject = %#v, want pinned %#v", command.Subject, pinned)
		}
	})
	t.Run("requires no transport subject", func(t *testing.T) {
		decision := baseDecision()
		delete(decision, "subject")
		command, err := BuildGateCommand("n", "act_1", gate, decision, pinned)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(command.Subject, pinned) {
			t.Fatalf("subject = %#v, want pinned %#v", command.Subject, pinned)
		}
	})
	t.Run("pinned substitution does not change response hash", func(t *testing.T) {
		decision := baseDecision()
		command, err := BuildGateCommand("n", "act_1", gate, decision, pinned)
		if err != nil {
			t.Fatal(err)
		}
		want, _ := DecisionResponseHash(decision)
		if command.ResponseHash != want {
			t.Fatalf("response_hash = %s, want hash of original decision %s", command.ResponseHash, want)
		}
	})
	t.Run("hash covers original decision before evidence pointer append", func(t *testing.T) {
		decision := baseDecision()
		command, err := BuildGateCommand("n", "act_1", gate, decision, nil)
		if err != nil {
			t.Fatal(err)
		}
		// The reason carries the evidence pointer, but the hash is over the
		// decision as delivered (whose reason does not include it).
		if !strings.Contains(command.Reason, "\nevidence: https://slack.com/archives/C123/p1650") {
			t.Fatalf("reason = %q", command.Reason)
		}
		want, _ := DecisionResponseHash(baseDecision())
		if command.ResponseHash != want {
			t.Fatalf("response_hash = %s, want %s", command.ResponseHash, want)
		}
	})
}

func TestGateCommandJSONShape(t *testing.T) {
	command, err := BuildGateCommand("merge-auth", "act_1", mergeAuthGate(), baseDecision(), nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{
		"op", "node_id", "activation_id", "gate_id", "operation", "actor",
		"reason", "source", "response_hash", "evidence_ids", "subject",
	} {
		if _, ok := decoded[key]; !ok {
			t.Errorf("command JSON missing %q: %s", key, data)
		}
	}
	if _, ok := decoded["outcome"]; ok {
		t.Error("command JSON includes outcome when decision omits it")
	}
}
