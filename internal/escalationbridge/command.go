package escalationbridge

import (
	"encoding/json"
	"fmt"
)

// GateCommand is the op:"gate" workflow.command payload submitted for a human
// decision.
type GateCommand struct {
	Op           string   `json:"op"`
	NodeID       string   `json:"node_id"`
	ActivationID string   `json:"activation_id"`
	GateID       string   `json:"gate_id"`
	Operation    string   `json:"operation"`
	Actor        string   `json:"actor"`
	Reason       string   `json:"reason"`
	Source       string   `json:"source"`
	ResponseHash string   `json:"response_hash"`
	EvidenceIDs  []string `json:"evidence_ids"`
	Subject      any      `json:"subject,omitempty"`
	Outcome      any      `json:"outcome,omitempty"`
}

// BuildGateCommand translates a transport decision into the gate command the
// kernel records. For a bound gate (pinnedSubject non-nil) the submitted
// subject is exactly the kernel-pinned one, never the transport's. The
// response hash covers the transport's original decision payload before the
// evidence pointer is appended to the reason.
func BuildGateCommand(nodeID, activationID string, gate GateDefinition, decision map[string]any, pinnedSubject map[string]any) (GateCommand, error) {
	if gate.ID == "" {
		return GateCommand{}, fmt.Errorf("gate definition is missing an id")
	}
	rawOp, hasOp := decision["decision"]
	op, _ := rawOp.(string)
	if !hasOp || (op != "satisfy" && op != "reject") {
		return GateCommand{}, fmt.Errorf("decision must be 'satisfy' or 'reject', got %s", describeValue(rawOp))
	}
	actor, _ := decision["actor"].(string)
	reason, _ := decision["reason"].(string)
	if actor == "" || reason == "" {
		return GateCommand{}, fmt.Errorf("decision requires 'actor' and 'reason'")
	}

	var subject any
	if pinnedSubject != nil {
		// Bound gate: submit exactly the subject pinned on the activation,
		// never one supplied by the transport or derived from latest outputs.
		subject = cloneObject(pinnedSubject)
	} else {
		subject = decision["subject"]
		if gate.SubjectType != "" {
			subjectObject, ok := subject.(map[string]any)
			if !ok || len(subjectObject) == 0 {
				return GateCommand{}, fmt.Errorf(
					"gate declares subject_type %q; decision.subject must carry a matching non-empty type",
					gate.SubjectType,
				)
			}
			subjectType, _ := subjectObject["type"].(string)
			if subjectType != gate.SubjectType {
				return GateCommand{}, fmt.Errorf(
					"gate declares subject_type %q; decision.subject must carry a matching non-empty type",
					gate.SubjectType,
				)
			}
		}
	}

	if evidence, ok := decision["evidence"]; ok && isTruthy(evidence) {
		reason = fmt.Sprintf("%s\nevidence: %v", reason, evidence)
	}
	responseHash, err := DecisionResponseHash(decision)
	if err != nil {
		return GateCommand{}, fmt.Errorf("hash decision: %w", err)
	}
	command := GateCommand{
		Op:           "gate",
		NodeID:       nodeID,
		ActivationID: activationID,
		GateID:       gate.ID,
		Operation:    op,
		Actor:        actor,
		Reason:       reason,
		Source:       "escalation-bridge",
		ResponseHash: responseHash,
		EvidenceIDs:  []string{"ev_bridge_" + responseHash},
	}
	if isTruthy(subject) {
		command.Subject = subject
	}
	if outcome, ok := decision["outcome"]; ok && isTruthy(outcome) {
		command.Outcome = outcome
	}
	return command, nil
}

func describeValue(value any) string {
	if text, ok := value.(string); ok {
		return fmt.Sprintf("%q", text)
	}
	if value == nil {
		return "null"
	}
	return fmt.Sprintf("%v", value)
}

func cloneObject(source map[string]any) map[string]any {
	if source == nil {
		return nil
	}
	copied := make(map[string]any, len(source))
	for key, value := range source {
		copied[key] = value
	}
	return copied
}

func isTruthy(value any) bool {
	switch v := value.(type) {
	case nil:
		return false
	case bool:
		return v
	case string:
		return v != ""
	case json.Number:
		if number, err := v.Float64(); err == nil {
			return number != 0
		}
		return v.String() != ""
	case float64:
		return v != 0
	case float32:
		return v != 0
	case int:
		return v != 0
	case int64:
		return v != 0
	case uint64:
		return v != 0
	case []any:
		return len(v) > 0
	case map[string]any:
		return len(v) > 0
	default:
		return true
	}
}
