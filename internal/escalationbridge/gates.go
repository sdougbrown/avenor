package escalationbridge

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
)

// GateDefinition is a human gate declared by a workflow template node. Fields
// outside the bridge's protocol are ignored.
type GateDefinition struct {
	ID              string          `json:"id"`
	Name            *string         `json:"name"`
	Type            string          `json:"type"`
	Required        bool            `json:"required"`
	SubjectType     string          `json:"subject_type"`
	SubjectBinding  json.RawMessage `json:"subject_binding"`
	AllowedOutcomes []string        `json:"allowed_outcomes"`
}

// Bound reports whether the gate declares a subject binding. A missing or
// null subject_binding is unbound; any other value (including an empty
// object) marks the gate as bound.
func (g GateDefinition) Bound() bool {
	binding := bytes.TrimSpace(g.SubjectBinding)
	return len(binding) > 0 && !bytes.Equal(binding, []byte("null"))
}

// DisplayName returns the gate's declared name, falling back to its id when
// the template omits the name.
func (g GateDefinition) DisplayName() string {
	if g.Name != nil {
		return *g.Name
	}
	return g.ID
}

// PendingGate pairs a parked activation with one of its pending human gate
// definitions.
type PendingGate struct {
	Activation map[string]any
	Gate       GateDefinition
}

// LoadHumanGates maps each node id declaring human gates to its human gate
// definitions. A node carrying human gates but no id is rejected, because no
// activation could ever match its gates.
func LoadHumanGates(templatePath string) (map[string][]GateDefinition, error) {
	data, err := os.ReadFile(templatePath)
	if err != nil {
		return nil, fmt.Errorf("read template %s: %w", templatePath, err)
	}
	var template struct {
		Nodes []struct {
			ID    string           `json:"id"`
			Gates []GateDefinition `json:"gates"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal(data, &template); err != nil {
		return nil, fmt.Errorf("parse template %s: %w", templatePath, err)
	}
	gates := make(map[string][]GateDefinition)
	for _, node := range template.Nodes {
		var human []GateDefinition
		for _, gate := range node.Gates {
			if gate.Type == "human" {
				human = append(human, gate)
			}
		}
		if len(human) == 0 {
			continue
		}
		if node.ID == "" {
			ids := make([]string, 0, len(human))
			for _, gate := range human {
				if gate.ID == "" {
					ids = append(ids, "<no gate id>")
				} else {
					ids = append(ids, gate.ID)
				}
			}
			return nil, fmt.Errorf("template node declares human gates without an id: %s", strings.Join(ids, ", "))
		}
		gates[node.ID] = human
	}
	return gates, nil
}

// AssertSafeID requires an id that is interpolated into a decision filename to
// consist only of ASCII letters, digits, dots, underscores, and hyphens.
func AssertSafeID(value, what string) error {
	if !safeIDPattern.MatchString(value) {
		return fmt.Errorf("unsafe %s for decision file naming: %q", what, value)
	}
	return nil
}

var safeIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// PendingHumanGates returns parked required human gates for the given inspect
// detail. Parking lives on activations (status awaiting_gate); a gate instance
// recorded passed or waived no longer blocks that activation.
func PendingHumanGates(detail map[string]any, templateGates map[string][]GateDefinition) []PendingGate {
	type gateKey struct{ activationID, gateID string }
	settled := make(map[gateKey]bool)
	for _, rawGate := range mapSlice(detail["gates"]) {
		status := mapString(rawGate["status"])
		if status != "passed" && status != "waived" {
			continue
		}
		settled[gateKey{mapString(rawGate["activation_id"]), mapString(rawGate["gate_id"])}] = true
	}
	var pending []PendingGate
	for _, activation := range mapSlice(detail["activations"]) {
		if mapString(activation["status"]) != "awaiting_gate" {
			continue
		}
		nodeID := mapString(activation["node_id"])
		activationID := mapString(activation["activation_id"])
		for _, gate := range templateGates[nodeID] {
			if !gate.Required {
				continue
			}
			if settled[gateKey{activationID, gate.ID}] {
				continue
			}
			pending = append(pending, PendingGate{Activation: activation, Gate: gate})
		}
	}
	return pending
}

// PinnedSubject returns the subject pinned on an activation for gateID under
// resolved_gates. It returns nil when the gate is unbound, the pin is absent,
// or the pin has not resolved to a subject.
func PinnedSubject(activation map[string]any, gateID string) map[string]any {
	resolvedGates := mapObject(activation["resolved_gates"])
	if resolvedGates == nil {
		return nil
	}
	resolved := mapObject(resolvedGates[gateID])
	if len(resolved) == 0 {
		return nil
	}
	rawSubject, ok := resolved["subject"]
	if !ok || rawSubject == nil {
		return nil
	}
	subject, ok := rawSubject.(map[string]any)
	if !ok {
		return nil
	}
	return subject
}

// LatestOutputs decodes each output entry's value and keeps the highest
// revision per definition id. A later entry wins a revision tie so every
// bridge agrees on the snapshot.
func LatestOutputs(detail map[string]any) map[string]any {
	type latestEntry struct {
		revision int64
		value    any
	}
	latest := make(map[string]latestEntry)
	for _, entry := range mapSlice(detail["outputs"]) {
		rawID, ok := entry["definition_id"]
		if !ok || rawID == nil {
			continue
		}
		definitionID, ok := rawID.(string)
		if !ok {
			continue
		}
		revision := integerField(entry["revision"])
		previous := latest[definitionID]
		if revision < previous.revision {
			continue
		}
		latest[definitionID] = latestEntry{revision: revision, value: decodeOutputValue(entry["value"])}
	}
	result := make(map[string]any, len(latest))
	for definitionID, entry := range latest {
		result[definitionID] = entry.value
	}
	return result
}

func decodeOutputValue(raw any) any {
	text, ok := raw.(string)
	if !ok {
		if raw == nil {
			return nil
		}
		return raw
	}
	if text == "" {
		return nil
	}
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return raw
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return raw
	}
	return value
}

// decodeJSONObject strictly decodes one JSON object, preserving numbers as
// json.Number and rejecting trailing content.
func decodeJSONObject(raw []byte) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, errors.New("unexpected trailing JSON value")
		}
		return nil, err
	}
	object, ok := value.(map[string]any)
	if !ok || object == nil {
		return nil, errJSONNotObject
	}
	return object, nil
}

var errJSONNotObject = errors.New("expected a JSON object")

func mapObject(value any) map[string]any {
	object, _ := value.(map[string]any)
	return object
}

func mapSlice(value any) []map[string]any {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	result := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if object, ok := item.(map[string]any); ok {
			result = append(result, object)
		}
	}
	return result
}

func mapString(value any) string {
	text, _ := value.(string)
	return text
}

func integerField(value any) int64 {
	switch number := value.(type) {
	case int:
		return int64(number)
	case int64:
		return number
	case float64:
		return int64(number)
	case json.Number:
		if parsed, err := number.Int64(); err == nil {
			return parsed
		}
		if parsed, err := number.Float64(); err == nil {
			return int64(parsed)
		}
	}
	return 0
}
