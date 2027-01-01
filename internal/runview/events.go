// Package runview projects raw supervisor and legacy log events into bounded run views.
package runview

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/sdougbrown/avenor/internal/events"
)

type Identity struct {
	RuntimeID string   `json:"runtime_id,omitempty"`
	SessionID string   `json:"session_id,omitempty"`
	RunID     string   `json:"run_id,omitempty"`
	RunLabel  string   `json:"run_label,omitempty"`
	Backend   string   `json:"backend,omitempty"`
	Agent     string   `json:"agent,omitempty"`
	Model     string   `json:"model,omitempty"`
	Dir       string   `json:"dir,omitempty"`
	ParentID  string   `json:"parent_id,omitempty"`
	Children  []string `json:"children,omitempty"`
	EventPath string   `json:"event_path,omitempty"`
}

type PermissionOption struct {
	OptionID        string `json:"option_id"`
	Label           string `json:"label"`
	Kind            string `json:"kind"`
	RequiresMessage bool   `json:"requires_message,omitempty"`
}

type PermissionSummary struct {
	RequestID   string             `json:"request_id,omitempty"`
	Description string             `json:"description,omitempty"`
	Question    string             `json:"question,omitempty"`
	Tool        string             `json:"tool,omitempty"`
	Options     []PermissionOption `json:"options"`
	Kind        string             `json:"kind,omitempty"`
}

type ToolSummary struct {
	Key     string `json:"key"`
	ID      string `json:"id,omitempty"`
	Title   string `json:"title,omitempty"`
	Kind    string `json:"kind,omitempty"`
	Status  string `json:"status,omitempty"`
	Preview string `json:"preview,omitempty"`
}

type NormalizedEvent struct {
	Identity
	Event               string             `json:"event"`
	SourceEvent         string             `json:"source_event"`
	Raw                 map[string]any     `json:"raw"`
	Seq                 *int64             `json:"seq,omitempty"`
	TS                  *float64           `json:"ts,omitempty"`
	Phase               string             `json:"phase,omitempty"`
	PhaseLabel          string             `json:"phase_label,omitempty"`
	StopReason          string             `json:"stop_reason,omitempty"`
	FinalOutput         string             `json:"final_output,omitempty"`
	Usage               map[string]any     `json:"usage,omitempty"`
	Delta               string             `json:"delta,omitempty"`
	ChunkRole           string             `json:"chunk_role,omitempty"`
	Tool                *ToolSummary       `json:"tool,omitempty"`
	Permission          *PermissionSummary `json:"permission,omitempty"`
	Alias               bool               `json:"alias"`
	SemanticFingerprint string             `json:"semantic_fingerprint,omitempty"`
}

func field(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, _ := m[k].(string); s != "" {
			return s
		}
	}
	return ""
}

func sequence(v any) *int64 {
	if s, ok := v.(string); ok {
		v = json.Number(strings.TrimSpace(s))
	}
	if n, ok := events.Int64(v); ok {
		return &n
	}
	return nil
}

func timestamp(raw map[string]any) *float64 {
	for _, key := range []string{"ts", "timestamp"} {
		v := raw[key]
		var n float64
		switch value := v.(type) {
		case float64:
			n = value
		case string, json.Number:
			parsed, err := strconv.ParseFloat(strings.TrimSpace(fmt.Sprint(value)), 64)
			if err != nil {
				continue
			}
			n = parsed
		default:
			i, ok := events.Int64(value)
			if !ok {
				continue
			}
			n = float64(i)
		}
		if !math.IsNaN(n) && !math.IsInf(n, 0) {
			return &n
		}
	}
	return nil
}

func identity(raw map[string]any) Identity {
	i := Identity{
		RuntimeID: field(raw, "runtime_id", "runtimeID"), SessionID: field(raw, "session_id", "sessionID", "sessionId"),
		RunID: field(raw, "run_id", "runId"), RunLabel: field(raw, "run_label", "runLabel", "label"),
		Backend: field(raw, "backend"), Agent: field(raw, "agent"), Model: field(raw, "model"), Dir: field(raw, "dir"),
		ParentID: field(raw, "parent_id", "parentId"), EventPath: field(raw, "event_path", "on_event"),
	}
	switch children := raw["children"].(type) {
	case []string:
		for _, child := range children {
			if child != "" {
				i.Children = append(i.Children, child)
			}
		}
	case []any:
		for _, item := range children {
			if child, _ := item.(string); child != "" {
				i.Children = append(i.Children, child)
			}
		}
	}
	return i
}

// ExtractEventText follows the first available text field, concatenating
// content arrays. Limit traversal of untrusted nested backend payloads.
func ExtractEventText(raw map[string]any) string { return extract(raw, 0) }

func extract(v any, depth int) string {
	if depth >= 12 {
		return ""
	}
	switch v := v.(type) {
	case string:
		return v
	case []any:
		var b strings.Builder
		for _, item := range v[:min(64, len(v))] {
			b.WriteString(extract(item, depth+1))
		}
		return b.String()
	case map[string]any:
		for _, key := range []string{"delta", "text", "content", "partial", "message", "assistantMessage", "assistantMessageEvent", "data", "result", "output"} {
			if text := extract(v[key], depth+1); text != "" {
				return text
			}
		}
	}
	return ""
}

func permission(raw map[string]any) *PermissionSummary {
	p := &PermissionSummary{
		RequestID: field(raw, "request_id", "requestID", "id"), Description: field(raw, "description", "title"),
		Question: field(raw, "question", "message"), Tool: field(raw, "tool"), Kind: field(raw, "kind", "status"),
		Options: []PermissionOption{},
	}
	options, _ := raw["options"].([]any)
	for _, item := range options {
		m, _ := item.(map[string]any)
		id, label, kind := field(m, "option_id", "optionId"), field(m, "label", "name"), field(m, "kind")
		if id == "" && label == "" && kind == "" {
			continue
		}
		p.Options = append(p.Options, PermissionOption{OptionID: id, Label: cmp.Or(label, id), Kind: kind, RequiresMessage: m["requires_message"] == true || m["requiresMessage"] == true})
	}
	if cmp.Or(p.RequestID, p.Description, p.Question, p.Tool, p.Kind) == "" && len(p.Options) == 0 {
		return nil
	}
	return p
}

func tool(raw map[string]any, fallback string) *ToolSummary {
	t := &ToolSummary{
		ID:    field(raw, "tool_call_id", "toolCallId", "call_id", "callId", "id", "message_id", "messageID", "part_id", "partID"),
		Title: field(raw, "title", "toolName", "name"), Kind: field(raw, "kind", "toolKind"), Status: cmp.Or(field(raw, "status", "state"), fallback),
	}
	for _, key := range []string{"preview", "arguments", "args", "input", "result", "output", "delta"} {
		if t.Preview = extract(raw[key], 0); t.Preview != "" {
			break
		}
	}
	if cmp.Or(t.ID, t.Title, t.Kind, t.Status, t.Preview) == "" {
		return nil
	}
	t.Key = cmp.Or(t.ID, t.Title, t.Kind, "tool")
	return t
}

func (e NormalizedEvent) fingerprint() string {
	switch {
	case e.Delta != "":
		// Alias fingerprints count UTF-16 units like the host reducer. Cut
		// the prefix only at a whole code point.
		units, end := 0, len(e.Delta)
		for i, r := range e.Delta {
			units += utf16.RuneLen(r)
			if units > 512 && end == len(e.Delta) {
				end = i
			}
		}
		return fmt.Sprintf("%s:%d:%s", e.Event, units, e.Delta[:end])
	case e.Tool != nil:
		return strings.Join([]string{e.Event, e.Tool.Key, e.Tool.Status, e.Tool.Preview}, ":")
	case e.Permission != nil:
		p := e.Permission
		return strings.Join([]string{e.Event, cmp.Or(p.RequestID, p.Question, p.Description, p.Tool), p.Kind}, ":")
	case e.StopReason != "":
		return e.Event + ":" + e.StopReason
	}
	return ""
}

// NormalizeEvent maps backend aliases to canonical events. Unknown named
// events still advance identity, usage and the replay cursor.
func NormalizeEvent(raw map[string]any) (NormalizedEvent, bool) {
	source := field(raw, "event", "type")
	if source == "" {
		return NormalizedEvent{}, false
	}
	e := NormalizedEvent{
		Identity: identity(raw), Event: source, SourceEvent: source, Raw: maps.Clone(raw),
		Seq: sequence(raw["seq"]), TS: timestamp(raw), Phase: field(raw, "phase", "status"), PhaseLabel: field(raw, "phase_label", "label"),
		StopReason: field(raw, "stop_reason", "stopReason"), FinalOutput: field(raw, "final_output", "finalOutput"),
	}
	e.Usage, _ = raw["usage"].(map[string]any)
	payload, fallback := raw, ""
	switch source {
	case "avenor.message.delta":
		e.Event = "agent.message_chunk"
	case "avenor.message.update":
		if nested, ok := raw["assistantMessageEvent"].(map[string]any); ok {
			payload = nested
		}
		switch field(payload, "type") {
		case "thinking_delta":
			e.Event = "agent.thought_chunk"
		case "toolcall_start":
			e.Event = "tool.call"
		case "toolcall_delta", "toolcall_update":
			e.Event, fallback = "tool.call_update", "running"
		case "toolcall_end":
			e.Event, fallback = "tool.call_update", "completed"
		default:
			e.Event = "agent.message_chunk"
		}
	case "avenor.tool.start":
		e.Event = "tool.call"
	case "avenor.tool.update":
		e.Event = "tool.call_update"
	case "avenor.tool.end":
		e.Event, fallback = "tool.call_update", "completed"
	}
	e.Alias = source != e.Event
	switch e.Event {
	case "agent.message_chunk":
		e.ChunkRole = "assistant"
	case "agent.thought_chunk":
		e.ChunkRole = "thought"
	case "user.message_chunk":
		e.ChunkRole = "user"
	case "tool.call":
		e.Tool = tool(payload, "running")
	case "tool.call_update":
		e.Tool = tool(payload, fallback)
	case "permission.request", "permission.response":
		e.Permission = permission(payload)
	}
	if e.ChunkRole != "" {
		e.Delta = ExtractEventText(payload)
	}
	e.SemanticFingerprint = e.fingerprint()
	return e, true
}
