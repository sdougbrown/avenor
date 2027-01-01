package runview

import (
	"cmp"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/runstate"
)

type InspectResult struct {
	RunID             string              `json:"run_id"`
	Label             string              `json:"label"`
	Status            map[string]any      `json:"status"`
	Snapshot          SnapshotView        `json:"snapshot"`
	Transcript        []TranscriptEntry   `json:"transcript"`
	Tools             []ToolState         `json:"tools"`
	LiveTools         []ToolState         `json:"live_tools"`
	Permissions       []PermissionSummary `json:"permissions"`
	PendingPermission *PermissionSummary  `json:"pending_permission,omitempty"`
	FinalOutput       string              `json:"final_output,omitempty"`
}

// BuildInspect overlays authoritative status on a possibly partial replay.
// A terminal status closes pending work even when history lacks session.end.
func BuildInspect(status map[string]any, rawEvents []map[string]any, limits *Limits) InspectResult {
	r := NewReducer(limits)
	for _, raw := range rawEvents {
		r.Apply(raw)
	}
	v := &r.view
	v.Identity.merge(identity(status))
	phase, hasPhase := status["phase"].(string)
	if hasPhase {
		v.Phase = phase
	}
	v.PhaseLabel = cmp.Or(field(status, "phase_label"), v.PhaseLabel)
	v.LatestSeq = cmp.Or(sequence(status["latest_seq"]), v.LatestSeq)
	v.StopReason = cmp.Or(field(status, "stop_reason"), v.StopReason)
	if usage, ok := status["usage"].(map[string]any); ok {
		v.Usage = usage
	}
	pending := status["pending_permission"]
	if pending == true {
		pending = status["permission"]
	}
	if details, ok := pending.(map[string]any); ok {
		v.PendingPermission = cmp.Or(permission(details), v.PendingPermission)
	}
	v.FinalOutput = events.TailRunes(cmp.Or(field(status, "final_output"), v.FinalOutput, v.AssistantText), v.Limits.TextChars)
	if runstate.IsTurnComplete(runstate.RuntimeStatus(field(status, "status")), runstate.Phase(phase)) {
		v.finish()
	}
	s := r.Snapshot()
	return InspectResult{RunID: s.Identity.RunID, Label: s.Identity.RunLabel, Status: status, Snapshot: s,
		Transcript: s.Transcript, Tools: s.Tools, LiveTools: s.LiveTools, Permissions: s.Permissions,
		PendingPermission: s.PendingPermission, FinalOutput: s.FinalOutput}
}
