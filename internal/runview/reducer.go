package runview

import (
	"cmp"
	"maps"
	"slices"
	"strings"

	"github.com/sdougbrown/avenor/internal/events"
)

type Limits struct {
	TranscriptEntries int `json:"transcript_entries"`
	TextChars         int `json:"text_chars"`
	ToolPreviewChars  int `json:"tool_preview_chars"`
	Tools             int `json:"tools"`
	Permissions       int `json:"permissions"`
	LegacyKeys        int `json:"legacy_keys"`
}

func DefaultLimits() Limits {
	return Limits{TranscriptEntries: 64, TextChars: 4000, ToolPreviewChars: 1000, Tools: 24, Permissions: 16, LegacyKeys: 128}
}

type TranscriptEntry struct {
	Kind        string   `json:"kind"`
	Event       string   `json:"event"`
	SourceEvent string   `json:"source_event"`
	Text        string   `json:"text,omitempty"`
	Title       string   `json:"title,omitempty"`
	Status      string   `json:"status,omitempty"`
	RequestID   string   `json:"request_id,omitempty"`
	Seq         *int64   `json:"seq,omitempty"`
	TS          *float64 `json:"ts,omitempty"`
}

type ToolState struct {
	ToolSummary
	StartedAt *float64 `json:"started_at,omitempty"`
	UpdatedAt *float64 `json:"updated_at,omitempty"`
	EndedAt   *float64 `json:"ended_at,omitempty"`
	Live      bool     `json:"live"`
}

type SnapshotView struct {
	Identity          Identity            `json:"identity"`
	Limits            Limits              `json:"limits"`
	LatestSeq         *int64              `json:"latest_seq,omitempty"`
	LastEvent         string              `json:"last_event,omitempty"`
	LastTS            *float64            `json:"last_ts,omitempty"`
	Phase             string              `json:"phase,omitempty"`
	PhaseLabel        string              `json:"phase_label,omitempty"`
	Ended             bool                `json:"ended"`
	StopReason        string              `json:"stop_reason,omitempty"`
	Usage             map[string]any      `json:"usage,omitempty"`
	FinalOutput       string              `json:"final_output,omitempty"`
	AssistantText     string              `json:"assistant_text"`
	ThoughtText       string              `json:"thought_text"`
	UserText          string              `json:"user_text"`
	Transcript        []TranscriptEntry   `json:"transcript"`
	Tools             []ToolState         `json:"tools"`
	LiveTools         []ToolState         `json:"live_tools"`
	PendingPermission *PermissionSummary  `json:"pending_permission,omitempty"`
	Permissions       []PermissionSummary `json:"permissions"`
}

type legacyKey struct {
	scope, event, delta, tool, permission, stopReason string
	ts                                                float64
	hasTS                                             bool
}

type Reducer struct {
	view                    SnapshotView
	seenSeqByScope          map[string]int64
	recentLegacyKeys        []legacyKey
	lastSemanticFingerprint string
	lastSourceEvent         string
}

// NewReducer uses defaults for unspecified (zero) limits.
func NewReducer(limits *Limits) *Reducer {
	l := DefaultLimits()
	if limits != nil {
		l.TranscriptEntries = max(1, cmp.Or(limits.TranscriptEntries, l.TranscriptEntries))
		l.TextChars = max(1, cmp.Or(limits.TextChars, l.TextChars))
		l.ToolPreviewChars = max(1, cmp.Or(limits.ToolPreviewChars, l.ToolPreviewChars))
		l.Tools = max(1, cmp.Or(limits.Tools, l.Tools))
		l.Permissions = max(1, cmp.Or(limits.Permissions, l.Permissions))
		l.LegacyKeys = max(1, cmp.Or(limits.LegacyKeys, l.LegacyKeys))
	}
	return &Reducer{seenSeqByScope: make(map[string]int64), view: SnapshotView{
		Limits: l, Transcript: []TranscriptEntry{}, Tools: []ToolState{}, Permissions: []PermissionSummary{},
	}}
}

func push[T any](items []T, item T, limit int) []T {
	if len(items) == limit {
		items = items[1:]
	}
	return append(items, item)
}

func (r *Reducer) accept(e NormalizedEvent) bool {
	scope := cmp.Or(e.RuntimeID, e.SessionID)
	if e.Seq != nil {
		if *e.Seq <= r.seenSeqByScope[scope] {
			return false
		}
		r.seenSeqByScope[scope] = *e.Seq
		return true
	}
	key := legacyKey{scope: scope, event: e.Event, delta: e.Delta, stopReason: e.StopReason}
	if e.TS != nil {
		key.ts, key.hasTS = *e.TS, true
	}
	if t := e.Tool; t != nil {
		key.tool = cmp.Or(t.ID, t.Title, t.Status)
	}
	if p := e.Permission; p != nil {
		key.permission = cmp.Or(p.RequestID, p.Question)
	}
	if slices.Contains(r.recentLegacyKeys, key) {
		return false
	}
	r.recentLegacyKeys = push(r.recentLegacyKeys, key, r.view.Limits.LegacyKeys)
	return true
}

func (i *Identity) merge(next Identity) {
	i.RuntimeID = cmp.Or(next.RuntimeID, i.RuntimeID)
	i.SessionID = cmp.Or(next.SessionID, i.SessionID)
	i.RunID = cmp.Or(next.RunID, i.RunID)
	i.RunLabel = cmp.Or(next.RunLabel, i.RunLabel)
	i.Backend = cmp.Or(next.Backend, i.Backend)
	i.Agent = cmp.Or(next.Agent, i.Agent)
	i.Model = cmp.Or(next.Model, i.Model)
	i.Dir = cmp.Or(next.Dir, i.Dir)
	i.ParentID = cmp.Or(next.ParentID, i.ParentID)
	i.EventPath = cmp.Or(next.EventPath, i.EventPath)
	if next.Children != nil {
		i.Children = next.Children
	}
}

// Apply reports whether a well-formed event advanced the reducer. Alias
// echoes advance the cursor but don't replay their semantic payload.
func (r *Reducer) Apply(raw map[string]any) bool {
	e, ok := NormalizeEvent(raw)
	return ok && r.ApplyNormalized(e)
}

// ApplyNormalized takes ownership of an event returned by NormalizeEvent.
func (r *Reducer) ApplyNormalized(e NormalizedEvent) bool {
	if !r.accept(e) {
		return false
	}
	v := &r.view
	v.Identity.merge(e.Identity)
	v.LatestSeq = cmp.Or(e.Seq, v.LatestSeq)
	v.LastEvent = e.Event
	v.LastTS = cmp.Or(e.TS, v.LastTS)
	v.Phase = cmp.Or(e.Phase, v.Phase)
	v.PhaseLabel = cmp.Or(e.PhaseLabel, v.PhaseLabel)
	v.StopReason = cmp.Or(e.StopReason, v.StopReason)
	if e.Usage != nil {
		if v.Usage == nil {
			v.Usage = make(map[string]any)
		}
		maps.Copy(v.Usage, e.Usage)
	}
	if e.FinalOutput != "" {
		v.FinalOutput = events.TailRunes(e.FinalOutput, v.Limits.TextChars)
	}
	echo := e.Alias && e.SemanticFingerprint != "" && e.SemanticFingerprint == r.lastSemanticFingerprint && e.SourceEvent != r.lastSourceEvent
	r.lastSourceEvent = e.SourceEvent
	r.lastSemanticFingerprint = cmp.Or(e.SemanticFingerprint, r.lastSemanticFingerprint)
	if !echo {
		v.reduce(e)
	}
	return true
}

func (v *SnapshotView) reduce(e NormalizedEvent) {
	entry := TranscriptEntry{Event: e.Event, SourceEvent: e.SourceEvent, Seq: e.Seq, TS: e.TS}
	switch e.Event {
	case "agent.message_chunk", "agent.thought_chunk", "user.message_chunk":
		if e.Delta == "" {
			return
		}
		entry.Kind, entry.Text = e.ChunkRole, events.TailRunes(e.Delta, v.Limits.TextChars)
		current := &v.AssistantText
		switch e.ChunkRole {
		case "thought":
			current = &v.ThoughtText
		case "user":
			current = &v.UserText
		}
		*current = events.TailRunes(*current+entry.Text, v.Limits.TextChars)
	case "tool.call", "tool.call_update":
		entry.Kind = "tool"
		if t := e.Tool; t != nil {
			t.Preview = events.TailRunes(t.Preview, v.Limits.ToolPreviewChars)
			entry.Text, entry.Title, entry.Status = t.Preview, cmp.Or(t.Title, t.Kind), t.Status
			v.mergeTool(e)
		}
	case "permission.request", "permission.response":
		entry.Kind = "permission"
		resolved := e.Event == "permission.response"
		if p := e.Permission; p != nil {
			entry.RequestID = p.RequestID
			if resolved {
				entry.Text = cmp.Or(p.Kind, p.Description)
			} else {
				entry.Text = cmp.Or(p.Question, p.Description, p.Tool)
			}
		}
		if !resolved {
			v.Phase, v.PhaseLabel = "waiting", cmp.Or(entry.Text, v.PhaseLabel)
		}
		v.mergePermission(e.Permission, resolved)
	case "agent.status":
		entry.Kind, entry.Text = "status", cmp.Or(e.PhaseLabel, e.Phase)
	case "session.start":
		v.Ended = false
		entry.Kind, entry.Text = "session", e.Backend
	case "session.end":
		v.finish()
		v.Phase = "done"
		entry.Kind, entry.Text, entry.Status = "session", cmp.Or(e.FinalOutput, e.StopReason), e.StopReason
	default:
		return
	}
	entry.Text = events.TailRunes(entry.Text, v.Limits.TextChars)
	if n := len(v.Transcript); n > 0 && entry.Text != "" {
		last := &v.Transcript[n-1]
		if last.Event == entry.Event && last.Kind == entry.Kind && last.Text != "" {
			last.Text = events.TailRunes(last.Text+entry.Text, v.Limits.TextChars)
			last.Seq, last.TS = cmp.Or(entry.Seq, last.Seq), cmp.Or(entry.TS, last.TS)
			return
		}
	}
	v.Transcript = push(v.Transcript, entry, v.Limits.TranscriptEntries)
}

func (v *SnapshotView) finish() {
	v.Ended = true
	v.PendingPermission = nil
	for i := range v.Tools {
		v.Tools[i].Live = false
	}
	v.FinalOutput = cmp.Or(v.FinalOutput, events.TailRunes(v.AssistantText, v.Limits.TextChars))
}

func (v *SnapshotView) mergeTool(e NormalizedEvent) {
	t := e.Tool
	i := slices.IndexFunc(v.Tools, func(s ToolState) bool { return s.Key == t.Key })
	if i < 0 {
		v.Tools = push(v.Tools, ToolState{}, v.Limits.Tools)
		i = len(v.Tools) - 1
	}
	s := &v.Tools[i]
	s.Key = t.Key
	s.ID = cmp.Or(t.ID, s.ID)
	s.Title = cmp.Or(t.Title, s.Title)
	s.Kind = cmp.Or(t.Kind, s.Kind)
	s.Status = cmp.Or(t.Status, s.Status)
	s.Preview = cmp.Or(t.Preview, s.Preview)
	s.StartedAt = cmp.Or(s.StartedAt, e.TS)
	s.UpdatedAt = cmp.Or(e.TS, s.UpdatedAt)
	s.Live = true
	if e.Event == "tool.call_update" {
		switch strings.ToLower(t.Status) {
		case "completed", "complete", "done", "failed", "cancelled", "canceled":
			s.Live = false
			s.EndedAt = cmp.Or(e.TS, s.EndedAt)
		}
	}
}

func (v *SnapshotView) mergePermission(p *PermissionSummary, resolved bool) {
	if resolved {
		p = cmp.Or(p, v.PendingPermission)
		v.PendingPermission = nil
		if p != nil {
			p.Kind = cmp.Or(p.Kind, "resolved")
		}
	} else if p != nil {
		v.PendingPermission = p
	}
	if p == nil {
		return
	}
	for i, existing := range v.Permissions {
		if p.RequestID != "" && existing.RequestID == p.RequestID {
			v.Permissions[i] = *p
			return
		}
	}
	v.Permissions = push(v.Permissions, *p, v.Limits.Permissions)
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	return new(*p)
}

// Snapshot publishes a point-in-time view without replay bookkeeping.
func (r *Reducer) Snapshot() SnapshotView {
	v := r.view
	v.LatestSeq = clonePtr(v.LatestSeq)
	v.LastTS = clonePtr(v.LastTS)
	v.Identity.Children = slices.Clone(v.Identity.Children)
	v.Usage = maps.Clone(v.Usage)
	v.Transcript = slices.Clone(v.Transcript)
	for i := range v.Transcript {
		entry := &v.Transcript[i]
		entry.Seq = clonePtr(entry.Seq)
		entry.TS = clonePtr(entry.TS)
	}
	v.Tools = slices.Clone(v.Tools)
	v.LiveTools = []ToolState{}
	for i := range v.Tools {
		tool := &v.Tools[i]
		tool.StartedAt = clonePtr(tool.StartedAt)
		tool.UpdatedAt = clonePtr(tool.UpdatedAt)
		tool.EndedAt = clonePtr(tool.EndedAt)
		if tool.Live {
			v.LiveTools = append(v.LiveTools, *tool)
		}
	}
	v.Permissions = slices.Clone(v.Permissions)
	for i := range v.Permissions {
		v.Permissions[i].Options = slices.Clone(v.Permissions[i].Options)
	}
	if v.PendingPermission != nil {
		p := *v.PendingPermission
		p.Options = slices.Clone(p.Options)
		v.PendingPermission = &p
	}
	return v
}
