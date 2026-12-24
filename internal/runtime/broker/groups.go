package broker

import (
	"cmp"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/sdougbrown/avenor/internal/messaging"
)

type GroupBrokerRole int

const (
	GroupRoleStandalone GroupBrokerRole = iota
	GroupRoleHub
	GroupRoleLinkedBranch
)

// Each role serves just one scope here. A linked branch never owns hub state.
type groupState struct {
	mu           sync.Mutex
	stopping     bool
	inflight     sync.WaitGroup
	role         GroupBrokerRole
	byName       map[string]*peerGroup
	localOnly    map[string]struct{}
	now          func() time.Time
	restoreGrace time.Duration
	store        *groupStore
}

type peerGroup struct {
	messaging.GroupSummary
	Posts             []messaging.GroupPost `json:"posts"`
	restoreGraceUntil time.Time
}

func newGroupState() *groupState {
	return &groupState{byName: make(map[string]*peerGroup), localOnly: make(map[string]struct{}), now: time.Now, restoreGrace: 15 * time.Minute}
}

// LocalGroupScope selects the scope owned by this broker, never an upstream hub.
func (b *Broker) LocalGroupScope() string {
	if b.groups.role == GroupRoleHub {
		return "hub"
	}
	return "local"
}

// ReserveLocalGroup keeps unscoped calls to this name on the branch until DeleteGroup.
func (b *Broker) ReserveLocalGroup(name string) {
	g := b.groups
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.stopping && g.role == GroupRoleLinkedBranch {
		g.localOnly[messaging.NormalizeGroupKey(name)] = struct{}{}
	}
}

func (g *groupState) isLocalOnly(name string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	_, ok := g.localOnly[messaging.NormalizeGroupKey(name)]
	return ok
}

// DeleteGroup releases an ephemeral group without retaining a tombstone.
func (b *Broker) DeleteGroup(name string) {
	g := b.groups
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopping {
		return
	}
	key := messaging.NormalizeGroupKey(name)
	delete(g.localOnly, key)
	if _, ok := g.byName[key]; ok {
		delete(g.byName, key)
		g.dirtyLocked()
	}
}

// ConfigureGroups sets the role before StartOn. Only the hub owns a snapshot.
func (b *Broker) ConfigureGroups(role GroupBrokerRole, path string) {
	g := b.groups
	g.role = role
	g.store = nil
	if role == GroupRoleHub && path != "" {
		g.store = newGroupStore(path)
	}
}

func (g *groupState) memberships() map[string][]string {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make(map[string][]string)
	for _, p := range g.byName {
		if p.ClosedAt != 0 {
			continue
		}
		name := p.Name
		if g.role == GroupRoleLinkedBranch {
			name = "local:" + name
		}
		for _, m := range p.Members {
			out[m.ConversationID] = append(out[m.ConversationID], name)
		}
	}
	return out
}

func (p *peerGroup) member(id string) int {
	return slices.IndexFunc(p.Members, func(m messaging.GroupMember) bool { return m.ConversationID == id })
}
func (p *peerGroup) summary() messaging.GroupSummary {
	s := p.GroupSummary
	s.Members = slices.Clone(p.Members)
	return s
}

// Presence belongs to the caller's view, never to the stored roster.
type groupView map[string]messaging.Conversation

func (v groupView) project(s messaging.GroupSummary) {
	for i, m := range s.Members {
		c, ok := v[m.ConversationID]
		if !ok {
			continue
		}
		m.Label, m.Node, m.Repo, m.Status = c.Label, c.Node, c.Repo, c.Status
		m.Model, m.WorkingOn, m.PendingPermission = c.Model, c.WorkingOn, c.PendingPermission
		if c.TellTarget != nil {
			m.Live = true
			m.RunID = *c.TellTarget
		}
		s.Members[i] = m
	}
}
func groupPreview(s string) string {
	if len(s) <= 240 {
		return s
	}
	n := 240
	for !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func (g *groupState) list(view groupView, cursor string, limit int, closed bool) map[string]any {
	g.mu.Lock()
	defer g.mu.Unlock()
	rows := make([]messaging.GroupListItem, 0, limit)
	size := 2
	next := ""
	more := false
	for _, key := range slices.Sorted(maps.Keys(g.byName)) {
		p := g.byName[key]
		if key <= cursor || p.ClosedAt != 0 && !closed {
			continue
		}
		row := messaging.GroupListItem{Name: p.Name, Scope: p.Scope, SummaryPreview: groupPreview(p.Summary), SummaryVersion: p.SummaryVersion, MemberCount: len(p.Members), PostCount: p.PostCount, LatestSeq: p.LatestSeq, UpdatedAt: p.UpdatedAt, ClosedAt: p.ClosedAt}
		for _, m := range p.Members {
			if c := view[m.ConversationID]; c.TellTarget != nil && c.Label != "" {
				row.MemberLabels = append(row.MemberLabels, c.Label)
				if len(row.MemberLabels) == 8 {
					break
				}
			}
		}
		encoded, _ := json.Marshal(row)
		size += len(encoded) + 1
		if len(rows) == limit || len(rows) > 0 && size > 256<<10 {
			more = true
			next = rows[len(rows)-1].Name
			break
		}
		rows = append(rows, row)
	}
	return map[string]any{"groups": rows, "has_more": more, "next_cursor": next}
}

type groupReadOptions struct {
	after, before   uint64
	limit           int
	from, query     string
	tail, omitPosts bool
}

func (g *groupState) read(key string, view groupView, o groupReadOptions) map[string]any {
	g.mu.Lock()
	p := g.byName[key]
	if p == nil {
		g.mu.Unlock()
		return nil
	}
	s := p.summary()
	var posts []messaging.GroupPost
	if !o.omitPosts {
		posts = slices.Clone(p.Posts)
	}
	g.mu.Unlock()
	view.project(s)
	if o.omitPosts {
		return map[string]any{"group": s, "posts": []messaging.GroupPost{}, "truncated": false, "has_more": false, "next_seq": s.LatestSeq}
	}
	after, limit := o.after, o.limit
	truncated := after > 0 && s.EarliestSeq > 0 && after < s.EarliestSeq-1
	next := after
	if truncated {
		next = s.EarliestSeq - 1
	}
	page := make([]messaging.GroupPost, 0, limit)
	size := 2
	more := false
	query := strings.ToLower(o.query)
	for i := range posts {
		if o.tail {
			i = len(posts) - 1 - i
		}
		post := posts[i]
		if post.Seq <= after || o.before > 0 && post.Seq >= o.before {
			continue
		}
		if o.from != "" && !strings.EqualFold(post.FromLabel, o.from) && post.FromRunID != o.from && post.FromConversationID != o.from {
			continue
		}
		if query != "" && !strings.Contains(strings.ToLower(post.Body), query) {
			continue
		}
		data, _ := json.Marshal(post)
		if len(page) > 0 {
			size++
		}
		size += len(data)
		if len(page) == limit || len(page) > 0 && size > 256<<10 {
			more = true
			break
		}
		page = append(page, post)
	}
	if o.tail {
		slices.Reverse(page)
	}
	if len(page) > 0 {
		next = page[len(page)-1].Seq
	}
	return map[string]any{"group": s, "posts": page, "truncated": truncated, "has_more": more, "next_seq": next}
}

type groupMutation = messaging.GroupMutation
type groupResult struct {
	reason string
	group  messaging.GroupSummary
	post   messaging.GroupPost
	owner  *peerGroup
	left   bool
}
type groupFailure struct {
	status        int
	code, message string
	conflict      *messaging.GroupConflict
}

var groupMissing = &groupFailure{status: 404, code: "group-not-found", message: "group not found"}

func (g *groupState) mutate(name, action string, req groupMutation, caller messaging.Conversation, run string, operator bool) (groupResult, *groupFailure) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopping {
		return groupResult{}, &groupFailure{status: 503, code: "broker-stopping", message: "broker stopping"}
	}
	now := g.now().Unix()
	key := messaging.NormalizeGroupKey(name)
	p := g.byName[key]
	var result groupResult
	if p == nil {
		if action != "join" && action != "posts" {
			return result, groupMissing
		}
		if len(g.byName) >= 256 {
			return result, &groupFailure{status: 409, code: "group-limit-reached", message: "group limit reached"}
		}
		p = &peerGroup{GroupSummary: messaging.GroupSummary{Name: name, Scope: req.Scope, CreatedAt: now, UpdatedAt: now}}
	} else if p.ClosedAt != 0 && action != "close" && action != "leave" {
		return result, &groupFailure{status: 409, code: "group-closed", message: "group closed"}
	}
	label := cmp.Or(caller.Label, run)
	id := caller.ConversationID
	i := p.member(id)
	changed := true
	switch action {
	case "join", "posts":
		if action == "join" && req.Summary != nil {
			if g.byName[key] != nil {
				return result, &groupFailure{status: 400, code: "invalid-request", message: "use /summary with expected_version to update an existing group's summary"}
			}
			if *req.Summary != "" {
				p.setSummary(*req.Summary, label, now)
			}
		}
		if i < 0 && !operator {
			if len(p.Members) >= 64 {
				return result, &groupFailure{status: 409, code: "group-member-limit", message: "member limit reached"}
			}
			i = len(p.Members)
			p.Members = append(p.Members, messaging.GroupMember{ConversationID: id, JoinedAt: now})
		}
		if action == "join" && req.Role != nil {
			p.Members[i].Role = *req.Role
		}
		if action == "posts" {
			result.post = p.appendPost(req.Body, caller, run, now)
			result.owner = p
			g.inflight.Add(1)
		}
		g.byName[key] = p
	case "leave":
		result.left = i >= 0
		changed = result.left
		if result.left {
			p.Members = slices.Delete(p.Members, i, i+1)
		}
	case "summary":
		if *req.ExpectedVersion != p.SummaryVersion {
			return result, &groupFailure{status: 409, conflict: &messaging.GroupConflict{Code: "version-conflict", Error: "summary version changed", CurrentVersion: p.SummaryVersion, CurrentSummary: p.Summary, SummaryUpdatedBy: p.SummaryUpdatedBy, SummaryUpdatedAt: p.SummaryUpdatedAt}}
		}
		p.setSummary(*req.Summary, label, now)
	case "close":
		changed = p.ClosedAt == 0
		if changed {
			if req.Reason != "" {
				result.reason = req.Reason
				p.appendPost(req.Reason, caller, run, now)
			}
			p.ClosedAt = now
		}
	}
	if changed {
		p.UpdatedAt = now
		g.dirtyLocked()
	}
	result.group = p.summary()
	return result, nil
}
func (p *peerGroup) setSummary(text, by string, now int64) {
	p.Summary = text
	p.SummaryVersion++
	p.SummaryUpdatedAt = now
	p.SummaryUpdatedBy = by
}
func (p *peerGroup) appendPost(body string, c messaging.Conversation, run string, now int64) messaging.GroupPost {
	p.LatestSeq++
	post := messaging.GroupPost{Seq: p.LatestSeq, At: now, FromConversationID: c.ConversationID, FromRunID: run, FromLabel: c.Label, FromNode: c.Node, Body: body}
	if len(p.Posts) == 200 {
		p.Posts[0] = messaging.GroupPost{}
		p.Posts = p.Posts[1:]
	}
	p.Posts = append(p.Posts, post)
	p.EarliestSeq = p.Posts[0].Seq
	p.PostCount = len(p.Posts)
	return post
}
func (g *groupState) recordNotifications(result groupResult) {
	g.mu.Lock()
	defer g.mu.Unlock()
	p := g.byName[messaging.NormalizeGroupKey(result.group.Name)]
	post := result.post
	// A slow tell can outlive eviction or even name reuse. Published slices are immutable.
	if p == result.owner && post.Seq >= p.EarliestSeq {
		idx := int(post.Seq - p.EarliestSeq)
		if idx >= 0 && idx < len(p.Posts) && p.Posts[idx].Seq == post.Seq {
			p.Posts[idx].Notified = slices.Clone(post.Notified)
			g.dirtyLocked()
		}
	}
}

func (g *groupState) migrateLocked(oldID, newID string) {
	if g.stopping || oldID == "" || oldID == newID {
		return
	}
	for _, p := range g.byName {
		if p.ClosedAt != 0 {
			continue
		}
		if i := p.member(oldID); i >= 0 {
			if newID == "" || p.member(newID) >= 0 {
				p.Members = slices.Delete(p.Members, i, i+1)
			} else {
				p.Members[i].ConversationID = newID
			}
			g.dirtyLocked()
		}
	}
}

// Route changes and group writes take locks in broker, run, groups order.
func (b *Broker) groupSourceLocked(st *RunState, generation string) *messaging.ConversationSource {
	var info SessionInfo
	if st.Info != nil {
		info = *st.Info
	}
	info.RunID = st.RunID
	info.Label = st.labelLocked()
	return b.conversationSourceLocked(st, info, generation)
}
func (b *Broker) pruneRetiredConversationGroups(st *RunState) {
	if b.groups == nil {
		return
	}
	generation := b.store.Generation()
	if !b.mu.TryLock() {
		return
	}
	defer b.mu.Unlock()
	if !st.Mu.TryLock() {
		return
	}
	src := b.groupSourceLocked(st, generation)
	st.Mu.Unlock()
	if src == nil {
		return
	}
	b.sweepGroupsLocked(src.ConversationID, generation)
}

// A missed retirement hook is repaired on the next sweep. Never wait for a
// busy route on the retirement path or interpret contention as absence.
func (b *Broker) sweepGroupsLocked(retired, generation string) {
	g := b.groups
	live := map[string]bool{}
	now := g.now()
	for _, st := range b.runs {
		if !st.Mu.TryLock() {
			return
		}
		if st.peerUnavailableLocked(now) == "" {
			if src := b.groupSourceLocked(st, generation); src != nil && src.TellTarget != nil {
				live[src.ConversationID] = true
			}
		}
		st.Mu.Unlock()
	}
	if !g.mu.TryLock() {
		return
	}
	defer g.mu.Unlock()
	if g.stopping {
		return
	}
	if retired != "" {
		if !live[retired] {
			g.migrateLocked(retired, "")
		}
		return
	}
	for key, p := range g.byName {
		if p.ClosedAt > 0 {
			if now.Sub(time.Unix(p.ClosedAt, 0)) >= 2*time.Hour {
				delete(g.byName, key)
				g.dirtyLocked()
			}
			continue
		}
		if now.Before(p.restoreGraceUntil) {
			continue
		}
		before := len(p.Members)
		p.Members = slices.DeleteFunc(p.Members, func(m messaging.GroupMember) bool { return !live[m.ConversationID] })
		if before != len(p.Members) {
			g.dirtyLocked()
		}
		activity := max(p.CreatedAt, p.SummaryUpdatedAt)
		if len(p.Posts) > 0 {
			activity = max(activity, p.Posts[len(p.Posts)-1].At)
		}
		if len(p.Members) == 0 && now.Sub(time.Unix(activity, 0)) >= 24*time.Hour {
			delete(g.byName, key)
			g.dirtyLocked()
		}
	}
}
