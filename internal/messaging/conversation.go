package messaging

import (
	"cmp"
	"slices"
	"time"
)

// Conversation is the caller-visible unit of discovery. RunIDs records the
// contributing routes, not alternate destinations for a failed operation.
type Conversation struct {
	ConversationID       string   `json:"conversation_id"`
	Kind                 string   `json:"kind"`
	NodeID               string   `json:"node_id"`
	Node                 string   `json:"node,omitempty"`
	Backend              string   `json:"backend"`
	Model                string   `json:"model,omitempty"`
	SessionID            string   `json:"session_id"`
	ParentConversationID string   `json:"parent_conversation_id"`
	HasParent            bool     `json:"has_parent,omitempty"`
	Label                string   `json:"label"`
	Dir                  string   `json:"dir"`
	Repo                 string   `json:"repo,omitempty"`
	Groups               []string `json:"groups,omitempty"`
	WorkingOn            string   `json:"working_on"`
	WorkingOnAt          int64    `json:"working_on_updated_at"`
	Status               string   `json:"status"`
	ActivityAt           int64    `json:"activity_at"`
	LastSeen             int64    `json:"last_seen"`
	PendingPermission    bool     `json:"pending_permission"`
	TellTarget           *string  `json:"tell_target"`
	LastMessageTarget    *string  `json:"last_message_target"`
	RunIDs               []string `json:"run_ids"`
}

const (
	BranchRoute = iota
	LocalRoute
	HubRoute
)

// ConversationSource is one run's contribution before visibility filtering.
type ConversationSource struct {
	Conversation
	Authority     int
	ParentRunID   string
	ParentLocal   bool
	LastMessageAt int64
	RegisteredAt  time.Time
	HarnessNamed  bool
}

// ProjectConversations operates only on the caller's visible routes. Sibling
// branches can share a session identifier but not each other's run IDs.
func ProjectConversations(peers []Peer) []Conversation {
	groups := map[string][]Peer{}
	runs := map[string]Peer{}
	for _, p := range peers {
		if p.Source == nil {
			continue
		}
		id := p.Source.ConversationID
		groups[id] = append(groups[id], p)
		runs[p.RunID] = p
	}
	rows := make([]Conversation, 0, len(groups))
	for _, members := range groups {
		slices.SortFunc(members, func(a, b Peer) int {
			return cmp.Or(cmp.Compare(b.Source.Authority, a.Source.Authority), b.Source.RegisteredAt.Compare(a.Source.RegisteredAt), cmp.Compare(a.RunID, b.RunID))
		})
		best := members[0].Source
		c := best.Conversation
		c.Groups = nil
		if best.ParentRunID != "" {
			c.HasParent = true
			parent, visible := runs[best.ParentRunID]
			// A local child must not follow an upstream run that took the
			// missing parent's ID, or a local shadow of an upstream parent.
			if visible && (best.Authority != LocalRoute || best.ParentLocal == (parent.ParentKey != parent.RunID)) {
				c.ParentConversationID = parent.Source.ConversationID
			}
		}
		if _, visible := groups[c.ParentConversationID]; !visible {
			c.ParentConversationID = ""
		}
		c.RunIDs = make([]string, 0, len(members))
		for _, p := range members {
			c.RunIDs = append(c.RunIDs, p.RunID)
			c.Groups = append(c.Groups, p.Source.Groups...)
		}
		slices.Sort(c.RunIDs)
		slices.Sort(c.Groups)
		c.Groups = slices.Compact(c.Groups)
		c.TellTarget = nil
		c.LastMessageTarget = nil
		var last int64
		named := best.HarnessNamed
		for _, p := range members {
			s := p.Source
			if c.TellTarget == nil && s.TellTarget != nil && *s.TellTarget == p.RunID {
				c.TellTarget = s.TellTarget
			}
			c.LastSeen = max(c.LastSeen, s.LastSeen)
			if s.HarnessNamed && !named {
				c.Label = s.Label
				named = true
			}
			if c.Node == "" {
				c.Node = s.Node
			}
			if c.Model == "" {
				c.Model = s.Model
			}
			if c.Repo == "" {
				c.Repo = s.Repo
			}
			if c.Dir == "" {
				c.Dir = s.Dir
			}
			if s.WorkingOnAt > c.WorkingOnAt {
				c.WorkingOn, c.WorkingOnAt = s.WorkingOn, s.WorkingOnAt
			}
			if s.ActivityAt > c.ActivityAt {
				c.Status, c.ActivityAt, c.PendingPermission = s.Status, s.ActivityAt, s.PendingPermission
			}
			if s.LastMessageTarget != nil && slices.Contains(c.RunIDs, *s.LastMessageTarget) {
				if c.LastMessageTarget == nil || s.LastMessageAt > last {
					last, c.LastMessageTarget = s.LastMessageAt, s.LastMessageTarget
				}
			}
		}
		if c.LastMessageTarget == nil && c.TellTarget != nil {
			c.LastMessageTarget = c.TellTarget
		}
		rows = append(rows, c)
	}
	slices.SortFunc(rows, func(a, b Conversation) int { return cmp.Compare(a.ConversationID, b.ConversationID) })
	return rows
}
