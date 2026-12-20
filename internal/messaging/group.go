package messaging

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"
	"unicode/utf8"
)

var groupName = regexp.MustCompile("^[A-Za-z0-9._-]{1,64}$")

func ValidGroupName(name string) bool {
	switch NormalizeGroupKey(name) {
	case ".", "..", "all", "members":
		return false
	}
	return groupName.MatchString(name)
}
func NormalizeGroupKey(name string) string { return strings.ToLower(name) }
func ValidGroupRole(role string) bool {
	return utf8.ValidString(role) && utf8.RuneCountInString(role) <= 64 && !disallowedIdentifierRunes(role)
}
func ValidGroupText(text string, maxBytes int) bool {
	if len(text) > maxBytes || !utf8.ValidString(text) {
		return false
	}
	for _, r := range text {
		if r != '\n' && r != '\t' && disallowedIdentifierRune(r) {
			return false
		}
	}
	return true
}

type GroupMember struct {
	ConversationID    string `json:"conversation_id"`
	RunID             string `json:"run_id,omitempty"`
	Label             string `json:"label,omitempty"`
	Node              string `json:"node,omitempty"`
	Repo              string `json:"repo,omitempty"`
	Status            string `json:"status,omitempty"`
	Model             string `json:"model,omitempty"`
	WorkingOn         string `json:"working_on,omitempty"`
	PendingPermission bool   `json:"pending_permission,omitempty"`
	Role              string `json:"role,omitempty"`
	JoinedAt          int64  `json:"joined_at"`
	Live              bool   `json:"live"`
}
type GroupPost struct {
	Seq                uint64   `json:"seq"`
	At                 int64    `json:"at"`
	FromConversationID string   `json:"from_conversation_id"`
	FromRunID          string   `json:"from_run_id"`
	FromLabel          string   `json:"from_label,omitempty"`
	FromNode           string   `json:"from_node,omitempty"`
	Body               string   `json:"body"`
	Notified           []string `json:"notified,omitempty"`
}
type GroupListItem struct {
	Name           string   `json:"name"`
	Scope          string   `json:"scope"`
	SummaryPreview string   `json:"summary_preview,omitempty"`
	SummaryVersion uint64   `json:"summary_version"`
	MemberCount    int      `json:"member_count"`
	MemberLabels   []string `json:"member_labels,omitempty"`
	PostCount      int      `json:"post_count"`
	LatestSeq      uint64   `json:"latest_seq"`
	UpdatedAt      int64    `json:"updated_at"`
	ClosedAt       int64    `json:"closed_at,omitempty"`
}
type GroupSummary struct {
	Name             string        `json:"name"`
	Scope            string        `json:"scope"`
	Summary          string        `json:"summary,omitempty"`
	SummaryVersion   uint64        `json:"summary_version"`
	SummaryUpdatedBy string        `json:"summary_updated_by,omitempty"`
	SummaryUpdatedAt int64         `json:"summary_updated_at,omitempty"`
	CreatedAt        int64         `json:"created_at"`
	UpdatedAt        int64         `json:"updated_at"`
	ClosedAt         int64         `json:"closed_at,omitempty"`
	EarliestSeq      uint64        `json:"earliest_seq"`
	LatestSeq        uint64        `json:"latest_seq"`
	PostCount        int           `json:"post_count"`
	Members          []GroupMember `json:"members"`
}
type GroupNotifyResult struct {
	Target  string `json:"target"`
	Outcome string `json:"outcome"`
	RunID   string `json:"run_id,omitempty"`
	Detail  string `json:"detail,omitempty"`
}

// GroupProvider returns authority responses (including CAS conflicts) intact.
// An error means there is no confirmed response; never replay a mutation.
type GroupProvider interface {
	Group(context.Context, GroupRequest) (GroupResponse, error)
}
type GroupRequest struct {
	Action, Group string
	IncludeClosed bool
	Cursor        string
	Limit         int
	AfterSeq      uint64
	BeforeSeq     uint64
	From          string
	Query         string
	Tail          bool
	OmitPosts     bool
	GroupMutation
}

func ValidGroupFilter(text string, maxBytes int) bool {
	return len(text) <= maxBytes && utf8.ValidString(text) && !disallowedIdentifierRunes(text)
}

func (r GroupRequest) ValidFilters() bool {
	return ValidGroupFilter(r.From, 128) && ValidGroupFilter(r.Query, 256)
}

func (r GroupRequest) IsRead() bool { return r.Action == "list" || r.Action == "read" }

type GroupResponse struct {
	Status int
	Body   json.RawMessage
}
type GroupMutation struct {
	Scope           string   `json:"scope"`
	Role            *string  `json:"role"`
	Summary         *string  `json:"summary"`
	ExpectedVersion *uint64  `json:"expected_version"`
	Reason          string   `json:"reason"`
	Body            string   `json:"body"`
	Notify          []string `json:"notify"`
	NotifyMembers   bool     `json:"notify_members"`
	Node            string   `json:"node"`
}

type GroupConflict struct {
	Code             string `json:"code"`
	Error            string `json:"error"`
	CurrentVersion   uint64 `json:"current_version"`
	CurrentSummary   string `json:"current_summary"`
	SummaryUpdatedBy string `json:"summary_updated_by,omitempty"`
	SummaryUpdatedAt int64  `json:"summary_updated_at,omitempty"`
}
