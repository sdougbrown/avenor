package router

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/sdougbrown/avenor/internal/channelwrap"
	"github.com/sdougbrown/avenor/internal/messaging"
)

type GroupResult struct {
	Action        string                        `json:"-"`
	Outcome       string                        `json:"-"`
	Conflict      *messaging.GroupConflict      `json:"-"`
	Groups        []messaging.GroupListItem     `json:"groups"`
	NextCursor    string                        `json:"next_cursor"`
	Partial       bool                          `json:"partial"`
	HubError      string                        `json:"hub_error"`
	HasMore       bool                          `json:"has_more"`
	Group         *messaging.GroupSummary       `json:"group"`
	Posts         []messaging.GroupPost         `json:"posts"`
	NextSeq       uint64                        `json:"next_seq"`
	Truncated     bool                          `json:"truncated"`
	Left          bool                          `json:"left"`
	Post          *messaging.GroupPost          `json:"post"`
	NotifyResults []messaging.GroupNotifyResult `json:"notify_results"`
	Reason        string                        `json:"reason"`
}

func groupRequest(raw json.RawMessage) (messaging.GroupRequest, error) {
	var fields map[string]json.RawMessage
	var r messaging.GroupRequest
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return r, invalidRequest("group", "expected an object")
	}
	r.Action = "list"
	if v, ok := fields["action"]; ok {
		if json.Unmarshal(v, &r.Action) != nil || string(v) == "null" {
			return r, invalidRequest("group", "expected a string action")
		}
	}
	action := r.Action
	delete(fields, "action")
	allowed := map[string]any{"scope": &r.Scope}
	if action != "list" {
		allowed["group"] = &r.Group
	}
	var targets []*string
	switch action {
	case "list":
		allowed["include_closed"] = &r.IncludeClosed
		allowed["cursor"] = &r.Cursor
		allowed["limit"] = &r.Limit
	case "join":
		allowed["role"] = &r.Role
		allowed["summary"] = &r.Summary
	case "leave":
	case "read":
		allowed["after_seq"] = &r.AfterSeq
		allowed["limit"] = &r.Limit
	case "post":
		allowed["message"] = &r.Body
		allowed["notify"] = &targets
		allowed["notify_members"] = &r.NotifyMembers
		allowed["node"] = &r.Node
	case "update":
		allowed["summary"] = &r.Summary
		allowed["expected_version"] = &r.ExpectedVersion
	case "close":
		allowed["reason"] = &r.Reason
	default:
		return r, &ToolError{Code: "invalid_action", Message: "Expected list, join, leave, post, read, update or close."}
	}
	for k, v := range fields {
		dst, ok := allowed[k]
		if !ok || string(v) == "null" || json.Unmarshal(v, dst) != nil {
			return r, invalidRequest(action, "unexpected or invalid field "+quote(k))
		}
	}
	if action != "list" && !messaging.ValidGroupName(r.Group) {
		return r, invalidRequest(action, "a valid group name is required")
	}
	if _, ok := fields["scope"]; ok && r.Scope != "hub" && r.Scope != "local" && !(action == "list" && r.Scope == "all") {
		return r, invalidRequest(action, "invalid scope")
	}
	if _, ok := fields["limit"]; ok && (r.Limit < 1 || r.Limit > 100) {
		return r, invalidRequest(action, "limit must be 1..100")
	}
	if action == "update" && (r.ExpectedVersion == nil || r.Summary == nil) {
		return r, invalidRequest(action, "summary and expected_version are required")
	}
	if action == "post" && r.Body == "" {
		return r, invalidRequest(action, "message is required")
	}
	if len(targets) > 32 {
		return r, invalidRequest(action, "at most 32 notify targets")
	}
	for _, v := range targets {
		if v == nil {
			return r, invalidRequest(action, "notify targets must be strings")
		}
		r.Notify = append(r.Notify, *v)
	}
	return r, nil
}

func ExecuteGroup(ctx context.Context, p messaging.GroupProvider, rawArgs json.RawMessage) (GroupResult, error) {
	req, err := groupRequest(rawArgs)
	if err != nil {
		return GroupResult{}, err
	}
	action := req.Action
	switch action {
	case "post":
		req.Action = "posts"
	case "update":
		req.Action = "summary"
	}
	resp, err := p.Group(ctx, req)
	if err != nil {
		return GroupResult{}, refused(err)
	}
	res := GroupResult{Action: action, Outcome: "ok"}
	malformed := &ToolError{Code: "invalid_response", Message: "Invalid group response."}
	if resp.Status != 200 {
		var failure messaging.GroupConflict
		if json.Unmarshal(resp.Body, &failure) != nil || failure.Code == "" {
			return GroupResult{}, malformed
		}
		if resp.Status == 409 && failure.Code == "version-conflict" {
			res.Outcome = "version_conflict"
			res.Conflict = &failure
			return res, nil
		}
		return GroupResult{}, &ToolError{Code: strings.ReplaceAll(failure.Code, "-", "_"), Message: failure.Error, Facts: map[string]string{"action": action, "code": failure.Code}}
	}
	if json.Unmarshal(resp.Body, &res) != nil || action == "list" && res.Groups == nil ||
		action != "list" && res.Group == nil || action == "post" && res.Post == nil {
		return GroupResult{}, malformed
	}
	return res, nil
}

func GroupDetails(res GroupResult) map[string]any { d, _ := renderGroup(res); return d }
func GroupContent(res GroupResult) string         { _, s := renderGroup(res); return s }

// Frame the same values in both views without changing the wire result.
func renderGroup(res GroupResult) (map[string]any, string) {
	d := map[string]any{"action": res.Action, "outcome": res.Outcome}
	var b strings.Builder
	fmt.Fprintf(&b, "%s: %s", res.Action, res.Outcome)
	framed := false
	frame := func(field, value string) string {
		if value == "" {
			return ""
		}
		framed = true
		block := channelwrap.ChannelBlock(value, channelwrap.AgentName("agent"), map[string]string{"field": field})
		fmt.Fprintf(&b, "\n%s", block)
		return block
	}
	if c := res.Conflict; c != nil {
		d["current_version"] = c.CurrentVersion
		d["summary_updated_by"] = c.SummaryUpdatedBy
		d["summary_updated_at"] = c.SummaryUpdatedAt
		fmt.Fprintf(&b, " current_version=%d summary_updated_by=%q summary_updated_at=%d. Merge changes before retrying with expected_version=%d.", c.CurrentVersion, c.SummaryUpdatedBy, c.SummaryUpdatedAt, c.CurrentVersion)
		d["current_summary"] = frame("current_summary", c.CurrentSummary)
	} else if res.Action == "list" {
		rows := slices.Clone(res.Groups)
		for i, g := range rows {
			fmt.Fprintf(&b, "\n%s (%s) members=%d posts=%d summary_version=%d closed=%t", g.Name, g.Scope, g.MemberCount, g.PostCount, g.SummaryVersion, g.ClosedAt != 0)
			rows[i].SummaryPreview = frame("summary_preview", g.SummaryPreview)
		}
		d["groups"] = rows
		d["has_more"] = res.HasMore
		d["next_cursor"] = res.NextCursor
		if res.HasMore {
			fmt.Fprintf(&b, "\nnext_cursor=%q", res.NextCursor)
		}
		if res.Partial {
			d["partial"] = true
			d["hub_error"] = res.HubError
			fmt.Fprintf(&b, "\npartial: %s", res.HubError)
		}
	} else if res.Group != nil {
		g := *res.Group
		fmt.Fprintf(&b, " %s (%s) summary_version=%d closed=%t", g.Name, g.Scope, g.SummaryVersion, g.ClosedAt != 0)
		g.Summary = frame("summary", g.Summary)
		g.Members = slices.Clone(g.Members)
		for i, m := range g.Members {
			fmt.Fprintf(&b, "\nmember %q %q run=%q live=%t", m.ConversationID, m.Label, m.RunID, m.Live)
			g.Members[i].Role = frame("role", m.Role)
			g.Members[i].WorkingOn = frame("working_on", m.WorkingOn)
		}
		d["group"] = g
		post := func(p messaging.GroupPost) messaging.GroupPost {
			fmt.Fprintf(&b, "\npost seq=%d from=%q run=%q", p.Seq, p.FromConversationID, p.FromRunID)
			p.Body = frame("body", p.Body)
			return p
		}
		switch res.Action {
		case "read":
			posts := slices.Clone(res.Posts)
			for i, p := range posts {
				posts[i] = post(p)
			}
			d["posts"] = posts
			d["next_seq"] = res.NextSeq
			d["has_more"] = res.HasMore
			d["truncated"] = res.Truncated
			fmt.Fprintf(&b, "\nnext_seq=%d has_more=%t truncated=%t", res.NextSeq, res.HasMore, res.Truncated)
		case "leave":
			d["left"] = res.Left
			fmt.Fprintf(&b, "\nleft=%t", res.Left)
		case "close":
			if res.Reason != "" {
				d["reason"] = frame("reason", res.Reason)
			}
		case "post":
			d["post"] = post(*res.Post)
			d["notified"] = len(res.Post.Notified)
			d["notify_results"] = res.NotifyResults
			fmt.Fprintf(&b, "\nnotified=%d", len(res.Post.Notified))
			for _, n := range res.NotifyResults {
				if n.Outcome != "sent" {
					fmt.Fprintf(&b, "\n%q: %s", n.Target, n.Outcome)
				}
			}
		}
	}
	if framed {
		d["untrusted_content_note"] = strings.TrimSpace(channelwrap.UntrustedInstruction())
		b.WriteString(channelwrap.UntrustedInstruction())
	}
	return d, b.String()
}
