package broker

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/sdougbrown/avenor/internal/messaging"
)

func (b *Broker) registerGroupRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /groups", b.withReadAuth(b.handleGroupRead))
	mux.HandleFunc("GET /groups/{name}/posts", b.withReadAuth(b.handleGroupRead))
	for _, action := range []string{"join", "leave", "posts", "summary", "close"} {
		mux.HandleFunc("POST /groups/{name}/"+action, b.withOperatorAuth(func(w http.ResponseWriter, r *http.Request) { b.handleGroupMutation(w, r, action) }))
	}
}

func groupResponse(status int, body any) messaging.GroupResponse {
	raw, _ := json.Marshal(body)
	return messaging.GroupResponse{Status: status, Body: raw}
}
func (f *groupFailure) response() messaging.GroupResponse {
	if f.conflict != nil {
		return groupResponse(f.status, f.conflict)
	}
	return groupResponse(f.status, map[string]any{"error": f.message, "code": f.code, "outcome": messaging.WireOutcomeFor(f.code)})
}

func (g *groupState) scope(request string, list bool) (string, *groupFailure) {
	if request == "all" && !list {
		return "", &groupFailure{status: 400, code: "invalid-request", message: "scope all is for list only"}
	}
	if request != "" && request != "local" && request != "hub" && request != "all" {
		return "", &groupFailure{status: 400, code: "invalid-scope", message: "unknown scope"}
	}
	switch g.role {
	case GroupRoleHub:
		if request == "local" {
			return "", &groupFailure{status: 400, code: "invalid-scope", message: "hub broker has no separate local scope"}
		}
		return "hub", nil
	case GroupRoleLinkedBranch:
		if request == "hub" || request == "" {
			return "hub", nil
		}
	default:
		if request == "hub" {
			return "", &groupFailure{status: 400, code: "no-hub-configured", message: "no hub configured"}
		}
	}
	return "local", nil
}

// groupTargets resolves explicit targets in the post's scope. Hubs use the
// caller-visible listing. Linked branches resolve local runs only because
// hub peers cannot read a branch-local group.
func (b *Broker) groupTargets(ctx context.Context, run string) ([]messaging.PeerRecord, error) {
	source := b.seam()
	if b.groups.role == GroupRoleLinkedBranch {
		source = b.LocalMessenger()
	}
	listing, err := source.Peers(ctx, messaging.PeersRequest{Generation: b.store.Generation()})
	return messaging.PeerRecords(listing, run, err)
}

// groupMemberView projects known members from the authority's full roster,
// not the scope-specific listing used by groupTargets.
func (b *Broker) groupMemberView(ctx context.Context) (groupView, error) {
	listing, err := b.LocalMessenger().Peers(ctx, messaging.PeersRequest{Generation: b.store.Generation()})
	if listing.Conversations == nil {
		listing.Conversations = messaging.ProjectConversations(listing.Peers)
	}
	view := make(groupView, len(listing.Conversations))
	for _, c := range listing.Conversations {
		view[c.ConversationID] = c
	}
	return view, err
}
func (b *Broker) handleGroupRead(w http.ResponseWriter, r *http.Request) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	name := r.PathValue("name")
	list := name == ""
	scope := q.Get("scope")
	limit, e1 := strconv.Atoi(cmp.Or(q.Get("limit"), "50"))
	after, e2 := strconv.ParseUint(cmp.Or(q.Get("after_seq"), "0"), 10, 64)
	closed, e3 := strconv.ParseBool(cmp.Or(q.Get("include_closed"), "false"))
	cursor := q.Get("cursor")
	if err != nil || e1 != nil || e2 != nil || e3 != nil || limit == 0 {
		writeCodedError(w, 400, "invalid pagination", "invalid-request")
		return
	}
	req := messaging.GroupRequest{Action: "read", Group: name, GroupMutation: groupMutation{Scope: scope}, Limit: limit, Cursor: cursor, IncludeClosed: closed, AfterSeq: after}
	if list {
		req.Action = "list"
	} else {
		req.From, req.Query = q.Get("from"), q.Get("query")
		if q.Has("before_seq") {
			req.BeforeSeq, err = strconv.ParseUint(q.Get("before_seq"), 10, 64)
		}
		if err == nil && q.Has("tail") {
			req.Tail, err = strconv.ParseBool(q.Get("tail"))
		}
		if err == nil && q.Has("omit_posts") {
			req.OmitPosts, err = strconv.ParseBool(q.Get("omit_posts"))
		}
		if err != nil {
			writeCodedError(w, 400, "invalid read options", "invalid-request")
			return
		}
	}
	b.serveGroup(w, r, req)
}

func validMutation(req *groupMutation, action string) bool {
	req.Body = strings.ReplaceAll(req.Body, "\r\n", "\n")
	req.Reason = strings.ReplaceAll(req.Reason, "\r\n", "\n")
	if req.Summary != nil {
		*req.Summary = strings.ReplaceAll(*req.Summary, "\r\n", "\n")
	}
	return (req.Role == nil || messaging.ValidGroupRole(*req.Role)) && len(req.Notify) <= 32 && messaging.ValidGroupText(req.Body, 8192) && messaging.ValidGroupText(req.Reason, 512) && (req.Summary == nil || messaging.ValidGroupText(*req.Summary, 4096)) && (action != "posts" || req.Body != "") && (action != "summary" || req.Summary != nil && req.ExpectedVersion != nil)
}

var groupCallerRequired = &groupFailure{status: 403, code: "caller-required", message: "a caller conversation is required"}

// operatorMayWrite reports whether an operator credential may call action.
func operatorMayWrite(action string) bool {
	switch action {
	case "posts", "summary", "close":
		return true
	}
	return false
}

func (b *Broker) commitGroup(run, name, action string, req groupMutation, operator *operatorCall) (groupResult, *groupFailure) {
	if operator != nil {
		conversation := messaging.Conversation{ConversationID: operatorSenderID, Label: operator.label, Node: operator.node}
		return b.groups.mutate(name, action, req, conversation, operatorSenderID, true)
	}
	generation := b.store.Generation()
	b.mu.RLock()
	defer b.mu.RUnlock()
	st := b.runs[run]
	if st == nil {
		return groupResult{}, groupCallerRequired
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()
	src := b.groupSourceLocked(st, generation)
	if src == nil || src.ConversationID == "" || st.peerUnavailableLocked(time.Now()) != "" {
		return groupResult{}, groupCallerRequired
	}
	return b.groups.mutate(name, action, req, src.Conversation, run, false)
}
func (b *Broker) handleGroupMutation(w http.ResponseWriter, r *http.Request, action string) {
	name := r.PathValue("name")
	if _, isOperator := operatorCallFrom(r.Context()); isOperator {
		if !operatorMayWrite(action) {
			writeCodedError(w, groupCallerRequired.status, groupCallerRequired.message, groupCallerRequired.code)
			return
		}
	} else if authenticatedCaller(r) == "" {
		writeCodedError(w, groupCallerRequired.status, groupCallerRequired.message, groupCallerRequired.code)
		return
	}
	var req groupMutation
	const maxGroupBody = 1 << 20 // 1 MiB
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxGroupBody+1))
	if err != nil {
		writeCodedError(w, 400, "invalid group request", "invalid-request")
		return
	}
	if len(raw) > maxGroupBody {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return
	}
	if !utf8.Valid(raw) || json.Unmarshal(raw, &req) != nil {
		writeCodedError(w, 400, "invalid group request", "invalid-request")
		return
	}
	b.serveGroup(w, r, messaging.GroupRequest{Group: name, Action: action, GroupMutation: req})
}
func (b *Broker) serveGroup(w http.ResponseWriter, r *http.Request, req messaging.GroupRequest) {
	res := b.group(r.Context(), req)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(res.Status)
	_, _ = w.Write(res.Body)
}
func (m localMessenger) Group(ctx context.Context, r messaging.GroupRequest) (messaging.GroupResponse, error) {
	return m.broker.group(ctx, r), nil
}

func (b *Broker) group(ctx context.Context, r messaging.GroupRequest) messaging.GroupResponse {
	run, _ := messaging.CallerRun(ctx)
	op, isOperator := operatorCallFrom(ctx)
	list := r.Action == "list"
	if !r.IsRead() && run == "" && !isOperator {
		return groupCallerRequired.response()
	}
	if isOperator && !r.IsRead() && !operatorMayWrite(r.Action) {
		return groupCallerRequired.response()
	}
	invalid := &groupFailure{status: 400, code: "invalid-request", message: "invalid group request"}
	if r.Limit == 0 {
		r.Limit = 50
	}
	if r.Limit < 1 || r.Limit > 100 || r.Cursor != "" && !messaging.ValidGroupName(r.Cursor) || !list && !messaging.ValidGroupName(r.Group) {
		return invalid.response()
	}
	switch r.Action {
	case "list":
	case "read":
		r.Query = strings.ReplaceAll(r.Query, "\r\n", "\n")
		if !r.ValidFilters() {
			return invalid.response()
		}
	case "join", "leave", "posts", "close", "summary":
		if !validMutation(&r.GroupMutation, r.Action) {
			return invalid.response()
		}
	default:
		return invalid.response()
	}
	if b.groups.role == GroupRoleLinkedBranch && !list && r.Scope == "" && b.groups.isLocalOnly(r.Group) {
		r.Scope = "local"
	}
	scope, fail := b.groups.scope(r.Scope, list)
	if fail != nil {
		return fail.response()
	}
	if b.groups.role == GroupRoleLinkedBranch && scope == "hub" {
		if isOperator {
			return (&groupFailure{status: 400, code: "invalid-scope", message: "operator writes to hub scope must call the hub"}).response()
		}
		return b.upstreamGroup(ctx, r)
	}
	if r.IsRead() {
		view, _ := b.groupMemberView(ctx)
		if list {
			body := b.groups.list(view, messaging.NormalizeGroupKey(r.Cursor), r.Limit, r.IncludeClosed)
			if r.Scope == "all" && b.groups.role == GroupRoleLinkedBranch {
				mergeGroupLists(body, b.upstreamGroup(ctx, r), r.Limit)
			}
			return groupResponse(200, body)
		}
		body := b.groups.read(messaging.NormalizeGroupKey(r.Group), view, groupReadOptions{
			after: r.AfterSeq, before: r.BeforeSeq, limit: r.Limit, from: r.From, query: r.Query,
			tail: r.Tail, omitPosts: r.OmitPosts,
		})
		if body == nil {
			return groupMissing.response()
		}
		return groupResponse(200, body)
	}
	req, name, action := r.GroupMutation, r.Group, r.Action
	req.Scope = scope
	var operator *operatorCall
	if isOperator {
		operator = &op
	}
	result, fail := b.commitGroup(run, name, action, req, operator)
	if fail != nil {
		return fail.response()
	}
	if action == "posts" {
		defer b.groups.inflight.Done()
	}
	view, memberErr := b.groupMemberView(ctx)
	view.project(result.group)
	body := map[string]any{"group": result.group}
	switch action {
	case "leave":
		body["left"] = result.left
	case "posts":
		body["notify_results"] = b.notifyGroup(ctx, &result, req, memberErr)
		body["post"] = result.post
	case "close":
		if result.reason != "" {
			body["reason"] = result.reason
		}
	}
	return groupResponse(200, body)
}

type groupUpstream interface {
	UpstreamGroup(context.Context, messaging.GroupRequest) (messaging.GroupResponse, error)
}

func (b *Broker) upstreamGroup(ctx context.Context, r messaging.GroupRequest) messaging.GroupResponse {
	b.mu.RLock()
	up, ok := b.parentLink.(groupUpstream)
	b.mu.RUnlock()
	if !ok {
		return (&groupFailure{status: 503, code: "hub-proxy-unconfigured", message: "hub proxy unconfigured"}).response()
	}
	r.Scope = "hub"
	res, err := up.UpstreamGroup(ctx, r)
	if err != nil || !json.Valid(res.Body) {
		return (&groupFailure{status: 502, code: "hub-unavailable", message: "no confirmed hub response"}).response()
	}
	return res
}

func mergeGroupLists(body map[string]any, res messaging.GroupResponse, limit int) {
	var hub struct {
		Groups []messaging.GroupListItem `json:"groups"`
		More   bool                      `json:"has_more"`
		Code   string                    `json:"code"`
	}
	if json.Unmarshal(res.Body, &hub) != nil || res.Status != 200 || hub.Groups == nil {
		body["partial"] = true
		body["hub_error"] = cmp.Or(hub.Code, "hub-unavailable")
		return
	}
	local := body["groups"].([]messaging.GroupListItem)
	// Keep rows non-nil: slices.Concat returns nil for two empty lists, and the
	// router rejects a null groups field.
	rows := append([]messaging.GroupListItem{}, local...)
	rows = append(rows, hub.Groups...)
	key := func(row messaging.GroupListItem) string { return messaging.NormalizeGroupKey(row.Name) }
	slices.SortStableFunc(rows, func(a, b messaging.GroupListItem) int { return strings.Compare(key(a), key(b)) })
	// A name cursor cannot split same-name rows across scopes. Keep ties
	// together, and never advance beyond an authority's incomplete page.
	more := body["has_more"].(bool) || hub.More
	end := min(limit, len(rows))
	for _, page := range []struct {
		rows []messaging.GroupListItem
		more bool
	}{{local, body["has_more"].(bool)}, {hub.Groups, hub.More}} {
		if page.more && len(page.rows) > 0 {
			last := key(page.rows[len(page.rows)-1])
			for end > 0 && key(rows[end-1]) > last {
				end--
			}
		}
	}
	if end > 0 && end < len(rows) && key(rows[end]) == key(rows[end-1]) {
		tie := key(rows[end])
		if key(rows[0]) == tie {
			for end < len(rows) && key(rows[end]) == tie {
				end++
			}
		} else {
			for key(rows[end-1]) == tie {
				end--
			}
		}
	}
	body["groups"] = rows[:end]
	body["has_more"] = more || end < len(rows)
	if body["has_more"].(bool) && end > 0 {
		body["next_cursor"] = rows[end-1].Name
	}
}

func groupNotice(s messaging.GroupSummary, p messaging.GroupPost) string {
	header, arg := "", ""
	if s.Scope == "local" {
		header = " (scope=local)"
		arg = `, scope="local"`
	}
	return fmt.Sprintf("[group #%s%s · seq %d] from %s (%s):\n%s\nCall avenor_group(action=\"read\", group=%q, after_seq=%d%s) to catch up.", s.Name, header, p.Seq, cmp.Or(p.FromLabel, p.FromRunID), p.FromNode, groupPreview(p.Body), s.Name, p.Seq-1, arg)
}
func (b *Broker) notifyGroup(ctx context.Context, result *groupResult, req groupMutation, memberErr error) []messaging.GroupNotifyResult {
	var records []messaging.PeerRecord
	var listingErr error
	if len(req.Notify) > 0 {
		records, listingErr = b.groupTargets(ctx, result.post.FromRunID)
	}
	p := &result.post
	notice := groupNotice(result.group, *p)
	seen := map[string]bool{}
	out := []messaging.GroupNotifyResult{}
	send := func(target, run, outcome string) {
		switch {
		case outcome != "":
		case run == "":
			outcome = "unavailable"
		case run == p.FromRunID:
			outcome = "self_skipped"
		case seen[run]:
			outcome = "duplicate_skipped"
		default:
			seen[run] = true
			payload, err := messaging.SendBody(p.FromRunID, run, notice, "agent")
			id, idErr := messaging.NewMsgID(time.Now(), time.Time{})
			if err != nil || idErr != nil {
				outcome = "unavailable"
			} else if err = b.Tell(ctx, messaging.TellRequest{FromRunID: p.FromRunID, ToRunID: run, Kind: "agent_message", Payload: payload, CorrelationID: id}); err == nil {
				outcome = "sent"
				p.Notified = append(p.Notified, run)
			} else if errors.Is(err, messaging.ErrTargetUnavailable) {
				outcome = "unavailable"
			} else {
				outcome = "uncertain"
			}
		}
		out = append(out, messaging.GroupNotifyResult{Target: target, RunID: run, Outcome: outcome})
	}
	for _, target := range req.Notify {
		if listingErr != nil {
			send(target, "", "incomplete_listing")
			continue
		}
		match := messaging.MatchPeerRecordsOnNode(records, target, target == "self", req.Node)
		c := match.Conversation
		switch {
		case match.Match == messaging.MatchAmbiguous:
			send(target, "", "ambiguous")
		case c == nil || c.TellTarget == nil:
			send(target, "", "unavailable")
		case c.ConversationID == p.FromConversationID:
			send(target, *c.TellTarget, "self_skipped")
		default:
			send(target, *c.TellTarget, "")
		}
	}
	if req.NotifyMembers {
		for _, m := range result.group.Members {
			if m.ConversationID == p.FromConversationID {
				continue
			}
			if m.Live {
				send(m.ConversationID, m.RunID, "")
			} else if memberErr != nil {
				send(m.ConversationID, "", "incomplete_listing")
			}
		}
	}
	if len(p.Notified) > 0 {
		b.groups.recordNotifications(*result)
	}
	return out
}
