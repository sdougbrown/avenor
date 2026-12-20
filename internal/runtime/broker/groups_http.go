package broker

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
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
		mux.HandleFunc("POST /groups/{name}/"+action, b.withReadAuth(func(w http.ResponseWriter, r *http.Request) { b.handleGroupMutation(w, r, action) }))
	}
}

func (f *groupFailure) write(w http.ResponseWriter) {
	if f.conflict != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(f.status)
		_ = json.NewEncoder(w).Encode(f.conflict)
		return
	}
	writeCodedError(w, f.status, f.message, f.code)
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
			return "", &groupFailure{status: 503, code: "hub-proxy-unconfigured", message: "hub proxy unconfigured"}
		}
	default:
		if request == "hub" {
			return "", &groupFailure{status: 400, code: "no-hub-configured", message: "no hub configured"}
		}
	}
	return "local", nil
}

func (b *Broker) groupListing(ctx context.Context) (groupView, messaging.PeersResult, error) {
	listing, err := b.seam().Peers(ctx, messaging.PeersRequest{Generation: b.store.Generation()})
	if listing.Conversations == nil {
		listing.Conversations = messaging.ProjectConversations(listing.Peers)
	}
	view := make(groupView, len(listing.Conversations))
	for _, c := range listing.Conversations {
		view[c.ConversationID] = c
	}
	return view, listing, err
}
func (b *Broker) handleGroupRead(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	name := r.PathValue("name")
	list := name == ""
	scope := q.Get("scope")
	if _, fail := b.groups.scope(scope, list); fail != nil {
		fail.write(w)
		return
	}
	limit, e1 := strconv.Atoi(cmp.Or(q.Get("limit"), "50"))
	after, e2 := strconv.ParseUint(cmp.Or(q.Get("after_seq"), "0"), 10, 64)
	closed, e3 := strconv.ParseBool(cmp.Or(q.Get("include_closed"), "false"))
	cursor := q.Get("cursor")
	if e1 != nil || limit < 1 || limit > 100 || e2 != nil || e3 != nil || cursor != "" && !messaging.ValidGroupName(cursor) || !list && !messaging.ValidGroupName(name) {
		writeCodedError(w, 400, "invalid group or pagination", "invalid-request")
		return
	}
	view, _, _ := b.groupListing(r.Context())
	if list {
		body := b.groups.list(view, messaging.NormalizeGroupKey(cursor), limit, closed)
		if scope == "all" && b.groups.role == GroupRoleLinkedBranch {
			body["partial"] = true
			body["hub_error"] = "hub-proxy-unconfigured"
		}
		writeJSONBody(w, 200, body)
		return
	}
	body := b.groups.read(messaging.NormalizeGroupKey(name), view, after, limit)
	if body == nil {
		groupMissing.write(w)
		return
	}
	writeJSONBody(w, 200, body)
}

func (req *groupMutation) valid(action string) bool {
	req.Body = strings.ReplaceAll(req.Body, "\r\n", "\n")
	req.Reason = strings.ReplaceAll(req.Reason, "\r\n", "\n")
	if req.Summary != nil {
		*req.Summary = strings.ReplaceAll(*req.Summary, "\r\n", "\n")
	}
	return (req.Role == nil || messaging.ValidGroupRole(*req.Role)) && len(req.Notify) <= 32 && messaging.ValidGroupText(req.Body, 8192) && messaging.ValidGroupText(req.Reason, 512) && (req.Summary == nil || messaging.ValidGroupText(*req.Summary, 4096)) && (action != "posts" || req.Body != "") && (action != "summary" || req.Summary != nil && req.ExpectedVersion != nil)
}

var groupCallerRequired = &groupFailure{status: 403, code: "caller-required", message: "a caller conversation is required"}

func (b *Broker) commitGroup(run, name, action string, req groupMutation) (groupResult, *groupFailure) {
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
	return b.groups.mutate(name, action, req, src.Conversation, run)
}
func (b *Broker) handleGroupMutation(w http.ResponseWriter, r *http.Request, action string) {
	run := authenticatedCaller(r)
	if run == "" {
		groupCallerRequired.write(w)
		return
	}
	name := r.PathValue("name")
	var req groupMutation
	raw, err := io.ReadAll(r.Body)
	if err != nil || !utf8.Valid(raw) || json.Unmarshal(raw, &req) != nil || !messaging.ValidGroupName(name) || !req.valid(action) {
		writeCodedError(w, 400, "invalid group request", "invalid-request")
		return
	}
	scope, fail := b.groups.scope(req.Scope, false)
	if fail != nil {
		fail.write(w)
		return
	}
	req.Scope = scope
	result, fail := b.commitGroup(run, name, action, req)
	if fail != nil {
		fail.write(w)
		return
	}
	if action == "posts" {
		defer b.groups.inflight.Done()
	}
	view, listing, listingErr := b.groupListing(r.Context())
	view.project(result.group)
	body := map[string]any{"group": result.group}
	switch action {
	case "leave":
		body["left"] = result.left
	case "posts":
		records, err := messaging.PeerRecords(listing, run, listingErr)
		body["notify_results"] = b.notifyGroup(r.Context(), &result, req, records, err)
		body["post"] = result.post
	}
	writeJSONBody(w, 200, body)
}

func groupNotice(s messaging.GroupSummary, p messaging.GroupPost) string {
	header, arg := "", ""
	if s.Scope == "local" {
		header = " (scope=local)"
		arg = `, scope="local"`
	}
	return fmt.Sprintf("[group #%s%s · seq %d] from %s (%s):\n%s\nCall avenor_group(action=\"read\", group=%q, after_seq=%d%s) to catch up.", s.Name, header, p.Seq, cmp.Or(p.FromLabel, p.FromRunID), p.FromNode, groupPreview(p.Body), s.Name, p.Seq-1, arg)
}
func (b *Broker) notifyGroup(ctx context.Context, result *groupResult, req groupMutation, records []messaging.PeerRecord, listingErr error) []messaging.GroupNotifyResult {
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
			} else if listingErr != nil {
				send(m.ConversationID, "", "incomplete_listing")
			}
		}
	}
	if len(p.Notified) > 0 {
		b.groups.recordNotifications(*result)
	}
	return out
}
