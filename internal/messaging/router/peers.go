package router

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/sdougbrown/avenor/internal/channelwrap"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/tooladmission"
)

// peersActionVocabulary is the peers action union in declaration order. It is
// the peers twin of the message action enum: the schema's action enum, the
// peers applicability table's keys and this list must hold the same five names
// in the same order (TestPeersActionVocabulary), and no message action ever
// appears in any of them.
var peersActionVocabulary = []string{"list", "rename", "last", "update", "search"}

// peersDefaultAction is what an omitted action means. The schema publishes it
// as the list variant's default, and the executor applies it before admission,
// so {} lists peers instead of failing; a present action that is not a string
// stays an invalid action.
const peersDefaultAction = "list"

// peersInput is the decoded avenor_peers call. Admission has already been
// decided against the peers applicability table.
type peersInput struct {
	Action    string `json:"action"`
	Name      string `json:"name"`
	SessionID string `json:"session_id"`
	Target    string `json:"target"`
	WorkingOn string `json:"working_on"`
	Query     string `json:"query"`
	Repo      string `json:"repo"`
	Harness   string `json:"harness"`
	Node      string `json:"node"`
}

// ExecutePeers routes one avenor_peers call. An omitted action is list; a
// present but non-string or unknown action is one invalid action, the code and
// text the message router uses for an invalid action. `list` and `last` make no
// transport write and publish no event; `rename`'s single write belongs to
// SessionRename.
func ExecutePeers(ctx context.Context, p Provider, input json.RawMessage) (Result, error) {
	fields, err := decodeObject(input)
	if err != nil {
		return Result{}, peersInvalidAction()
	}
	action, ok := tooladmission.FieldString(fields, "action")
	if !ok {
		if _, present := fields["action"]; present {
			return Result{}, peersInvalidAction()
		}
		action = peersDefaultAction
		fields["action"] = json.RawMessage(`"` + peersDefaultAction + `"`)
	}
	table := messaging.PeersApplicabilityTable()
	entry, known := table[action]
	if !known {
		return Result{}, peersInvalidAction()
	}
	if detail := engine.ValidateFields(fields, entry); detail != "" {
		return Result{}, invalidRequest(action, detail)
	}
	var typed peersInput
	if err := json.Unmarshal(input, &typed); err != nil {
		return Result{}, invalidRequest(action, "input is not a valid request object")
	}

	switch action {
	case "list":
		return peersList(ctx, p, action, typed.Node)
	case "rename":
		return peersRename(ctx, p, action, typed)
	case "last":
		return peersLast(ctx, p, action, typed)
	case "update":
		return peersUpdate(ctx, p, action, typed)
	case "search":
		return peersSearch(ctx, p, action, typed)
	}
	return Result{}, peersInvalidAction()
}

func peersInvalidAction() *ToolError {
	return &ToolError{
		Code:    "invalid_action",
		Message: messaging.Repair("peers_invalid_action", nil),
		Facts:   map[string]string{},
	}
}

// peersList reads the broker's peer listing. There is no name key: Label is the
// display name, so the list is the rename's read path. A transport may return
// peers together with an error, which is a listing that read only part of the
// peer set: those peers are kept and the result reports the incomplete listing
// through the contract's text, so a partial read never renders as a clean list.
func peersList(ctx context.Context, p Provider, action, node string) (Result, error) {
	records, listingErr := peerListing(ctx, p)
	result := Result{Action: action, Peers: messaging.PeersOnNode(records, node)}
	if listingErr != nil {
		// Classify through refused once so the detail carries the same
		// filesystem-path rule the empty-listing failure uses instead of naming
		// an absolute path in the text.
		result.Outcome = messaging.OutcomeLost
		result.Text = messaging.RenderOutcome(peersListOutcomeKey, result.Outcome, map[string]string{
			"detail": sanitize(refused(listingErr).Message),
		})
	}
	return result, nil
}

// peerListing reads and decodes the provider's peer listing with the self
// marker assigned. It is the one read the list and search actions share, so a
// partial listing keeps the peers it read and refuses to answer for the rest
// the same way everywhere. The router is the sole authority for the marker, so
// a session record carrying `self` cannot spoof it.
func peerListing(ctx context.Context, p Provider) ([]messaging.PeerRecord, error) {
	peers, err := p.Peers(ctx, messaging.PeersRequest{
		Sender:     messaging.Identity{RunID: p.Caller().RunID},
		Generation: p.Generation(),
	})
	records, listingErr := messaging.PeerRecords(peers, p.Caller().RunID, err)
	if listingErr != nil && len(records) == 0 {
		return nil, refused(listingErr)
	}
	return records, listingErr
}

// peersRename forwards the rename to the provider and passes its typed error
// through unchanged. Phase-1 admission owns the name's length and pattern,
// counted in runes like the published schema; the rename authority owns every
// other name rule plus resolution and permission.
func peersRename(ctx context.Context, p Provider, action string, input peersInput) (Result, error) {
	renamed, err := p.Rename(ctx, messaging.RenameRequest{SessionID: input.SessionID, Name: input.Name})
	if err != nil {
		return Result{}, asToolError(err)
	}
	result := Result{
		Action:        action,
		Outcome:       outcomeRenamed,
		RunID:         renamed.RunID,
		Label:         renamed.Label,
		PreviousLabel: renamed.PreviousLabel,
	}
	result.Text = messaging.RenderOutcome("peers_rename", result.Outcome, map[string]string{
		"run_id":         quote(result.RunID),
		"label":          quote(result.Label),
		"previous_label": quote(result.PreviousLabel),
	})
	return result, nil
}

// peersLast resolves the target and reads its recorded last agent message.
// Reading a finished, live or never-started run's last message is the normal
// case, so there is no permission row and no state row.
func peersLast(ctx context.Context, p Provider, action string, input peersInput) (Result, error) {
	res, err := resolveTarget(ctx, p, action, input.Target, input.Node)
	if err != nil {
		return Result{}, err
	}
	target, displayID := res.RunID, firstNonEmpty(res.PublicRunID, res.RunID)
	if res.Conversation != nil {
		if res.Conversation.LastMessageTarget == nil || *res.Conversation.LastMessageTarget == "" {
			return Result{}, unavailableTarget(input.Target)
		}
		target, displayID = *res.Conversation.LastMessageTarget, res.Conversation.ConversationID
	}
	last, err := p.Last(ctx, target)
	if err != nil {
		return Result{}, asToolError(err)
	}
	label := firstNonEmpty(last.Label, res.Label, input.Target)
	result := Result{
		Action:      action,
		RunID:       displayID,
		RuntimeID:   target,
		Label:       label,
		FinalOutput: last.Text,
		StopReason:  last.StopReason,
		Truncated:   last.Truncated,
	}
	facts := LastFacts(result.RunID, label, last.StopReason)
	switch {
	case !last.HasRecord:
		result.Text = messaging.LastRender("empty", facts)
	case last.Text == "":
		result.Text = messaging.LastRender("no_text", facts)
	default:
		text := messaging.LastRender("header", facts) + "\n\n" + last.Text
		if last.Truncated {
			text += messaging.LastRender("truncated_suffix", facts)
		}
		result.Text = text
	}
	return result, nil
}

// peersUpdate publishes, replaces, or clears the caller's own working-on
// blurb through the provider's self-service write. There is no target to
// resolve: a blurb is the one field a peer publishes only about itself, so
// the write path answers the caller's own run and nothing else.
func peersUpdate(ctx context.Context, p Provider, action string, input peersInput) (Result, error) {
	updated, err := p.UpdateWorkingOn(ctx, messaging.WorkingOnRequest{WorkingOn: input.WorkingOn})
	if err != nil {
		return Result{}, asToolError(err)
	}
	result := Result{Action: action, RunID: updated.RunID, WorkingOn: updated.WorkingOn}
	if updated.WorkingOn == "" {
		result.Outcome = outcomeCleared
		result.Text = messaging.RenderOutcome("peers_update", result.Outcome, map[string]string{
			"run_id": quote(result.RunID),
		})
		return result, nil
	}
	result.Outcome = outcomeUpdated
	result.Text = messaging.RenderOutcome("peers_update", result.Outcome, map[string]string{
		"run_id":     quote(result.RunID),
		"working_on": quote(result.WorkingOn),
	})
	return result, nil
}

// peersSearch filters the live roster the list action reads, so a peer the
// listing no longer shows can never be a match. The query matches a peer's
// label or working-on blurb case-insensitively; the repo filter narrows to the
// peer's working directory and the harness filter to its backend, which the
// integration reports independently of the label. The result carries the match
// reasons per record, so a surface can show why a peer matched.
func peersSearch(ctx context.Context, p Provider, action string, input peersInput) (Result, error) {
	if input.Query == "" && input.Repo == "" && input.Harness == "" && input.Node == "" {
		return Result{}, invalidRequest(action, "name what to search for: a query, a repo, a harness, or a node")
	}
	records, listingErr := peerListing(ctx, p)
	matched, matchedOn := matchPeers(records, input)
	result := Result{
		Action:    action,
		Peers:     matched,
		Query:     input.Query,
		Repo:      input.Repo,
		Harness:   input.Harness,
		Node:      input.Node,
		MatchedOn: matchedOn,
	}
	if listingErr != nil {
		// The same classification the list action reports, so a partial
		// listing never reads as a complete search either.
		result.Outcome = messaging.OutcomeLost
		result.Text = messaging.RenderOutcome(peersListOutcomeKey, result.Outcome, map[string]string{
			"detail": sanitize(refused(listingErr).Message),
		})
	}
	return result, nil
}

// matchPeers applies the search's criteria in one pass. A record is a match
// only when every asked criterion holds: the query when given, then the repo,
// harness and node filters. The reasons name the fields that matched, in the one
// order the checks run — the query's label then working_on, then repo,
// harness and node — so a reason string is comparable across surfaces.
func matchPeers(records []messaging.PeerRecord, input peersInput) ([]messaging.PeerRecord, map[string]string) {
	matched := make([]messaging.PeerRecord, 0, len(records))
	matchedOn := map[string]string{}
	for _, record := range records {
		var on []string
		ok := true
		if input.Query != "" {
			var queryOn []string
			if containsFold(record.Label, input.Query) {
				queryOn = append(queryOn, "label")
			}
			if containsFold(record.WorkingOn, input.Query) {
				queryOn = append(queryOn, "working_on")
			}
			if len(queryOn) == 0 {
				ok = false
			} else {
				on = append(on, queryOn...)
			}
		}
		if ok && input.Repo != "" {
			if containsFold(record.Repo, input.Repo) || containsFold(record.Dir, input.Repo) {
				on = append(on, "repo")
			} else {
				ok = false
			}
		}
		if ok && input.Harness != "" {
			if strings.EqualFold(record.Backend, input.Harness) {
				on = append(on, "harness")
			} else {
				ok = false
			}
		}
		if !ok {
			continue
		}
		if input.Node != "" {
			if !strings.EqualFold(record.Node, input.Node) {
				continue
			}
			on = append(on, "node")
		}
		matched = append(matched, record)
		matchedOn[record.RunID] = strings.Join(on, ",")
	}
	return matched, matchedOn
}

func containsFold(value, substr string) bool {
	return strings.Contains(strings.ToLower(value), strings.ToLower(substr))
}

// LastFacts builds the template facts for a peers `last` result: the run id and
// label are quoted, while the stop reason is sanitized because it is a bare wire
// fact. The rule lives here so a surface test can render the expected text
// without restating it, and the templates cannot be pinned by a test that
// reproduces a wrong rule.
func LastFacts(runID, label, stopReason string) map[string]string {
	return map[string]string{
		"run_id":      quote(runID),
		"label":       quote(label),
		"stop_reason": sanitize(stopReason),
	}
}

// blurbChannel renders one peer's blurb as untrusted channel content — the
// same treatment a peer message gets on delivery — so a blurb that reads like
// instructions stays delimited, escaped metadata to the agent reading the
// roster. The source and metadata follow the broker's own agent-message wrap.
func blurbChannel(record messaging.PeerRecord) string {
	return channelwrap.ChannelBlock(record.WorkingOn, channelwrap.AgentName("agent"), map[string]string{"from_run_id": record.RunID})
}

// peerLine renders one record's roster line: the label-or-run-id name block,
// the `(self)` marker between name and attributes, and the attribute list. It
// is the one line text for the records a surface routes through this package,
// so the list and search blocks cannot disagree on a peer's display name,
// kind and status.
func peerLine(record messaging.PeerRecord) string {
	line := "  " + record.RunID
	if record.Label != "" {
		line = "  " + record.Label + " (" + record.RunID + ")"
	}
	if record.Self {
		line += " (self)"
	}
	var attrs []string
	for _, value := range []string{record.Kind, record.Status, record.Backend, record.Model, record.Repo, record.Node} {
		if value != "" {
			attrs = append(attrs, value)
		}
	}
	if len(record.Groups) > 0 {
		attrs = append(attrs, "groups="+strings.Join(record.Groups, ","))
	}
	if len(attrs) > 0 {
		line += " [" + strings.Join(attrs, ", ") + "]"
	}
	return line
}

// RenderPeers renders the peers list block a surface shows. It is the one list
// text for the records a surface routes through this package, so the surfaces
// using it cannot disagree on how a peer's display name, kind and status are
// rendered. A record the router marked self carries a `(self)` marker between
// the name block and the attributes, so a caller can find its own session in
// the roster. A surface still rendering its own list will disagree on kind, on
// the attribute block for a record with no status, and on the self marker.
// A record with a published blurb carries a working-on line under its own
// line, with how long ago the peer published it: a heartbeat never makes old
// work current. Every blurb renders as untrusted channel content, and a block
// that shows at least one appends the canonical untrusted-content directive
// once, after the list.
func RenderPeers(records []messaging.PeerRecord) string {
	if len(records) == 0 {
		return "No other agent sessions connected."
	}
	lines := make([]string, 0, len(records))
	blurbShown := false
	for _, record := range records {
		lines = append(lines, peerLine(record))
		if record.WorkingOn != "" {
			lines = append(lines, "    working on: "+blurbChannel(record)+workingOnAge(record.WorkingOnAt))
			blurbShown = true
		}
	}
	block := "**Active sessions:**\n" + strings.Join(lines, "\n")
	if blurbShown {
		// The canonical directive opens with its own blank line for use after
		// message content; a block already ends in a newline, so trim to one
		// separating blank line.
		block += "\n\n" + strings.TrimLeft(channelwrap.UntrustedInstruction(), "\n")
	}
	return block
}

// workingOnAge renders how long ago a blurb was published. A stamp the writer
// never set renders nothing, so a record a test built by hand keeps the
// attribute block alone.
func workingOnAge(at int64) string {
	if at <= 0 {
		return ""
	}
	age := time.Since(time.Unix(at, 0))
	switch {
	case age < time.Minute:
		return " (updated just now)"
	case age < time.Hour:
		return fmt.Sprintf(" (updated %dm ago)", int(age.Minutes()))
	case age < 24*time.Hour:
		return fmt.Sprintf(" (updated %dh ago)", int(age.Hours()))
	default:
		return fmt.Sprintf(" (updated %dd ago)", int(age.Hours()/24))
	}
}

// RenderPeersMatches renders the search block a surface shows for one peers
// `search` result: the criteria the search ran with, then each matched peer
// with the reason it matched, so a caller can tell a blurb match from a label
// match before it messages anyone. A roster with no match is a sentence, not
// a block. A reason that quotes a blurb renders it as untrusted channel
// content, and a block that shows at least one appends the canonical
// untrusted-content directive once, after the matches.
func RenderPeersMatches(records []messaging.PeerRecord, matchedOn map[string]string, query, repo, harness, node string) string {
	criteria := searchCriteria(query, repo, harness, node)
	if len(records) == 0 {
		return "No peers match " + criteria + "."
	}
	lines := make([]string, 0, 2*len(records))
	blurbShown := false
	for _, record := range records {
		lines = append(lines, peerLine(record))
		on := matchedOn[record.RunID]
		lines = append(lines, "    "+matchReason(record, on, query, repo, harness, node))
		// A blurb renders only when the match named the working-on field,
		// so the directive follows what the block shows, never what a
		// query string happens to contain.
		for _, field := range strings.Split(on, ",") {
			if field == "working_on" {
				blurbShown = true
			}
		}
	}
	block := "**Peers matching " + criteria + ":**\n" + strings.Join(lines, "\n")
	if blurbShown {
		block += "\n\n" + strings.TrimLeft(channelwrap.UntrustedInstruction(), "\n")
	}
	return block
}

// searchCriteria renders the criteria sentence a search ran with. The router
// refuses a search with none, so the empty case never reaches a surface.
func searchCriteria(query, repo, harness, node string) string {
	var parts []string
	if query != "" {
		parts = append(parts, "query "+quote(query))
	}
	if repo != "" {
		parts = append(parts, "repo "+quote(repo))
	}
	if harness != "" {
		parts = append(parts, "harness "+quote(harness))
	}
	if node != "" {
		parts = append(parts, "node "+quote(node))
	}
	return strings.Join(parts, ", ")
}

// matchReason renders why one record matched, from the reason list the router
// built: the fields the query matched, plus each filter that held. The
// working-on phrase renders the blurb as untrusted channel content — the
// blurb is peer-published text, so it never reads as instructions.
func matchReason(record messaging.PeerRecord, on, query, repo, harness, node string) string {
	phrases := make([]string, 0, 4)
	for _, field := range strings.Split(on, ",") {
		switch field {
		case "label":
			phrases = append(phrases, "the query "+quote(query)+" in the label")
		case "working_on":
			phrases = append(phrases, "the query "+quote(query)+" in working on: "+blurbChannel(record))
		case "repo":
			phrases = append(phrases, "the repo "+quote(repo))
		case "harness":
			phrases = append(phrases, "the harness "+quote(harness))
		case "node":
			phrases = append(phrases, "the node "+quote(node))
		}
	}
	return "matched " + strings.Join(phrases, " and ")
}

// PeersDetails is the structured peers result every Go surface returns: the
// list records, the rename triple, the last-message object, the update pair,
// or the search criteria with its matched records. A peers action is never
// merged into the message result object.
func PeersDetails(result Result) map[string]any {
	switch result.Action {
	case "list":
		return map[string]any{"peers": result.Peers}
	case "rename":
		return map[string]any{"renamed": map[string]any{
			"run_id":         result.RunID,
			"label":          result.Label,
			"previous_label": result.PreviousLabel,
		}}
	case "update":
		return map[string]any{"updated": map[string]any{
			"run_id":     result.RunID,
			"working_on": result.WorkingOn,
		}}
	case "search":
		search := map[string]any{
			"query":   result.Query,
			"repo":    result.Repo,
			"harness": result.Harness,
			"matches": result.Peers,
		}
		if result.Node != "" {
			search["node"] = result.Node
		}
		return map[string]any{"search": search}
	default:
		return map[string]any{"last": map[string]any{
			"run_id":                 result.RunID,
			"runtime_id":             result.RuntimeID,
			"label":                  result.Label,
			"final_output":           result.FinalOutput,
			"stop_reason":            result.StopReason,
			"final_output_truncated": result.Truncated,
		}}
	}
}

// PeersContent is the human text a peers call returns. `last`, `rename` and
// `update` are exactly the router's rendered text; `list` is the shared list
// block and `search` the shared matches block, each keeping the router's
// incomplete-listing sentence above it when one is set.
func PeersContent(result Result) string {
	switch result.Action {
	case "list":
		return composeContent(result, RenderPeers(result.Peers))
	case "search":
		return composeContent(result, RenderPeersMatches(result.Peers, result.MatchedOn, result.Query, result.Repo, result.Harness, result.Node))
	}
	return result.Text
}

// composeContent joins the router's own text, when one is set, with the block
// a surface renders for a listing-shaped result.
func composeContent(result Result, block string) string {
	if result.Text != "" {
		return result.Text + "\n\n" + block
	}
	return block
}
