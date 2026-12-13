package stable

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/messaging"
)

const (
	parentNotifyTimeout      = 5 * time.Second
	parentNotifyPreviewRunes = 400
)

type parentLifecycleNotice struct {
	parentRunID string
	childID     string
	label       string
	status      string
	stopReason  string
	detail      string
	preview     string
	options     []string
}

func childDisplayLabelLocked(child *childRuntime) string {
	if child.displayName != "" {
		return child.displayName
	}
	if child.label != "" {
		return child.label
	}
	return child.id
}

func capturePermissionNoticeLocked(child *childRuntime) *parentLifecycleNotice {
	if child.parentRunID == "" || child.autoApprove || child.permission == nil {
		return nil
	}
	reqID, _ := child.permission["request_id"].(string)
	if reqID != "" && reqID == child.lastNotifiedPermID {
		return nil
	}
	if reqID != "" {
		child.lastNotifiedPermID = reqID
	}
	detail := permissionSummary(child.permission)
	options := permissionOptionsSummary(child.permission)
	return &parentLifecycleNotice{
		parentRunID: child.parentRunID,
		childID:     child.id,
		label:       childDisplayLabelLocked(child),
		status:      "waiting (pending_permission)",
		detail:      detail,
		options:     options,
	}
}

func captureSessionEndNoticeLocked(child *childRuntime, stopReason string) *parentLifecycleNotice {
	if child.parentRunID == "" {
		return nil
	}
	status := classifySessionEndStatus(stopReason)
	if status != "done" {
		if child.notifiedTerminal {
			return nil
		}
		child.notifiedTerminal = true
		return &parentLifecycleNotice{
			parentRunID: child.parentRunID,
			childID:     child.id,
			label:       childDisplayLabelLocked(child),
			status:      status,
			stopReason:  stopReason,
			detail:      child.lastErrorText,
		}
	}
	child.notifiedTurnEnd = true
	preview := child.finalOutput
	if preview != "" {
		preview = events.BoundedRunes(strings.TrimSpace(preview), parentNotifyPreviewRunes)
	}
	return &parentLifecycleNotice{
		parentRunID: child.parentRunID,
		childID:     child.id,
		label:       childDisplayLabelLocked(child),
		status:      "done",
		stopReason:  stopReason,
		preview:     preview,
	}
}

func captureTerminalFallbackNoticeLocked(child *childRuntime) *parentLifecycleNotice {
	if child.parentRunID == "" || child.notifiedTerminal {
		return nil
	}
	status := classifyTerminalFallbackStatus(child)
	// Avoid duplicating a normal turn-done notification when a run finishes
	// cleanly after session.end already reported done.
	if status == "done" && child.notifiedTurnEnd {
		return nil
	}
	child.notifiedTerminal = true
	preview := ""
	if status == "done" && child.finalOutput != "" {
		preview = events.BoundedRunes(strings.TrimSpace(child.finalOutput), parentNotifyPreviewRunes)
	}
	return &parentLifecycleNotice{
		parentRunID: child.parentRunID,
		childID:     child.id,
		label:       childDisplayLabelLocked(child),
		status:      status,
		stopReason:  child.lastStopReason,
		detail:      child.lastErrorText,
		preview:     preview,
	}
}

func classifySessionEndStatus(stopReason string) string {
	switch strings.ToLower(strings.TrimSpace(stopReason)) {
	case "timeout", "deadline_exceeded":
		return "timeout"
	case "cancelled", "canceled", "killed":
		return "killed"
	case "error", "failed", "failure":
		return "failed"
	default:
		return "done"
	}
}

func classifyTerminalFallbackStatus(child *childRuntime) string {
	if s := classifySessionEndStatus(child.lastStopReason); s != "done" {
		return s
	}
	if child.exitCode == 124 {
		return "timeout"
	}
	if child.exitCode == 130 || child.exitCode == 137 || child.exitCode == 143 {
		return "killed"
	}
	if child.exitCode != 0 {
		return "failed"
	}
	return "done"
}

func permissionSummary(perm map[string]any) string {
	if cmd, _ := perm["command"].(string); cmd != "" {
		return events.BoundedRunes(cmd, 200)
	}
	if summary, _ := perm["summary"].(string); summary != "" {
		return events.BoundedRunes(summary, 200)
	}
	if tool, _ := perm["tool"].(string); tool != "" {
		return tool
	}
	if title, _ := perm["title"].(string); title != "" {
		return title
	}
	return ""
}

func permissionOptionsSummary(perm map[string]any) []string {
	raw, ok := perm["options"].([]any)
	if !ok || len(raw) == 0 {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		id, _ := m["optionId"].(string)
		if id == "" {
			id, _ = m["option_id"].(string)
		}
		if id == "" {
			id, _ = m["id"].(string)
		}
		name, _ := m["name"].(string)
		if id == "" {
			continue
		}
		if name != "" {
			out = append(out, fmt.Sprintf("%s (%s)", id, name))
		} else {
			out = append(out, id)
		}
	}
	return out
}

func formatParentLifecycleNotice(n *parentLifecycleNotice) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[avenor lifecycle: %s] run %q (%s)", n.status, n.label, n.childID)
	if n.stopReason != "" {
		fmt.Fprintf(&b, " (stop_reason=%s)", n.stopReason)
	}
	b.WriteByte('\n')
	if n.status == "waiting (pending_permission)" {
		if n.detail != "" {
			fmt.Fprintf(&b, "Request: %s\n", n.detail)
		}
		if len(n.options) > 0 {
			fmt.Fprintf(&b, "Options: %s\n", strings.Join(n.options, ", "))
		}
		fmt.Fprintf(&b, "Call answer_permission with run_id %q and an offered option_id to unblock it.", n.label)
		return b.String()
	}
	if n.detail != "" {
		fmt.Fprintf(&b, "Detail: %s\n", n.detail)
	}
	if n.preview != "" {
		fmt.Fprintf(&b, "Output preview: %s\n", n.preview)
	}
	if n.status == "done" {
		fmt.Fprintf(&b, "Call result with run_id %q for the full output.", n.label)
	}
	return strings.TrimRight(b.String(), "\n")
}

// sameBrokerURL reports whether two broker base URLs name the same endpoint,
// ignoring scheme/host case and trailing slashes.
func sameBrokerURL(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	ua, errA := url.Parse(strings.TrimSpace(a))
	ub, errB := url.Parse(strings.TrimSpace(b))
	if errA != nil || errB != nil || ua.Host == "" || ub.Host == "" {
		return false
	}
	return strings.EqualFold(ua.Scheme, ub.Scheme) &&
		strings.EqualFold(ua.Hostname(), ub.Hostname()) &&
		ua.Port() == ub.Port() &&
		strings.TrimRight(ua.Path, "/") == strings.TrimRight(ub.Path, "/")
}

// peerParentBrokerMatches reports whether a hook-bound peer's broker URL
// matches this supervisor's own broker or its configured parentlink broker.
func (s *Supervisor) peerParentBrokerMatches(peerBrokerURL string) bool {
	if peerBrokerURL == "" {
		return true
	}
	if s.broker != nil && sameBrokerURL(peerBrokerURL, s.broker.URL()) {
		return true
	}
	if s.config.BrokerParentURL != "" && s.config.BrokerParentToken != "" && sameBrokerURL(peerBrokerURL, s.config.BrokerParentURL) {
		return true
	}
	return false
}

// notifyParentLifecycle delivers a child lifecycle notification to the parent's
// broker inbox asynchronously so event writes and teardown never block on
// parent delivery.
func (s *Supervisor) notifyParentLifecycle(n *parentLifecycleNotice) {
	if n == nil || n.parentRunID == "" || s.broker == nil {
		return
	}
	msgID, err := messaging.NewMsgID(time.Now(), time.Time{})
	if err != nil {
		return
	}
	body, err := json.Marshal(map[string]any{
		"id":          msgID,
		"from":        n.childID,
		"from_run_id": n.childID,
		"to_run_id":   n.parentRunID,
		"message":     formatParentLifecycleNotice(n),
		"role":        "system",
	})
	if err != nil {
		return
	}
	req := messaging.TellRequest{
		FromRunID:     n.childID,
		ToRunID:       n.parentRunID,
		Kind:          "agent_message",
		Payload:       body,
		CorrelationID: msgID,
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), parentNotifyTimeout)
		defer cancel()
		if err := s.broker.Tell(ctx, req); err != nil {
			fmt.Fprintf(s.stderrWriter(), "avenor stable: notify parent %s of runtime %s (%s): %v\n", n.parentRunID, n.childID, n.status, err)
		}
	}()
}
