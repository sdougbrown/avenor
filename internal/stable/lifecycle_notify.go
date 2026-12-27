package stable

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/permission"
	"github.com/sdougbrown/avenor/internal/runtime"
)

const (
	parentNotifyTimeout = 5 * time.Second
	// parentNotifyOutputTailRunes is what a result longer than
	// events.MaxFinalOutputRunes contributes: the last of it, where a run's
	// conclusion is, so the parent reads the outcome without a follow-up call.
	parentNotifyOutputTailRunes = 1000
)

type parentLifecycleNotice struct {
	parentRunID string
	childID     string
	label       string
	status      string
	stopReason  string
	detail      string
	output      string
	truncated   bool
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
	detail := events.BoundedRunes(permission.Summary(child.permission), 200)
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
	if child.notifiedTurnEnd {
		return nil
	}
	child.notifiedTurnEnd = true
	output, truncated := doneNoticeOutputLocked(child)
	return &parentLifecycleNotice{
		parentRunID: child.parentRunID,
		childID:     child.id,
		label:       childDisplayLabelLocked(child),
		status:      "done",
		stopReason:  stopReason,
		output:      output,
		truncated:   truncated,
	}
}

// doneNoticeOutputLocked selects the result text a done notice carries and
// whether it is only the tail of the reply. A reply of at most
// events.MaxFinalOutputRunes arrives whole; a longer one contributes its last
// parentNotifyOutputTailRunes. Only the turn settling now can supply it: the
// runtime keeps an earlier turn's reply for the result method, and a turn that
// reported no output must not inherit it. The lossless fullFinalOutput is
// preferred; the bounded status preview stands in for it only when that is all
// the runtime holds, and then only as a truncated notice — a cut copy is never
// presented as the whole result.
func doneNoticeOutputLocked(child *childRuntime) (string, bool) {
	if !child.turnOutputReported {
		return "", false
	}
	if full := strings.TrimSpace(child.fullFinalOutput); full != "" {
		if events.FinalOutputTruncated(full) {
			return tailRunes(full, parentNotifyOutputTailRunes), true
		}
		return full, false
	}
	preview := strings.TrimSpace(child.finalOutput)
	if preview == "" {
		return "", false
	}
	if child.finalOutputTruncated {
		return tailRunes(preview, parentNotifyOutputTailRunes), true
	}
	return preview, false
}

// tailRunes returns the last limit runes of text, never splitting one.
func tailRunes(text string, limit int) string {
	start := len(text)
	for count := 0; count < limit && start > 0; count++ {
		_, size := utf8.DecodeLastRuneInString(text[:start])
		start -= size
	}
	return text[start:]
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
	output := ""
	truncated := false
	if status == "done" {
		output, truncated = doneNoticeOutputLocked(child)
	}
	return &parentLifecycleNotice{
		parentRunID: child.parentRunID,
		childID:     child.id,
		label:       childDisplayLabelLocked(child),
		status:      status,
		stopReason:  child.lastStopReason,
		detail:      child.lastErrorText,
		output:      output,
		truncated:   truncated,
	}
}

// statusForExitCode maps Avenor's canonical exit code (from
// runtime.ExitCodeForStopReason or child.exitCode) to the parent-facing
// lifecycle status, matching internal/runtime/exit.go and the workflow
// attempt classifier.
func statusForExitCode(exitCode int) string {
	switch exitCode {
	case 0:
		return "done"
	case 124:
		return "timeout"
	case 130:
		return "killed"
	default:
		return "failed"
	}
}

func classifySessionEndStatus(stopReason string) string {
	return statusForExitCode(runtime.ExitCodeForStopReason(strings.TrimSpace(stopReason)))
}

func classifyTerminalFallbackStatus(child *childRuntime) string {
	if child.lastStopReason != "" {
		return classifySessionEndStatus(child.lastStopReason)
	}
	return statusForExitCode(child.exitCode)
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
			continue
		}
		name, _ := m["name"].(string)
		if name == "" {
			name, _ = m["label"].(string)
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
		fmt.Fprintf(&b, "Verify with status using run_id %q, then call answer_permission with that run_id and an offered option_id to unblock it.", n.childID)
		return b.String()
	}
	if n.detail != "" {
		fmt.Fprintf(&b, "Detail: %s\n", n.detail)
	}
	if n.output != "" {
		if n.truncated {
			fmt.Fprintf(&b, "Output (last %d characters, truncated):\n%s\n", parentNotifyOutputTailRunes, n.output)
		} else {
			fmt.Fprintf(&b, "Output: %s\n", n.output)
		}
	}
	// The notice carries the result itself unless it had to cut it, so only a
	// truncated or absent output points the parent at the result call.
	if n.status == "done" && (n.output == "" || n.truncated) {
		fmt.Fprintf(&b, "Call result with run_id %q for the full output.", n.childID)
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

// closeAndWaitParentNotifies prevents new lifecycle push goroutines from
// starting for child and waits for every admitted push goroutine to finish.
func (child *childRuntime) closeAndWaitParentNotifies() {
	child.parentNotifyMu.Lock()
	child.parentNotifyClosed = true
	child.parentNotifyMu.Unlock()
	child.parentNotifyWG.Wait()
}

// notifyParentLifecycle delivers a child lifecycle notification to the parent's
// broker inbox asynchronously so event writes and teardown never block on
// parent delivery. When child is non-nil, the goroutine is admitted under
// child.parentNotifyMu and tracked on child.parentNotifyWG so workflow teardown
// can close the gate and drain in-flight pushes before retiring the child's
// broker run.
func (s *Supervisor) notifyParentLifecycle(child *childRuntime, n *parentLifecycleNotice) {
	if n == nil || n.parentRunID == "" || s.broker == nil {
		return
	}
	msgID, err := messaging.NewMsgID(time.Now(), time.Time{})
	if err != nil {
		return
	}
	body, err := messaging.SendBody(n.childID, n.parentRunID, formatParentLifecycleNotice(n), "system")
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
	if child != nil {
		child.parentNotifyMu.Lock()
		if child.parentNotifyClosed {
			child.parentNotifyMu.Unlock()
			return
		}
		child.parentNotifyWG.Add(1)
		child.parentNotifyMu.Unlock()
	}
	go func() {
		if child != nil {
			defer child.parentNotifyWG.Done()
		}
		ctx, cancel := context.WithTimeout(context.Background(), parentNotifyTimeout)
		defer cancel()
		if err := s.broker.Tell(ctx, req); err != nil {
			fmt.Fprintf(s.stderrWriter(), "avenor stable: notify parent %s of runtime %s (%s): %v\n", n.parentRunID, n.childID, n.status, err)
		}
	}()
}
