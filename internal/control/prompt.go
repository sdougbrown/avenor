package control

import "fmt"

// PromptMode selects how a prompt meets a runtime's current turn.
type PromptMode string

const (
	// PromptModeSteer delivers into an active turn before the backend's next
	// model call. On an idle runtime it starts the next turn.
	PromptModeSteer PromptMode = "steer"
	// PromptModeFollowUp queues the prompt for the next turn after the current
	// one ends. It is the default.
	PromptModeFollowUp PromptMode = "follow-up"
	// PromptModeInterrupt stops the current turn and runs the prompt next.
	PromptModeInterrupt PromptMode = "interrupt"
)

// PromptOptions are the delivery choices a prompt carries.
type PromptOptions struct {
	Mode      PromptMode
	KeepQueue bool
	RequestID string
}

// ParsePromptMode parses the wire spelling of a prompt mode. Empty means the
// default follow-up mode.
func ParsePromptMode(raw string) (PromptMode, error) {
	switch PromptMode(raw) {
	case "", PromptModeFollowUp:
		return PromptModeFollowUp, nil
	case PromptModeSteer:
		return PromptModeSteer, nil
	case PromptModeInterrupt:
		return PromptModeInterrupt, nil
	default:
		return "", fmt.Errorf("invalid prompt mode %q: want steer, follow-up, or interrupt", raw)
	}
}
