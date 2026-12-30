package events

// NormalizeStopReason translates harness turn endings into canonical runtime reasons.
func NormalizeStopReason(stopReason string) string {
	switch stopReason {
	case "stop", "end_of_turn":
		return "end_turn"
	case "length":
		return "max_tokens"
	case "aborted":
		return "cancelled"
	default:
		return stopReason
	}
}
