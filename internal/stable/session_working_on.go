package stable

import (
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/router"
)

// Static permission reasons. A working-on denial is a fixed sentence, not a
// template: the two levels are the whole rule.
const (
	workingOnOwnerDenied  = "the control owner may publish only the supervisor session's working-on blurb"
	workingOnBrokerDenied = "a broker-authenticated run may publish only its own working-on blurb"
)

// SessionWorkingOn is the one place a working-on blurb is authorized. It
// resolves the target, applies the caller's level, validates the blurb through
// the shared rule, and persists through the broker's one blurb writer
// (Broker.SetWorkingOn). A cleared blurb is an empty request text.
func (s *Supervisor) SessionWorkingOn(caller messaging.Caller, sessionID, workingOn string) (messaging.WorkingOnResult, error) {
	runID, err := s.resolveWorkingOnTarget(caller, sessionID)
	if err != nil {
		return messaging.WorkingOnResult{}, err
	}
	switch caller.Kind {
	case messaging.CallerOwner:
		if runID != messaging.SupervisorRunID {
			return messaging.WorkingOnResult{}, &router.ToolError{Code: "not_permitted", Message: workingOnOwnerDenied}
		}
	case messaging.CallerBroker:
		if caller.RunID != runID {
			return messaging.WorkingOnResult{}, &router.ToolError{Code: "not_permitted", Message: workingOnBrokerDenied}
		}
	default:
		return messaging.WorkingOnResult{}, &router.ToolError{Code: "not_permitted", Message: workingOnBrokerDenied}
	}
	cleaned, ok := messaging.CleanWorkingOn(workingOn)
	if !ok {
		return messaging.WorkingOnResult{}, &router.ToolError{
			Code:    "invalid_working_on",
			Message: messaging.WorkingOnRuleMessage(workingOn),
			Facts:   map[string]string{},
		}
	}
	return s.broker.SetWorkingOn(runID, cleaned)
}

// resolveWorkingOnTarget resolves an update target through the shared ladder.
func (s *Supervisor) resolveWorkingOnTarget(caller messaging.Caller, sessionID string) (string, error) {
	return s.resolveSessionTarget(caller, sessionID, workingOnBrokerDenied)
}
