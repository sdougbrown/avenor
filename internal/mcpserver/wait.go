package mcpserver

import (
	"context"
	"fmt"
	"time"

	"github.com/sdougbrown/avenor/internal/runstate"
)

type waitCondition string

const (
	waitTerminal     waitCondition = "terminal"
	waitPhaseChange  waitCondition = "phase_change"
	waitTurnComplete waitCondition = "turn_complete"
	waitPermission   waitCondition = "permission"
)

const waitCadence = time.Second

func parseWaitCondition(value string) (waitCondition, error) {
	if value == "" {
		return "", nil
	}
	condition := waitCondition(value)
	if !condition.valid() {
		return "", fmt.Errorf("wait_for must be one of terminal, phase_change, turn_complete, or permission")
	}
	return condition, nil
}

func (c waitCondition) valid() bool {
	switch c {
	case waitTerminal, waitPhaseChange, waitTurnComplete, waitPermission:
		return true
	default:
		return false
	}
}

func isTerminalStatus(status map[string]any) bool {
	state, _ := status["status"].(string)
	return runstate.IsTerminalStatus(runstate.RuntimeStatus(state))
}

func hasPendingPermission(status map[string]any) bool {
	value, ok := status["pending_permission"]
	if !ok || value == nil {
		return status["status"] == "waiting"
	}
	if pending, ok := value.(bool); ok {
		return pending
	}
	// Treat any non-nil object from older supervisors as pending, including
	// empty objects from sparse responses.
	return true
}

func waitConditionSatisfied(condition waitCondition, status map[string]any, initialPhase string) bool {
	// A pending permission interrupts every wait condition.
	if hasPendingPermission(status) {
		return true
	}

	switch condition {
	case waitTerminal, waitTurnComplete:
		return isTerminalStatus(status)
	case waitPhaseChange:
		phase, _ := status["phase"].(string)
		if phase != initialPhase {
			return true
		}
		// A terminal status always satisfies phase_change, even when the
		// phase string did not change (e.g. running/"" -> done/"").
		return isTerminalStatus(status)
	case waitPermission:
		return false
	default:
		return false
	}
}

func sleepWithContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
