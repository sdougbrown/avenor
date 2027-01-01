package escalationbridge

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"
)

// WaitOptions configures one decision-file wait.
type WaitOptions struct {
	GateTimeout time.Duration
	Poll        time.Duration
	Now         func() time.Time
	Sleep       func(context.Context, time.Duration) error
	Log         func(string)
}

// WaitResult reports why WaitForDecision returned.
type WaitResult struct {
	Decision     map[string]any
	DecisionFile string
	// Raw is the exact bytes read from DecisionFile for an answered decision.
	Raw    []byte
	Reason string
}

// SubjectUnchangedResult reports the pre-submit re-inspection of a bound
// gate's activation.
type SubjectUnchangedResult struct {
	OK     bool
	Reason string
}

func isTerminalWorkflowStatus(status string) bool {
	return status == "completed" || status == "failed" || status == "canceled"
}

func decisionFileName(activationID, gateID string) string {
	return fmt.Sprintf("decision-%s-%s.json", activationID, gateID)
}

// WaitForDecision polls for the transport's decision file while re-checking
// workflow state on every tick. Reason is "answered", "timeout", "unparked",
// "terminal", or an "invalid decision file (...)" message when a malformed or
// non-object file was moved under rejected/. The asked file stays in place
// until the caller archives it after the kernel accepts the decision.
func WaitForDecision(
	ctx context.Context,
	ctl Control,
	decisionsDir, workflowID, activationID string,
	gate GateDefinition,
	opts WaitOptions,
) (WaitResult, error) {
	if err := AssertSafeID(activationID, "activation_id"); err != nil {
		return WaitResult{}, err
	}
	if err := AssertSafeID(gate.ID, "gate id"); err != nil {
		return WaitResult{}, err
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	logf := opts.Log
	if logf == nil {
		logf = func(string) {}
	}
	decisionFile := filepath.Join(decisionsDir, decisionFileName(activationID, gate.ID))
	deadline := now().Add(opts.GateTimeout)
	var malformedRaw *string
	for {
		raw, err := os.ReadFile(decisionFile)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				return WaitResult{}, fmt.Errorf("read decision file %s: %w", decisionFile, err)
			}
			malformedRaw = nil
		} else {
			decision, decodeErr := decodeJSONObject(raw)
			if decodeErr == nil {
				return WaitResult{Decision: decision, DecisionFile: decisionFile, Raw: raw, Reason: "answered"}, nil
			}
			if errors.Is(decodeErr, errJSONNotObject) {
				rejected, moveErr := MoveAside(decisionsDir, activationID, gate.ID, decisionFile)
				if moveErr != nil {
					return WaitResult{}, moveErr
				}
				return WaitResult{
					Reason: fmt.Sprintf("invalid decision file (expected a JSON object); rewritten to %s", filepath.Base(rejected)),
				}, nil
			}
			rawText := string(raw)
			if malformedRaw != nil && *malformedRaw == rawText {
				// The same content failed two consecutive polls: not a
				// partial write. Move it out of the way so the transport can
				// write a fresh file and surface the parse error on the next ask.
				rejected, moveErr := MoveAside(decisionsDir, activationID, gate.ID, decisionFile)
				if moveErr != nil {
					return WaitResult{}, moveErr
				}
				return WaitResult{
					Reason: fmt.Sprintf("invalid decision file (%v); rewritten to %s", decodeErr, filepath.Base(rejected)),
				}, nil
			}
			rawCopy := rawText
			malformedRaw = &rawCopy
		}

		remaining := deadline.Sub(now())
		if remaining <= 0 {
			break
		}
		sleep := opts.Poll
		if sleep <= 0 || sleep > remaining {
			sleep = remaining
		}
		if err := callSleep(ctx, opts.Sleep, sleep); err != nil {
			return WaitResult{}, err
		}
		detail, err := ctl.WorkflowInspectContext(ctx, workflowID)
		if err != nil {
			return WaitResult{}, fmt.Errorf("workflow.inspect: %w", err)
		}
		activation := findActivation(detail, activationID)
		if activation == nil || mapString(activation["status"]) != "awaiting_gate" {
			logf(fmt.Sprintf("bridge: %s no longer parked; dropping wait on %s", activationID, gate.ID))
			return WaitResult{Reason: "unparked"}, nil
		}
		if isTerminalWorkflowStatus(instanceStatus(detail)) {
			return WaitResult{Reason: "terminal"}, nil
		}
	}
	return WaitResult{Reason: "timeout"}, nil
}

var moveAsideSeq atomic.Uint64

// MoveAside parks a decision file under rejected/ so it is never re-read. Its
// name embeds a millisecond timestamp plus a per-process sequence counter so
// two parks in the same millisecond cannot overwrite each other.
func MoveAside(decisionsDir, activationID, gateID, from string) (string, error) {
	if err := AssertSafeID(activationID, "activation_id"); err != nil {
		return "", err
	}
	if err := AssertSafeID(gateID, "gate id"); err != nil {
		return "", err
	}
	rejectedDir := filepath.Join(decisionsDir, "rejected")
	if err := os.MkdirAll(rejectedDir, 0o700); err != nil {
		return "", fmt.Errorf("create rejected dir: %w", err)
	}
	sequence := moveAsideSeq.Add(1)
	name := fmt.Sprintf("%s-%s-%d-%d.json", activationID, gateID, time.Now().UnixMilli(), sequence)
	rejected := filepath.Join(rejectedDir, name)
	if err := os.Rename(from, rejected); err != nil {
		return "", fmt.Errorf("move decision aside to %s: %w", rejected, err)
	}
	return rejected, nil
}

// SubjectUnchanged re-inspects before submitting a bound-gate decision,
// confirming the activation is still parked on the same pinned subject.
func SubjectUnchanged(
	ctx context.Context,
	ctl Control,
	workflowID, activationID, gateID string,
	expectedSubject map[string]any,
) (SubjectUnchangedResult, error) {
	detail, err := ctl.WorkflowInspectContext(ctx, workflowID)
	if err != nil {
		return SubjectUnchangedResult{}, fmt.Errorf("workflow.inspect: %w", err)
	}
	activation := findActivation(detail, activationID)
	if activation == nil || mapString(activation["status"]) != "awaiting_gate" {
		return SubjectUnchangedResult{OK: false, Reason: "unparked"}, nil
	}
	got, err := StableStringify(PinnedSubject(activation, gateID))
	if err != nil {
		return SubjectUnchangedResult{}, err
	}
	want, err := StableStringify(expectedSubject)
	if err != nil {
		return SubjectUnchangedResult{}, err
	}
	if got != want {
		return SubjectUnchangedResult{OK: false, Reason: "subject changed"}, nil
	}
	return SubjectUnchangedResult{OK: true, Reason: "ok"}, nil
}

func findActivation(detail map[string]any, activationID string) map[string]any {
	for _, activation := range mapSlice(detail["activations"]) {
		if mapString(activation["activation_id"]) == activationID {
			return activation
		}
	}
	return nil
}

func instanceStatus(detail map[string]any) string {
	instance := mapObject(detail["instance"])
	if instance == nil {
		return ""
	}
	return mapString(instance["status"])
}

func callSleep(ctx context.Context, sleep func(context.Context, time.Duration) error, duration time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if sleep != nil {
		return sleep(ctx, duration)
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
