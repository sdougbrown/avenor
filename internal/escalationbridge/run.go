package escalationbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/sdougbrown/avenor/client"
)

// BackoffDuration is the pause after a transient tick failure before the
// bridge closes its control client and retries.
const BackoffDuration = 5 * time.Second

// Control is the subset of the Avenor control client the bridge uses.
type Control interface {
	WorkflowWaitContext(ctx context.Context, workflowID string, timeout time.Duration) (map[string]any, error)
	WorkflowInspectContext(ctx context.Context, workflowID string) (map[string]any, error)
	WorkflowCommandContext(ctx context.Context, workflowID string, command json.RawMessage) (map[string]any, error)
	Close() error
}

// Options configures one escalation-bridge run. Zero durations use the
// protocol defaults (30s wait, 15m gate timeout, 2s poll). Injection hooks are
// for tests; nil uses the production implementation.
type Options struct {
	SocketPath   string
	WorkflowID   string
	WebhookURL   string
	DecisionDir  string
	TemplatePath string
	Wait         time.Duration
	GateTimeout  time.Duration
	Poll         time.Duration

	Connect        func(socketPath string, callTimeout time.Duration) (Control, error)
	Ask            func(ctx context.Context, webhookURL string, payload any) error
	Sleep          func(ctx context.Context, duration time.Duration) error
	Now            func() time.Time
	Log            func(string)
	WebhookTimeout time.Duration
}

type gateKey struct {
	activationID string
	gateID       string
}

type runner struct {
	opts           Options
	templateGates  map[string][]GateDefinition
	decisionErrors map[gateKey]string
	ctl            Control
}

// Run watches a workflow for parked human gates, asks the webhook, and records
// decisions through the ordinary gate command path. It returns nil once the
// workflow reaches a terminal state, ctx.Err() when ctx is cancelled, or the
// startup/tick error that prevented it from running.
func Run(ctx context.Context, opts Options) error {
	if err := normalizeOptions(&opts); err != nil {
		return err
	}
	if err := prepareDecisionDir(opts.DecisionDir); err != nil {
		return err
	}
	templateGates, err := LoadHumanGates(opts.TemplatePath)
	if err != nil {
		return err
	}
	if err := validateGateIDs(templateGates); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r := &runner{
		opts:           opts,
		templateGates:  templateGates,
		decisionErrors: make(map[gateKey]string),
	}
	defer r.closeControl()

	r.logf("bridge: watching %s on %s", opts.WorkflowID, opts.SocketPath)
	for {
		terminal, tickErr := r.tick(ctx)
		if tickErr == nil && terminal {
			return nil
		}
		if tickErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			r.logf("bridge: %v; backing off %s", tickErr, BackoffDuration)
			r.closeControl()
			if sleepErr := callSleep(ctx, opts.Sleep, BackoffDuration); sleepErr != nil {
				return sleepErr
			}
			continue
		}
	}
}

func normalizeOptions(opts *Options) error {
	if opts.Wait == 0 {
		opts.Wait = 30 * time.Second
	}
	if opts.Wait < 0 {
		return fmt.Errorf("wait must be positive")
	}
	if opts.GateTimeout == 0 {
		opts.GateTimeout = 15 * time.Minute
	}
	if opts.GateTimeout < 0 {
		return fmt.Errorf("gate timeout must be positive")
	}
	if opts.Poll == 0 {
		opts.Poll = 2 * time.Second
	}
	if opts.Poll < 0 {
		return fmt.Errorf("poll interval must be positive")
	}
	// A sub-second poll would tight-loop the file check and inspect RPC for
	// the whole workflow life.
	if opts.Poll < time.Second {
		opts.Poll = time.Second
	}
	if opts.Connect == nil {
		opts.Connect = func(socketPath string, _ time.Duration) (Control, error) {
			return client.Dial(socketPath)
		}
	}
	if opts.Ask == nil {
		timeout := opts.WebhookTimeout
		if timeout <= 0 {
			timeout = DefaultWebhookTimeout
		}
		opts.Ask = func(ctx context.Context, webhookURL string, payload any) error {
			return askWebhook(ctx, webhookURL, payload, timeout)
		}
	}
	if opts.Sleep == nil {
		opts.Sleep = func(ctx context.Context, duration time.Duration) error {
			timer := time.NewTimer(duration)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				return nil
			}
		}
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Log == nil {
		opts.Log = func(message string) {
			fmt.Fprintln(os.Stdout, message)
		}
	}
	return nil
}

func prepareDecisionDir(dir string) error {
	if dir == "" {
		return fmt.Errorf("decision dir is required")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create decision dir %s: %w", dir, err)
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	info, err := os.Stat(dir)
	if err != nil {
		return fmt.Errorf("stat decision dir %s: %w", dir, err)
	}
	if info.Mode().Perm()&0o022 != 0 {
		return fmt.Errorf("decision dir %s must not be group- or other-writable", dir)
	}
	return nil
}

func validateGateIDs(templateGates map[string][]GateDefinition) error {
	for _, gates := range templateGates {
		for _, gate := range gates {
			if err := AssertSafeID(gate.ID, "gate id"); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *runner) logf(format string, args ...any) {
	if r.opts.Log != nil {
		r.opts.Log(fmt.Sprintf(format, args...))
	}
}

func (r *runner) closeControl() {
	if r.ctl != nil {
		_ = r.ctl.Close()
		r.ctl = nil
	}
}

func (r *runner) callTimeout() time.Duration {
	return r.opts.Wait + 10*time.Second
}

func (r *runner) ensureControl() error {
	if r.ctl != nil {
		if closed, ok := r.ctl.(interface{ Closed() bool }); ok && closed.Closed() {
			r.closeControl()
		}
	}
	if r.ctl != nil {
		return nil
	}
	ctl, err := r.opts.Connect(r.opts.SocketPath, r.callTimeout())
	if err != nil {
		return fmt.Errorf("connect %s: %w", r.opts.SocketPath, err)
	}
	r.ctl = &callBudgetControl{inner: ctl, timeout: r.callTimeout()}
	return nil
}

// callBudgetControl bounds every RPC with the bridge's call timeout
// (wait + 10s), including workflow.inspect and workflow.command.
type callBudgetControl struct {
	inner   Control
	timeout time.Duration
}

func (c *callBudgetControl) WorkflowWaitContext(ctx context.Context, workflowID string, timeout time.Duration) (map[string]any, error) {
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.inner.WorkflowWaitContext(callCtx, workflowID, timeout)
}

func (c *callBudgetControl) WorkflowInspectContext(ctx context.Context, workflowID string) (map[string]any, error) {
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.inner.WorkflowInspectContext(callCtx, workflowID)
}

func (c *callBudgetControl) WorkflowCommandContext(ctx context.Context, workflowID string, command json.RawMessage) (map[string]any, error) {
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.inner.WorkflowCommandContext(callCtx, workflowID, command)
}

func (c *callBudgetControl) Close() error {
	return c.inner.Close()
}

func (c *callBudgetControl) Closed() bool {
	if closed, ok := c.inner.(interface{ Closed() bool }); ok {
		return closed.Closed()
	}
	return false
}

func (r *runner) tick(ctx context.Context) (bool, error) {
	if err := r.ensureControl(); err != nil {
		return false, err
	}
	result, err := r.ctl.WorkflowWaitContext(ctx, r.opts.WorkflowID, r.opts.Wait)
	if err != nil {
		return false, fmt.Errorf("workflow.wait: %w", err)
	}
	if result == nil {
		result = map[string]any{}
	}
	instance := mapObject(result["instance"])
	status := mapString(instance["status"])
	terminal := isTruthy(result["terminal"])
	if !terminal {
		switch status {
		case "completed", "failed", "canceled":
			terminal = true
		}
	}
	if terminal {
		outcome := mapString(instance["terminal_outcome"])
		r.logf("bridge: workflow terminal (%s, outcome %s)", status, outcome)
		return true, nil
	}
	detail, err := r.ctl.WorkflowInspectContext(ctx, r.opts.WorkflowID)
	if err != nil {
		return false, fmt.Errorf("workflow.inspect: %w", err)
	}
	if detail == nil {
		detail = map[string]any{}
	}
	for _, pending := range PendingHumanGates(detail, r.templateGates) {
		done, err := r.handleGate(ctx, detail, pending)
		if err != nil {
			return false, err
		}
		if done {
			return false, nil
		}
	}
	return false, nil
}

// handleGate processes one pending human gate. done reports that the workflow
// became terminal while waiting, so the remaining gates this tick are skipped.
func (r *runner) handleGate(ctx context.Context, detail map[string]any, pending PendingGate) (bool, error) {
	activation := pending.Activation
	gate := pending.Gate
	nodeID := mapString(activation["node_id"])
	activationID := mapString(activation["activation_id"])
	gateID := gate.ID
	if err := AssertSafeID(activationID, "activation_id"); err != nil {
		return false, err
	}
	if err := AssertSafeID(gateID, "gate id"); err != nil {
		return false, err
	}
	bound := gate.Bound()
	var pinned map[string]any
	if bound {
		pinned = PinnedSubject(activation, gateID)
		if pinned == nil {
			// A bound gate whose subject has not resolved yet cannot be
			// decided; skip it and let the next tick retry once resolved.
			r.logf(
				"bridge: %s on %s (%s) has an unresolved subject pin; skipping until resolved",
				gateID, nodeID, activationID,
			)
			return false, nil
		}
	}
	key := gateKey{activationID: activationID, gateID: gateID}
	question := r.questionPayload(detail, activation, gate, bound, pinned, key)
	r.logf("bridge: asking %s on %s (%s)", gateID, nodeID, activationID)
	if err := r.opts.Ask(ctx, r.opts.WebhookURL, question); err != nil {
		return false, fmt.Errorf("webhook: %w", err)
	}
	delete(r.decisionErrors, key)

	wait, err := WaitForDecision(ctx, r.ctl, r.opts.DecisionDir, r.opts.WorkflowID, activationID, gate, WaitOptions{
		GateTimeout: r.opts.GateTimeout,
		Poll:        r.opts.Poll,
		Now:         r.opts.Now,
		Sleep:       r.opts.Sleep,
		Log:         r.opts.Log,
	})
	if err != nil {
		return false, err
	}
	if wait.Decision == nil {
		switch {
		case wait.Reason == "terminal":
			return true, nil
		case strings.HasPrefix(wait.Reason, "invalid decision file"):
			r.decisionErrors[key] = wait.Reason
		}
		return false, nil
	}

	command, err := BuildGateCommand(nodeID, activationID, gate, wait.Decision, pinned)
	if err != nil {
		if _, moveErr := MoveAside(r.opts.DecisionDir, activationID, gateID, wait.DecisionFile); moveErr != nil {
			return false, fmt.Errorf("park rejected decision: %w", moveErr)
		}
		r.decisionErrors[key] = err.Error()
		r.logf("bridge: rejected decision on %s: %v", gateID, err)
		return false, nil
	}
	if bound {
		check, err := SubjectUnchanged(ctx, r.ctl, r.opts.WorkflowID, activationID, gateID, pinned)
		if err != nil {
			return false, err
		}
		if !check.OK {
			if _, moveErr := MoveAside(r.opts.DecisionDir, activationID, gateID, wait.DecisionFile); moveErr != nil {
				return false, fmt.Errorf("park dropped decision: %w", moveErr)
			}
			r.logf("bridge: %s on %s %s before submit; dropping decision", gateID, activationID, check.Reason)
			return false, nil
		}
	}
	payload, err := json.Marshal(command)
	if err != nil {
		return false, fmt.Errorf("marshal gate command: %w", err)
	}
	if _, err := r.ctl.WorkflowCommandContext(ctx, r.opts.WorkflowID, json.RawMessage(payload)); err != nil {
		return false, fmt.Errorf("workflow.command: %w", err)
	}
	// Archive only after the kernel accepted the decision; a failed command
	// leaves the file in place for the next tick to retry.
	changed, err := r.archiveDecision(activationID, gateID, command.ResponseHash, wait.DecisionFile, wait.Raw)
	if err != nil {
		r.logf(
			"bridge: recorded %s by %s on %s (%s) but failed to archive %s: %v",
			command.Operation, command.Actor, gateID, activationID, wait.DecisionFile, err,
		)
		return false, nil
	}
	if changed {
		r.logf(
			"bridge: recorded %s by %s on %s (%s); decision file %s changed after acceptance, archived submitted bytes and left replacement in place",
			command.Operation, command.Actor, gateID, activationID, wait.DecisionFile,
		)
		return false, nil
	}
	r.logf("bridge: recorded %s by %s on %s (%s)", command.Operation, command.Actor, gateID, activationID)
	return false, nil
}

func (r *runner) questionPayload(
	detail, activation map[string]any,
	gate GateDefinition,
	bound bool,
	pinned map[string]any,
	key gateKey,
) map[string]any {
	gateName := gate.DisplayName()
	var subjectType any
	if gate.SubjectType != "" {
		subjectType = gate.SubjectType
	}
	allowedOutcomes := gate.AllowedOutcomes
	if allowedOutcomes == nil {
		allowedOutcomes = []string{}
	}
	activationID := mapString(activation["activation_id"])
	gateID := gate.ID
	question := map[string]any{
		"workflow_id":      r.opts.WorkflowID,
		"node_id":          mapString(activation["node_id"]),
		"activation_id":    activationID,
		"gate_id":          gateID,
		"gate_name":        gateName,
		"subject_type":     subjectType,
		"allowed_outcomes": allowedOutcomes,
		"selected_outcome": activation["selected_outcome"],
		"outputs":          LatestOutputs(detail),
		"decision_file":    fmt.Sprintf("decision-%s-%s.json", activationID, gateID),
		// The human must be able to decide from the message alone.
		"note": "Include what is being authorized, its exact scope, and what denial means.",
	}
	if bound {
		// Carry the exact pinned subject so the human sees the precise
		// PR/head being decided.
		question["subject"] = pinned
	}
	if previous, ok := r.decisionErrors[key]; ok {
		question["previous_decision_error"] = previous
	}
	return question
}

// archiveDecision stores the accepted decision under recorded/. It verifies
// the decision file still holds the submitted bytes before renaming; when the
// transport replaced or removed the file after acceptance, it writes the
// submitted bytes under the recorded name and leaves the decision path
// untouched. changed reports that the on-disk file no longer matched.
func (r *runner) archiveDecision(activationID, gateID, responseHash, decisionFile string, submittedRaw []byte) (bool, error) {
	if err := AssertSafeID(activationID, "activation_id"); err != nil {
		return false, err
	}
	if err := AssertSafeID(gateID, "gate id"); err != nil {
		return false, err
	}
	recordedDir := filepath.Join(r.opts.DecisionDir, "recorded")
	if err := os.MkdirAll(recordedDir, 0o700); err != nil {
		return false, fmt.Errorf("create recorded dir: %w", err)
	}
	recorded := filepath.Join(recordedDir, fmt.Sprintf("%s-%s-%s.json", activationID, gateID, responseHash))
	current, readErr := os.ReadFile(decisionFile)
	if readErr == nil && bytes.Equal(current, submittedRaw) {
		if err := os.Rename(decisionFile, recorded); err != nil {
			return false, fmt.Errorf("rename %s to %s: %w", decisionFile, recorded, err)
		}
		return false, nil
	}
	if err := os.WriteFile(recorded, submittedRaw, 0o600); err != nil {
		return false, fmt.Errorf("write submitted decision to %s: %w", recorded, err)
	}
	return true, nil
}
