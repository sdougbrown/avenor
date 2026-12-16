// Package poo drives a poo binary over its public stdio protocol.
//
// One process serves one avenor session: the provider starts the binary the
// roster entry resolved, performs the handshake, opens or loads a session,
// routes its events and owns its teardown.
package poo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/poo/wire/protocol"
)

const backendID = "poo"

// errOneSession is the refusal a provider that already serves a session gives:
// poo runs one session per process.
var errOneSession = errors.New("poo runs one session per process")

var messagingPollInterval = 100 * time.Millisecond
var messagingPollLimit = 10 * time.Second

// Provider is the poo backend: one process, one session.
type Provider struct {
	opts runtime.StartOptions
	// protocolVersions is what the handshake offers. A test narrows it to
	// prove the backend refuses a version it does not speak.
	protocolVersions []int

	mu       sync.Mutex
	client   *client
	sessions map[string]*sessionState
}

// sessionState is one opened session and the run it currently owns.
type sessionState struct {
	id        string
	mu        sync.Mutex
	activeRun string

	thinkingMu sync.Mutex
	thinking   string
}

func (s *sessionState) activeRunID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.activeRun
}

func (s *sessionState) setActiveRun(runID string) {
	s.mu.Lock()
	s.activeRun = runID
	s.mu.Unlock()
}

// A retry can reuse a session while its inbox has started a turn. Only ask
// Poo to change the level if this resume actually requests a different one.
func (s *sessionState) setThinking(ctx context.Context, c *client, level string) error {
	if level == "" {
		return nil
	}
	s.thinkingMu.Lock()
	defer s.thinkingMu.Unlock()
	if level == s.thinking {
		return nil
	}
	if err := c.setThinking(ctx, s.id, level); err != nil {
		return err
	}
	s.thinking = level
	return nil
}

// NewWithOptions builds the poo provider for one session.
func NewWithOptions(opts runtime.StartOptions) *Provider {
	return &Provider{
		opts:             opts,
		protocolVersions: []int{protocol.Version},
		sessions:         map[string]*sessionState{},
	}
}

var (
	_ runtime.Provider = (*Provider)(nil)
	_ runtime.Steerer  = (*Provider)(nil)
)

// WakesUnprompted reports that an inbox message can start a run while idle.
func (p *Provider) WakesUnprompted() bool { return true }

// RecoveredDenialIsCompletion reports that poo hands a denied call back to the
// model as a tool result and the run continues, so an end_turn after one is a
// completion rather than a tool_denied failure.
func (p *Provider) RecoveredDenialIsCompletion() bool { return true }

func (p *Provider) Start(ctx context.Context, opts runtime.StartOptions) (runtime.Session, error) {
	p.mu.Lock()
	merged := runtime.MergeStartOptions(p.opts, opts)
	open := len(p.sessions)
	p.mu.Unlock()
	if err := runtime.ValidateThinkingForBackend(backendID, merged.Thinking); err != nil {
		return runtime.Session{}, err
	}
	if open > 0 {
		return runtime.Session{}, errOneSession
	}
	workingDir, err := absoluteDir(merged.Dir)
	if err != nil {
		return runtime.Session{}, err
	}
	params := protocol.CreateParams{
		WorkingDir: workingDir,
		Profile:    merged.Agent,
	}
	if merged.Model != "" {
		params.Models = &protocol.ModelRoles{Chat: merged.Model}
	}
	baseline := time.Now()
	var warning string
	c, info, merged, err := p.openSession(ctx, merged, baseline, &warning, func(c *client) (protocol.SessionInfo, error) {
		info, err := c.createSession(ctx, params)
		return info, describeCreateFailure(merged, err)
	})
	if err != nil {
		return runtime.Session{}, err
	}
	on := merged.MessagingOn
	p.mu.Lock()
	p.opts = merged
	p.sessions[info.SessionID] = &sessionState{id: info.SessionID, thinking: merged.Thinking}
	p.mu.Unlock()

	return runtime.Session{
		SessionID:        info.SessionID,
		Backend:          backendID,
		Dir:              merged.Dir,
		PID:              c.pid(),
		MessagingOn:      &on,
		MessagingWarning: warning,
	}, nil
}

func checkMessaging(ctx context.Context, opts runtime.StartOptions, info protocol.SessionInfo, baseline time.Time) error {
	if opts.Broker == nil || opts.RuntimeID == "" {
		return &messagingFailure{reason: "broker identity was not provisioned"}
	}
	// A session offers avenor_message directly when poo elevated the
	// registry entries, and call_cli when it kept the call tool; either
	// says the session can run the messaging entries the manifests carry.
	found := false
	for _, tool := range info.Tools {
		if tool.Name == "avenor_message" || tool.Name == "call_cli" {
			found = true
			break
		}
	}
	if !found {
		return &messagingFailure{reason: "the session offered neither avenor_message nor call_cli"}
	}
	ctx, cancel := context.WithTimeout(ctx, messagingPollLimit)
	defer cancel()
	for {
		stamp, ok := opts.Broker.LastPolled(opts.RuntimeID)
		if !ok {
			return fmt.Errorf("broker has no run record for %s", opts.RuntimeID)
		}
		if stamp.After(baseline) {
			return nil
		}
		timer := time.NewTimer(messagingPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return &messagingFailure{reason: fmt.Sprintf("the broker saw no poll from run %s within %s", opts.RuntimeID, messagingPollLimit)}
		case <-timer.C:
		}
	}
}

// describeCreateFailure names the field poo refused, because the server's own
// message names the value and not what the roster entry should change.
func describeCreateFailure(opts runtime.StartOptions, err error) error {
	if err == nil {
		return nil
	}
	switch refusedCode(err) {
	case protocol.DataUnknownProfile:
		return fmt.Errorf("poo profile %q is not offered by this binary: %w", opts.Agent, err)
	case protocol.DataUnknownModel:
		return fmt.Errorf("poo chat model %q is not named in this binary's settings: %w", opts.Model, err)
	default:
		return err
	}
}

func (p *Provider) Resume(ctx context.Context, sessionID string) (runtime.Session, error) {
	return p.ResumeWithOptions(ctx, sessionID, runtime.StartOptions{})
}

// ResumeWithOptions uses the recorded launch identity and applies only the
// reasoning override requested for this resume.
func (p *Provider) ResumeWithOptions(ctx context.Context, sessionID string, opts runtime.StartOptions) (runtime.Session, error) {
	if sessionID == "" {
		return runtime.Session{}, errors.New("session id is required")
	}
	if err := runtime.ValidateThinkingForBackendResume(backendID, opts.Thinking); err != nil {
		return runtime.Session{}, err
	}
	// The launch is the identity the session was created with: the supervisor
	// resolves it from the session's own record before this provider exists, so
	// the process that resumes is the one the session belongs to.
	p.mu.Lock()
	merged := runtime.MergeStartOptions(p.opts, runtime.StartOptions{})
	merged.Thinking = opts.Thinking
	st := p.sessions[sessionID]
	c := p.client
	other := len(p.sessions) > 0 && st == nil
	p.mu.Unlock()
	if other {
		return runtime.Session{}, errOneSession
	}
	// The supervisor resumes on the provider it already holds for every
	// attempt after the first, so a retry or a parked run's follow-up names
	// the session this provider serves: that live session comes back as
	// itself instead of a refusal.
	if st != nil {
		if c != nil && c.live() {
			if err := st.setThinking(ctx, c, merged.Thinking); err != nil {
				return runtime.Session{}, err
			}
			return runtime.Session{
				SessionID:   sessionID,
				Backend:     backendID,
				Dir:         merged.Dir,
				PID:         c.pid(),
				MessagingOn: &merged.MessagingOn,
			}, nil
		}
		// The process behind the known session is gone: reap it, so the
		// fresh process the cross-process resume below starts is not blocked
		// by the dead one.
		if c != nil {
			p.discardProcess(c)
		}
	}
	baseline := time.Now()
	var warning string
	c, info, merged, err := p.openSession(ctx, merged, baseline, &warning, func(c *client) (protocol.SessionInfo, error) {
		info, err := c.loadSession(ctx, protocol.LoadParams{SessionID: sessionID})
		if err != nil {
			err = describeLoadFailure(sessionID, err)
		}
		return info, err
	})
	if err != nil {
		return runtime.Session{}, err
	}
	p.mu.Lock()
	p.opts = merged
	p.sessions[info.SessionID] = &sessionState{id: info.SessionID, thinking: merged.Thinking}
	p.mu.Unlock()

	return runtime.Session{
		SessionID:        info.SessionID,
		Backend:          backendID,
		Dir:              merged.Dir,
		PID:              c.pid(),
		MessagingOn:      &merged.MessagingOn,
		MessagingWarning: warning,
	}, nil
}

// describeLoadFailure names why a session could not be continued. A session the
// store does not hold is the unresumable-session failure the other backends
// report; a session this build and its settings no longer fit is reported as
// such, because another attempt with this session id cannot help.
func describeLoadFailure(sessionID string, err error) error {
	switch refusedCode(err) {
	case protocol.DataSessionNotFound:
		return fmt.Errorf("session not found: %s (poo holds no records for it: an ephemeral session keeps none)", sessionID)
	case protocol.DataSessionIncompatible, protocol.DataUnknownModel, protocol.DataUnknownProfile:
		return fmt.Errorf("cannot resume session %q: the session does not fit this build and settings: %w", sessionID, err)
	default:
		return fmt.Errorf("resume session %q: %w", sessionID, err)
	}
}

type messagingFailure struct{ reason string }

func (e *messagingFailure) Error() string { return e.reason }

// manifestRefusal checks text because poo v0.2.0's wire ErrorData has only
// Code and Detail, with the field name in the detail; stderr has no code.
func manifestRefusal(text string) bool {
	return strings.Contains(text, "feeds.paths") || strings.Contains(text, "cli_registry.paths")
}

// openSession applies the same fallback to creation and cross-process resume.
func (p *Provider) openSession(ctx context.Context, opts runtime.StartOptions, baseline time.Time, warning *string, open func(*client) (protocol.SessionInfo, error)) (*client, protocol.SessionInfo, runtime.StartOptions, error) {
	for {
		var c *client
		var err error
		if opts.MessagingOn && runtime.ProvisionPeer(opts) == nil {
			err = &messagingFailure{reason: "the run has no broker identity"}
		} else if opts.MessagingOn {
			if _, ok := opts.Broker.LastPolled(opts.RuntimeID); !ok {
				// A missing record violates a provisioning invariant, not a poo
				// messaging capability. Return a retryable error rather than
				// misreporting a version failure or hiding it with fallback.
				err = fmt.Errorf("broker has no run record for %s", opts.RuntimeID)
			}
		}
		if err == nil {
			c, err = p.openProcess(ctx, opts)
		}
		var info protocol.SessionInfo
		if err == nil {
			info, err = open(c)
			if err != nil && manifestRefusal(err.Error()) {
				err = &messagingFailure{reason: err.Error()}
			}
			if err == nil && opts.Thinking != "" {
				err = c.setThinking(ctx, info.SessionID, opts.Thinking)
			}
			if err == nil && opts.MessagingOn {
				err = checkMessaging(ctx, opts, info, baseline)
			}
			if err != nil {
				if info.SessionID != "" {
					_ = c.closeSession(info.SessionID)
				}
				p.discardProcess(c)
			}
		}
		if err == nil {
			return c, info, opts, nil
		}
		var failure *messagingFailure
		if !opts.MessagingOn || !errors.As(err, &failure) || ctx.Err() != nil {
			return nil, protocol.SessionInfo{}, opts, err
		}
		if opts.Messaging != nil && *opts.Messaging {
			return nil, protocol.SessionInfo{}, opts, &runtime.MessagingUnavailableError{Reason: "poo messaging requires poo v0.12.0 or later: " + failure.reason}
		}
		*warning = failure.reason
		log.Printf("warning: poo messaging unavailable: %s", failure.reason)
		opts.MessagingOn = false
	}
}

// openProcess starts the process and completes the handshake. A process that
// cannot complete the handshake is torn down, so a refused start or resume
// leaves nothing running.
func (p *Provider) openProcess(ctx context.Context, opts runtime.StartOptions) (*client, error) {
	c, err := p.ensureClient(ctx, opts)
	if err != nil {
		return nil, err
	}
	if _, err := c.initialize(ctx, p.versions()); err != nil {
		// Both closed-pipe shapes mean the child is gone: EPIPE because its
		// end of the pipe closed first, ErrClosed because exec's Wait closed
		// our stdin pipe while it reaped the child.
		closedPipe := errors.Is(err, syscall.EPIPE) || errors.Is(err, os.ErrClosed)
		exited := closedPipe
		select {
		case <-c.stdoutDone:
			exited = true
		default:
		}
		p.discardProcess(c)
		cause := c.exitCause()
		if opts.MessagingOn && exited && ctx.Err() == nil {
			for _, line := range strings.Split(cause, "\n") {
				if manifestRefusal(line) {
					line = strings.TrimSpace(line)
					if runes := []rune(line); len(runes) > 400 {
						line = string(runes[:400])
					}
					return nil, &messagingFailure{reason: line}
				}
			}
		}
		if closedPipe {
			return nil, fmt.Errorf("%w: %s", err, cause)
		}
		return nil, err
	}
	return c, nil
}

// discardProcess tears down a process that never opened a session, so a refused
// start or resume leaves no child behind and a later attempt starts clean.
func (p *Provider) discardProcess(c *client) {
	p.mu.Lock()
	if p.client == c {
		p.client = nil
	}
	p.mu.Unlock()
	_ = c.shutdown()
}

// Steer sends a steering message to the session's active run without waiting
// for that run to settle.
func (p *Provider) Steer(ctx context.Context, sessionID, prompt string) error {
	st, err := p.session(sessionID)
	if err != nil {
		return err
	}
	c, err := p.getClient()
	if err != nil {
		return err
	}
	runID := st.activeRunID()
	if runID == "" {
		runID, err = p.currentRunID(ctx, c, sessionID)
		if err != nil {
			return err
		}
	}
	if runID == "" {
		return errors.New("no active run to steer")
	}
	st.setActiveRun(runID)
	if _, err = p.steer(ctx, c, st, runID, prompt, 0); err != nil {
		st.setActiveRun("")
		return err
	}
	return nil
}

func (p *Provider) Prompt(ctx context.Context, sessionID string, prompt string) error {
	st, err := p.session(sessionID)
	if err != nil {
		return err
	}
	c, err := p.getClient()
	if err != nil {
		return err
	}

	// Hold the session's events so the acceptance record is published before
	// anything the backend emitted ahead of its answer.
	release := c.pauseEvents(sessionID)
	runID, err := p.acceptInput(ctx, c, st, prompt)
	if err != nil {
		release(nil)
		return err
	}
	submitted := events.Event{
		Event:     "agent.prompt_submitted",
		SessionID: sessionID,
		Fields:    map[string]any{"prompt_length": len(prompt)},
	}
	release(&submitted)

	return waitForSettle(ctx, c, sessionID, runID)
}

// acceptInput starts a run, or steers the one already active.
func (p *Provider) acceptInput(ctx context.Context, c *client, st *sessionState, text string) (string, error) {
	if runID := st.activeRunID(); runID != "" {
		return p.steer(ctx, c, st, runID, text, startRetries)
	}
	return p.startRun(ctx, c, st, text, startRetries)
}

// startRetries bounds the start/steer handoff. A run that settles while the
// client is choosing between steering it and starting its own costs one retry;
// a session that keeps refusing both is reported instead of retried forever.
const startRetries = 1

func (p *Provider) startRun(ctx context.Context, c *client, st *sessionState, text string, retries int) (string, error) {
	raw, rpcErr, err := c.call(ctx, protocol.MethodRunPrompt, protocol.PromptParams{
		SessionID: st.id,
		Text:      text,
	})
	if err != nil {
		return "", err
	}
	if rpcErr != nil {
		if isRefusal(rpcErr, protocol.DataBusy) {
			// A run the client has not observed yet owns the session, or a run
			// woke it: steer that run instead of starting another.
			return p.steerActive(ctx, c, st, text, retries)
		}
		return "", fmt.Errorf("run/prompt: %s", describeRefusal(rpcErr))
	}
	var result protocol.PromptResult
	if err := json.Unmarshal(raw, &result); err != nil {
		return "", fmt.Errorf("decode run/prompt result: %w", err)
	}
	if result.RunID == "" {
		return "", errors.New("run/prompt returned no run id")
	}
	st.setActiveRun(result.RunID)
	return result.RunID, nil
}

// steerActive steers the session's run without knowing its id yet.
func (p *Provider) steerActive(ctx context.Context, c *client, st *sessionState, text string, retries int) (string, error) {
	runID, err := p.currentRunID(ctx, c, st.id)
	if err != nil {
		return "", err
	}
	if runID == "" {
		if retries <= 0 {
			return "", errors.New("poo reported the session busy but named no active run")
		}
		// The run that refused the prompt settled before the session could name
		// it, so there is nothing to steer: start the turn this prompt wanted.
		return p.startRun(ctx, c, st, text, retries-1)
	}
	st.setActiveRun(runID)
	return p.steer(ctx, c, st, runID, text, retries)
}

func (p *Provider) steer(ctx context.Context, c *client, st *sessionState, runID, text string, retries int) (string, error) {
	_, rpcErr, err := c.call(ctx, protocol.MethodRunMessage, protocol.MessageParams{
		SessionID: st.id,
		Text:      text,
		Mode:      "steer",
	})
	if err != nil {
		return "", err
	}
	if rpcErr != nil {
		if isRefusal(rpcErr, protocol.DataNotRunning) {
			// The run settled between the decision and the send: start the
			// turn this prompt was meant to be.
			st.setActiveRun("")
			if retries <= 0 {
				return "", fmt.Errorf("run/message: %s", describeRefusal(rpcErr))
			}
			return p.startRun(ctx, c, st, text, retries-1)
		}
		return "", fmt.Errorf("run/message: %s", describeRefusal(rpcErr))
	}
	return runID, nil
}

// currentRunID asks the session which run is active. An empty id means none is.
func (p *Provider) currentRunID(ctx context.Context, c *client, sessionID string) (string, error) {
	raw, rpcErr, err := c.call(ctx, protocol.MethodSessionGet, protocol.GetParams{SessionID: sessionID})
	if err != nil {
		return "", err
	}
	if rpcErr != nil {
		return "", fmt.Errorf("session/get: %s", describeRefusal(rpcErr))
	}
	var result protocol.GetResult
	if err := json.Unmarshal(raw, &result); err != nil {
		return "", fmt.Errorf("decode session/get result: %w", err)
	}
	return result.RunID, nil
}

// waitForSettle blocks until the run settles, re-asking when one wait runs out.
func waitForSettle(ctx context.Context, c *client, sessionID, runID string) error {
	for {
		raw, rpcErr, err := c.call(ctx, protocol.MethodRunInspect, protocol.InspectParams{
			SessionID: sessionID,
			Wait: &protocol.InspectWait{
				Until:     "settled",
				RunID:     runID,
				TimeoutMS: inspectWaitMS,
			},
		})
		if err != nil {
			return err
		}
		if rpcErr != nil {
			if isRefusal(rpcErr, protocol.DataSessionClosed) {
				return fmt.Errorf("poo closed session %s before run %s settled", sessionID, runID)
			}
			return fmt.Errorf("run/inspect: %s", describeRefusal(rpcErr))
		}
		var result protocol.InspectResult
		if err := json.Unmarshal(raw, &result); err != nil {
			return fmt.Errorf("decode run/inspect result: %w", err)
		}
		if result.TimedOut {
			continue
		}
		return settleError(sessionID, classifyFromEvent(result.Settled))
	}
}

func (p *Provider) Cancel(ctx context.Context, sessionID string) error {
	st, err := p.session(sessionID)
	if err != nil {
		return err
	}
	c, err := p.getClient()
	if err != nil {
		return err
	}
	runID := st.activeRunID()
	if runID == "" {
		runID, err = p.currentRunID(ctx, c, sessionID)
		if err != nil {
			return err
		}
	}
	if runID == "" {
		// Nothing is running, so there is nothing to cancel.
		return nil
	}
	_, rpcErr, err := c.call(ctx, protocol.MethodRunCancel, protocol.CancelParams{
		SessionID: sessionID,
		RunID:     runID,
	})
	if err != nil {
		return err
	}
	if rpcErr != nil {
		if isRefusal(rpcErr, protocol.DataRunNotFound, protocol.DataNotRunning, protocol.DataSessionClosed) {
			// The cancel is idempotent: a run that already settled is done.
			return nil
		}
		return fmt.Errorf("run/cancel: %s", describeRefusal(rpcErr))
	}
	return nil
}

func (p *Provider) Events(ctx context.Context, sessionID string) (<-chan events.Event, error) {
	c, err := p.getClient()
	if err != nil {
		return nil, err
	}
	if _, err := p.session(sessionID); err != nil {
		return nil, err
	}
	out := make(chan events.Event, 256)
	c.subscribe(sessionID, out)
	go func() {
		<-ctx.Done()
		c.unsubscribe(sessionID, out)
		close(out)
	}()
	return out, nil
}

func (p *Provider) AnswerPermission(_ context.Context, sessionID, requestID string, response runtime.PermissionResponse) error {
	c, err := p.getClient()
	if err != nil {
		return err
	}
	return c.answerPermission(sessionID, requestID, response)
}

// Capabilities describes what this backend can do now. A permission ask is
// relayed and answered, and a recorded session is resumed in a fresh process.
func (p *Provider) Capabilities(context.Context) (runtime.Capabilities, error) {
	return runtime.Capabilities{
		Backend:             backendID,
		Permissions:         true,
		Resume:              true,
		ExternalServerURL:   false,
		SubprocessDiscovery: false,
		ModelSelection:      true,
	}, nil
}

// Close asks every open session to close, then closes stdin and reaps the
// process: SIGTERM at the exit grace, SIGKILL five seconds later.
func (p *Provider) Close() error {
	p.mu.Lock()
	c := p.client
	p.client = nil
	sessions := make([]*sessionState, 0, len(p.sessions))
	for _, st := range p.sessions {
		sessions = append(sessions, st)
	}
	p.sessions = map[string]*sessionState{}
	p.mu.Unlock()
	if c == nil {
		return nil
	}
	var firstErr error
	for _, st := range sessions {
		if err := c.closeSession(st.id); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := c.shutdown(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

func (p *Provider) versions() []int {
	if len(p.protocolVersions) == 0 {
		return []int{protocol.Version}
	}
	return p.protocolVersions
}

func (p *Provider) ensureClient(ctx context.Context, opts runtime.StartOptions) (*client, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.client != nil {
		return p.client, nil
	}
	c, err := startClient(ctx, opts, p.observeEvent)
	if err != nil {
		return nil, err
	}
	p.client = c
	return c, nil
}

// observeEvent tracks the session's active run from the event stream, so a
// prompt that arrives while one is running steers it instead of starting a
// second.
func (p *Provider) observeEvent(ev sessionEvent) {
	p.mu.Lock()
	st := p.sessions[ev.SessionID]
	p.mu.Unlock()
	if st == nil {
		return
	}
	switch ev.Type {
	case "run.started":
		if runID, _ := ev.Fields["run_id"].(string); runID != "" {
			st.setActiveRun(runID)
		}
	case "run.settled":
		st.setActiveRun("")
	}
}

func (p *Provider) session(sessionID string) (*sessionState, error) {
	p.mu.Lock()
	st := p.sessions[sessionID]
	p.mu.Unlock()
	if st == nil {
		return nil, fmt.Errorf("session %q not found", sessionID)
	}
	return st, nil
}

func (p *Provider) getClient() (*client, error) {
	p.mu.Lock()
	c := p.client
	p.mu.Unlock()
	if c == nil {
		return nil, errors.New("provider has not been started")
	}
	return c, nil
}

// absoluteDir resolves the directory the session's tools work in. poo requires
// it, and it must be absolute so the session does not depend on the child's
// working directory.
func absoluteDir(dir string) (string, error) {
	if dir == "" {
		dir = "."
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("resolve working directory %q: %w", dir, err)
	}
	return abs, nil
}
