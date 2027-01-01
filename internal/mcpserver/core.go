package mcpserver

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/router"
	"github.com/sdougbrown/avenor/internal/runstate"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runview"
	"github.com/sdougbrown/avenor/internal/shellquote"
	"github.com/sdougbrown/avenor/internal/spawnselection"
	"github.com/sdougbrown/avenor/internal/toolerr"
	"github.com/sdougbrown/avenor/internal/workflowtool"
)

// CoreOptions carries the transport-neutral configuration a Core needs. A
// transport adapter (avenor mcp, avenor bridge) owns transport concerns and
// supplies only what shared execution reads.
type CoreOptions struct {
	ControlSocket              string
	SupervisorSocket           string
	NoAutostart                bool
	IdleTimeout                time.Duration
	MaxWait                    time.Duration
	ControlClient              ControlClient
	Stderr                     io.Writer
	MCPLaunchWrapperPolicyPath string
	// TransportMode selects the surface formatting for wait hints and await
	// commands: "stdio" for clients sharing the supervisor host, anything else
	// (for example "http") for remote clients. Empty defaults to "stdio".
	TransportMode string
}

// ToolResult is one transport-neutral tool outcome. IsError marks a tool-level
// refusal the caller renders as an error result; ErrorCode carries the shared
// tool-error code when one exists.
type ToolResult struct {
	Text       string
	Structured any
	IsError    bool
	ErrorCode  string
}

// MessageProviderFactory lets a surface supply the router.Provider for one
// merged message/peers/group call without mutating Core. Returning a nil
// provider lets Core build its default supervisor provider.
type MessageProviderFactory func(ctx context.Context, raw json.RawMessage) (router.Provider, string, func(), error)

// SpawnExtra holds trusted surface-only spawn options that are not part of the
// MCP spawn schema. Never decode them from MCP tool requests. The host that
// owns the private bridge stdio pipes supplies wait, agent_profile and
// session_id per call; parent routing still requires a separate binding.
type SpawnExtra struct {
	AgentProfile string `json:"agent_profile,omitempty"`
	SessionID    string `json:"session_id,omitempty"`
	Wait         bool   `json:"wait,omitempty"`
	DefaultDir   string `json:"default_dir,omitempty"`
	Messaging    *bool  `json:"messaging,omitempty"`
	Delegation   *bool  `json:"delegation,omitempty"`
}

// CallContext is the immutable per-call identity and policy a surface supplies
// alongside a tool invocation. Core never retains any of it between calls.
type CallContext struct {
	DisableMessaging       bool
	Surface                messaging.Surface
	DefaultCancelActor     string
	ParentRunID            string
	ParentSupervisorPath   string
	MessageProviderFactory MessageProviderFactory
	GroupProviderOverride  messaging.GroupProvider
	SpawnExtra             SpawnExtra

	// OnUnboundParent lets a surface report a spawn whose parent belongs to
	// another supervisor.
	OnUnboundParent func(supervisorPath string)
}

func (call CallContext) normalized() CallContext {
	if call.Surface == "" {
		call.Surface = messaging.SurfaceMCP
	}
	return call
}

// Core owns the shared, transport-neutral tool execution state. It holds no
// MCP server, host binding, inbox, or per-request session state.
type Core struct {
	opts                  CoreOptions
	controlClient         ControlClient
	lifecycle             *supervisorLifecycle
	registry              *RunRegistry
	defaultSupervisorPath string
	diag                  *statusDiagnostics
	clock                 func() time.Time
	sleep                 func(context.Context, time.Duration) error

	// supervisorMu serializes lazy default-supervisor acquisition. The
	// persistent client is also the connection that owns mutating operations
	// in the control plane, so concurrent tool calls must share it.
	supervisorMu sync.Mutex
	closed       bool

	// messageSupervisorMu guards the outgoing-message supervisor cache below.
	messageSupervisorMu    sync.Mutex
	messageSupervisors     map[string]string
	messageSupervisorOrder []string

	// auxMu guards clients acquired through SupervisorClient whose caller has
	// no cleanup handle; Core.Close closes them with the shared supervisor.
	auxMu       sync.Mutex
	auxCleanups []func()
}

// NewCore validates options and constructs the shared executor core.
func NewCore(opts CoreOptions) (*Core, error) {
	if opts.NoAutostart && opts.SupervisorSocket == "" && opts.ControlClient == nil {
		return nil, fmt.Errorf("--no-autostart requires --supervisor-socket")
	}
	return newCore(opts), nil
}

func newCore(opts CoreOptions) *Core {
	if opts.TransportMode == "" {
		opts.TransportMode = "stdio"
	}
	c := &Core{
		opts:          opts,
		controlClient: opts.ControlClient,
		registry:      NewRunRegistry(),
		diag:          &statusDiagnostics{stderr: stderrOr(opts.Stderr)},
		clock:         time.Now,
		sleep:         sleepWithContext,
	}
	if opts.SupervisorSocket != "" {
		c.defaultSupervisorPath = opts.SupervisorSocket
	}
	return c
}

// Close releases the supervisor resources Core owns.
func (c *Core) Close() error {
	c.supervisorMu.Lock()
	lifecycle := c.lifecycle
	controlClient := c.controlClient
	c.lifecycle = nil
	c.controlClient = nil
	c.closed = true
	c.auxMu.Lock()
	cleanups := c.auxCleanups
	c.auxCleanups = nil
	c.auxMu.Unlock()
	c.supervisorMu.Unlock()
	for _, cleanup := range cleanups {
		if cleanup != nil {
			cleanup()
		}
	}

	if lifecycle != nil {
		return lifecycle.Close()
	}
	if controlClient != nil {
		return controlClient.Close()
	}
	return nil
}

// SupervisorClient returns the owner-capable control client and resolved
// supervisor path for supervisorID, sharing Core's lazy lifecycle. A fresh
// connection for an explicit non-default supervisor is closed with Core.
func (c *Core) SupervisorClient(ctx context.Context, supervisorID string) (ControlClient, string, error) {
	cl, cleanup, path, err := c.acquireSupervisor(supervisorID, ownerAccess)
	if err != nil {
		return nil, "", err
	}
	if cleanup == nil {
		return cl, path, nil
	}
	c.supervisorMu.Lock()
	if c.closed {
		c.supervisorMu.Unlock()
		cleanup()
		return nil, "", fmt.Errorf("control client not available")
	}
	c.auxMu.Lock()
	c.auxCleanups = append(c.auxCleanups, cleanup)
	c.auxMu.Unlock()
	c.supervisorMu.Unlock()
	return cl, path, nil
}

func (c *Core) isStdio() bool {
	return c.opts.TransportMode == "" || c.opts.TransportMode == "stdio"
}

var ErrUnknownTool = errors.New("unknown tool")

// ExecuteTool runs one named transport-neutral tool call. Typed tool failures
// are normalized into a ToolResult with IsError set; transport and internal
// failures stay Go errors.
func (c *Core) ExecuteTool(ctx context.Context, name string, rawArgs json.RawMessage, call CallContext) (ToolResult, error) {
	res, err := c.executeTool(ctx, name, rawArgs, call)
	if err != nil {
		if toolRes, ok := toolResultFromError(err); ok {
			return toolRes, nil
		}
		return ToolResult{}, err
	}
	return res, nil
}

func (c *Core) executeTool(ctx context.Context, name string, rawArgs json.RawMessage, call CallContext) (ToolResult, error) {
	if len(rawArgs) == 0 {
		rawArgs = json.RawMessage("{}")
	}
	call = call.normalized()
	switch name {
	case "status":
		var args statusArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return ToolResult{}, fmt.Errorf("invalid status arguments: %w", err)
		}
		out, err := c.executeStatus(ctx, args)
		if err != nil {
			return ToolResult{}, err
		}
		return ToolResult{Structured: out}, nil
	case "result":
		var args resultArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return ToolResult{}, fmt.Errorf("invalid result arguments: %w", err)
		}
		out, err := c.executeResult(ctx, args)
		if err != nil {
			return ToolResult{}, err
		}
		return ToolResult{Structured: out}, nil
	case "spawn":
		var args spawnArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return ToolResult{}, fmt.Errorf("invalid spawn arguments: %w", err)
		}
		out, err := c.executeSpawn(ctx, args, peerBinding{}, call)
		if err != nil {
			return ToolResult{}, err
		}
		return ToolResult{Structured: out}, nil
	case "shutdown":
		var args shutdownArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return ToolResult{}, fmt.Errorf("invalid shutdown arguments: %w", err)
		}
		out, err := c.executeShutdown(ctx, args)
		if err != nil {
			return ToolResult{}, err
		}
		return ToolResult{Structured: out}, nil
	case "kill":
		var args killArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return ToolResult{}, fmt.Errorf("invalid kill arguments: %w", err)
		}
		out, err := c.executeKill(ctx, args)
		if err != nil {
			return ToolResult{}, err
		}
		return ToolResult{Structured: out}, nil
	case "prompt":
		var args promptArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return ToolResult{}, fmt.Errorf("invalid prompt arguments: %w", err)
		}
		out, err := c.executePrompt(ctx, args)
		if err != nil {
			return ToolResult{}, err
		}
		return ToolResult{Structured: out}, nil
	case "answer_permission":
		var args permissionArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return ToolResult{}, fmt.Errorf("invalid answer_permission arguments: %w", err)
		}
		out, err := c.executeAnswerPermission(ctx, args)
		if err != nil {
			return ToolResult{}, err
		}
		return ToolResult{Structured: out}, nil
	case "events":
		var args eventsArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return ToolResult{}, fmt.Errorf("invalid events arguments: %w", err)
		}
		out, err := c.executeEvents(ctx, args)
		if err != nil {
			return ToolResult{}, err
		}
		return ToolResult{Structured: out}, nil
	case "workflow":
		return c.executeWorkflow(ctx, rawArgs, call)
	case "inspect":
		var args inspectArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return ToolResult{}, fmt.Errorf("invalid inspect arguments: %w", err)
		}
		out, err := c.executeInspect(ctx, args)
		if err != nil {
			return ToolResult{}, err
		}
		encoded, err := json.Marshal(out)
		if err != nil {
			return ToolResult{}, err
		}
		return ToolResult{Text: string(encoded), Structured: out}, nil
	}
	if !call.DisableMessaging {
		switch name {
		case "message":
			return c.executeMessage(ctx, rawArgs, call)
		case "peers":
			return c.executePeers(ctx, rawArgs, call)
		case "group":
			return c.executeGroup(ctx, rawArgs, call)
		}
	}
	return ToolResult{}, fmt.Errorf("%w: %s", ErrUnknownTool, name)
}

type inspectArgs struct {
	RunID        string `json:"run_id"`
	SupervisorID string `json:"supervisor_id,omitempty"`
	Limit        int    `json:"limit,omitempty"`
	AfterSeq     *int64 `json:"after_seq,omitempty"`
}

func (c *Core) executeInspect(ctx context.Context, args inspectArgs) (runview.InspectResult, error) {
	if strings.TrimSpace(args.RunID) == "" {
		return runview.InspectResult{}, fmt.Errorf("run_id is required")
	}
	supervisorID := c.resultSupervisorID(args.RunID, args.SupervisorID)
	cl, cleanup, err := c.getReadClientForSupervisor(supervisorID)
	if err != nil {
		return runview.InspectResult{}, err
	}
	defer cleanup()
	supervisorPath := c.getSupervisorPath(supervisorID)

	ri, err := c.lookupRun(cl, supervisorPath, args.RunID)
	if err != nil {
		return runview.InspectResult{}, err
	}
	key := args.RunID
	if ri != nil {
		key = ri.RunID
	}
	status, err := c.queryRunStatus(cl, supervisorPath, key)
	if err != nil {
		if ri == nil && statusReportsNoRuntime(err, key) {
			switch peer, res := c.brokerPeer(ctx, cl, supervisorPath, key); res.Match {
			case messaging.MatchAmbiguous:
				return runview.InspectResult{}, router.AmbiguousName(key, res.Candidates)
			case messaging.MatchUnique:
				status = brokerPeerStatus(peer)
			default:
				return runview.InspectResult{}, err
			}
		} else {
			return runview.InspectResult{}, err
		}
	}

	var eventRI *RunInfo
	if ri == nil {
		eventRI = &RunInfo{
			RunID:        key,
			Label:        stringField(status, "label"),
			RuntimeID:    stringField(status, "runtime_id"),
			SupervisorID: supervisorPath,
			SentinelPath: stringField(status, "sentinel_file"),
		}
	} else {
		copied := *ri
		eventRI = &copied
	}
	if eventRI.EventLogPath == "" {
		eventRI.EventLogPath = stringField(status, "event_path")
	}
	events, _, _, err := c.readRunEvents(ctx, cl, eventRI, nil, args.Limit, args.AfterSeq)
	if err != nil {
		return runview.InspectResult{}, err
	}
	return runview.BuildInspect(status, events, nil), nil
}

func toolResultFromError(err error) (ToolResult, bool) {
	object, message, ok := toolerr.ToolFailure(err)
	if !ok {
		return ToolResult{}, false
	}
	code := ""
	var toolErr *toolerr.ToolError
	if errors.As(err, &toolErr) {
		code = toolErr.Code
	}
	return ToolResult{Text: message, Structured: object, IsError: true, ErrorCode: code}, true
}

// clampWait applies the configured wait budget. A requested duration of 0
// means the caller named no bound, so the budget supplies one. An explicit
// timeout is the caller's own bound and is honored even past the budget.
func (c *Core) clampWait(requested time.Duration) (time.Duration, bool) {
	if c.opts.MaxWait <= 0 {
		return requested, false
	}
	if requested == 0 {
		return c.opts.MaxWait, true
	}
	return requested, false
}

func (c *Core) executeStatus(ctx context.Context, args statusArgs) (statusToolOutput, error) {
	if args.View != "" && args.View != "lifecycle" && args.View != "full" {
		return statusToolOutput{}, fmt.Errorf("view must be lifecycle or full")
	}
	condition, err := parseWaitCondition(args.WaitFor)
	if err != nil {
		return statusToolOutput{}, err
	}
	if condition == "" && args.Timeout != "" {
		return statusToolOutput{}, fmt.Errorf("timeout requires wait_for")
	}
	if condition != "" && args.RunID == "" {
		return statusToolOutput{}, fmt.Errorf("run_id is required when wait_for is set")
	}

	var requested time.Duration
	if args.Timeout != "" {
		seconds, err := parseTimeoutSeconds(args.Timeout)
		if err != nil {
			return statusToolOutput{}, err
		}
		requested = time.Duration(seconds) * time.Second
	}
	effective, clamped := c.clampWait(requested)
	var deadline time.Time
	if effective > 0 {
		deadline = c.clock().Add(effective)
	}

	cl, cleanup, err := c.getReadClientForSupervisor(args.SupervisorID)
	if err != nil {
		return statusToolOutput{}, err
	}
	defer cleanup()
	supervisorPath := c.getSupervisorPath(args.SupervisorID)

	if args.RunID == "" {
		results, err := cl.List()
		if err != nil {
			return statusToolOutput{}, fmt.Errorf("list runs: %w", err)
		}
		translated := make([]map[string]any, 0, len(results))
		seenRegistryRuns := make(map[string]bool)
		registryByRuntimeID := make(map[string]*RunInfo)
		registryByTurn := make(map[[2]string]*RunInfo)
		registryEntries := c.registry.All()
		for _, ri := range registryEntries {
			if ri.SupervisorID == supervisorPath {
				if _, ok := registryByRuntimeID[ri.RuntimeID]; !ok {
					registryByRuntimeID[ri.RuntimeID] = ri
				}
				key := [2]string{ri.RuntimeID, ri.SentinelPath}
				if _, ok := registryByTurn[key]; !ok {
					registryByTurn[key] = ri
				}
			}
		}
		for _, entry := range results {
			runtimeID, _ := entry["runtime_id"].(string)
			ri := registryByRuntimeID[runtimeID]
			if path := stringField(entry, "sentinel_file"); path != "" {
				ri = registryByTurn[[2]string{runtimeID, path}]
			}
			var sentinelPath string
			if ri != nil {
				sentinelPath = ri.SentinelPath
			}
			ts := translateStatus(c.diag, runtimeID, entry, sentinelPath)
			if len(ts) > 0 {
				if ri != nil {
					seenRegistryRuns[ri.RunID] = true
					applyRunInfoIdentity(ts, ri)
					ts["run_id"] = ri.RunID
					ts["label"] = ri.Label
				}
				translated = append(translated, shapeStatusForView(ts, args.View))
			}
		}
		for _, ri := range registryEntries {
			if seenRegistryRuns[ri.RunID] || ri.SupervisorID != supervisorPath {
				continue
			}
			if ts, ok := terminalStatusFromRunInfo(ri); ok {
				translated = append(translated, shapeStatusForView(ts, args.View))
			}
		}
		runs := make([]statusRun, 0, len(translated))
		for _, ts := range translated {
			runs = append(runs, statusRunFromMap(ts))
		}
		count := len(runs)
		return statusToolOutput{Runs: &runs, Count: &count}, nil
	}

	ri, err := c.lookupRun(cl, supervisorPath, args.RunID)
	if err != nil {
		return statusToolOutput{}, err
	}
	key := args.RunID
	if ri != nil {
		key = ri.RunID
	}
	var timedOut bool
	var ts map[string]any
	if condition != "" {
		ts, timedOut, err = c.waitForRun(ctx, cl, supervisorPath, key, condition, deadline)
	} else {
		ts, err = c.queryRunStatus(cl, supervisorPath, key)
	}
	if err != nil {
		if ri == nil && statusReportsNoRuntime(err, key) {
			switch peer, res := c.brokerPeer(ctx, cl, supervisorPath, key); res.Match {
			case messaging.MatchAmbiguous:
				return statusToolOutput{}, router.AmbiguousName(key, res.Candidates)
			case messaging.MatchUnique:
				if condition != "" {
					return statusToolOutput{}, errBrokerPeerNoWait
				}
				return statusToolOutput{statusRun: statusRunFromMap(shapeStatusForView(brokerPeerStatus(peer), args.View))}, nil
			}
		}
		return statusToolOutput{}, err
	}
	if timedOut {
		ts["timed_out"] = true
		if clamped {
			ts["wait_clamped"] = true
		}
	}
	return statusToolOutput{statusRun: statusRunFromMap(shapeStatusForView(ts, args.View))}, nil
}

// RuntimeID resolves public handles for clients of the supervisor event stream.
func (c *Core) RuntimeID(cl ControlClient, path, key string) (string, error) {
	ri, err := c.lookupRun(cl, path, key)
	if err != nil {
		return "", err
	}
	if ri != nil {
		return ri.RuntimeID, nil
	}
	return key, nil
}

// lookupRun resolves key (an MCP run UUID or a label) against the selected
// supervisor, rehydrating the registry from the supervisor's list on a miss.
func (c *Core) lookupRun(cl ControlClient, supervisorPath, key string) (*RunInfo, error) {
	if ri := c.registry.Lookup(supervisorPath, key); ri != nil {
		return ri, nil
	}
	entries, err := cl.List()
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	var (
		sentinelMatch = -1
		runtimeMatch  = -1
		labelMatches  []int
	)
	for i := range entries {
		entry := entries[i]
		sentinelFile, _ := entry["sentinel_file"].(string)
		if key != "" && filepath.Base(sentinelFile) == "avenor-run-"+key+".done" {
			if sentinelMatch == -1 {
				sentinelMatch = i
			}
			continue
		}
		runtimeID, _ := entry["runtime_id"].(string)
		if key != "" && runtimeID == key {
			if runtimeMatch == -1 {
				runtimeMatch = i
			}
			continue
		}
		label, _ := entry["label"].(string)
		if key != "" && label != "" && label == key {
			labelMatches = append(labelMatches, i)
		}
	}
	matched := -1
	switch {
	case sentinelMatch != -1:
		matched = sentinelMatch
	case runtimeMatch != -1:
		matched = runtimeMatch
	case len(labelMatches) == 1:
		matched = labelMatches[0]
	case len(labelMatches) > 1:
		ids := make([]string, 0, len(labelMatches))
		for _, i := range labelMatches {
			id, _ := entries[i]["runtime_id"].(string)
			ids = append(ids, id)
		}
		return nil, router.AmbiguousName(key, ids)
	}
	if matched != -1 {
		c.reapStaleLabel(supervisorPath, entries, entries[matched])
		return c.runInfoFromListEntry(entries[matched], supervisorPath)
	}
	if ri := c.registry.LookupLabel(supervisorPath, key); ri != nil {
		return ri, nil
	}
	return nil, nil
}

func (c *Core) lookupRunByPublicID(cl ControlClient, supervisorPath, runID string) (*RunInfo, error) {
	if _, err := uuid.Parse(runID); err != nil {
		return nil, nil
	}
	if ri := c.registry.Lookup(supervisorPath, runID); ri != nil {
		return ri, nil
	}
	entries, err := cl.List()
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	for _, entry := range entries {
		sentinelFile, _ := entry["sentinel_file"].(string)
		if runstate.RunIDFromSentinel(sentinelFile) != runID {
			continue
		}
		c.reapStaleLabel(supervisorPath, entries, entry)
		return c.runInfoFromListEntry(entry, supervisorPath)
	}
	return nil, nil
}

func (c *Core) reapStaleLabel(supervisorPath string, liveEntries []map[string]any, entry map[string]any) {
	label, _ := entry["label"].(string)
	if label == "" {
		return
	}
	old := c.registry.LookupLabel(supervisorPath, label)
	if old == nil {
		return
	}
	runtimeID, _ := entry["runtime_id"].(string)
	sentinelFile, _ := entry["sentinel_file"].(string)
	newRunID := runstate.RunIDFromSentinel(sentinelFile)
	if newRunID == "" {
		newRunID = runtimeID
	}
	if old.RunID == newRunID {
		return
	}
	liveRuntimes := make(map[string]bool, len(liveEntries))
	for _, live := range liveEntries {
		if rid, ok := live["runtime_id"].(string); ok {
			liveRuntimes[rid] = true
		}
	}
	if liveRuntimes[old.RuntimeID] {
		return
	}
	c.registry.UnlinkLabel(old.SupervisorID, old.Label)
}

func (c *Core) checkLabelAvailable(cl ControlClient, supervisorPath, label string) error {
	entries, err := cl.List()
	if err != nil {
		return nil
	}
	live := make([]map[string]any, 0, len(entries))
	for _, entry := range entries {
		status, _ := entry["status"].(string)
		if runstate.IsTerminalStatus(runstate.RuntimeStatus(status)) {
			continue
		}
		live = append(live, entry)
	}
	for _, entry := range live {
		if l, _ := entry["label"].(string); l == label {
			runtimeID, _ := entry["runtime_id"].(string)
			return fmt.Errorf("label already in use: %s (runtime %s)", label, runtimeID)
		}
	}
	if holder := c.registry.LabelHolder(label); holder != nil && holder.SupervisorID != supervisorPath {
		if _, terminal := terminalStatusFromRunInfo(holder); terminal {
			c.registry.UnlinkLabel(holder.SupervisorID, label)
		} else {
			return fmt.Errorf("label already in use: %s (mapped to supervisor %s runtime %s)",
				label, holder.SupervisorID, holder.RuntimeID)
		}
	}
	c.reapStaleLabel(supervisorPath, live, map[string]any{"label": label})
	return nil
}

func (c *Core) runInfoFromListEntry(entry map[string]any, supervisorPath string) (*RunInfo, error) {
	runtimeID, _ := entry["runtime_id"].(string)
	sentinelFile, _ := entry["sentinel_file"].(string)
	runID := runstate.RunIDFromSentinel(sentinelFile)
	if runID == "" {
		runID = runtimeID
	}
	label, _ := entry["label"].(string)
	var identity resolvedSpawnIdentity
	applySpawnIdentity(entry, &identity)
	info := newRunInfo(runInfoBase{
		RunID:        runID,
		Label:        label,
		RuntimeID:    runtimeID,
		SessionID:    stringField(entry, "session_id"),
		SupervisorID: supervisorPath,
		SentinelPath: sentinelFile,
		EventLogPath: cmp.Or(stringField(entry, "on_event"), stringField(entry, "event_path")),
		Identity:     identity,
	})
	info.Dir = stringField(entry, "dir")
	info.Thinking = stringField(entry, "thinking")
	info.AutoApprove, _ = entry["auto_approve"].(bool)
	if ms, ok := entry["started_at"].(float64); ok && ms > 0 {
		info.CreatedAt = time.UnixMilli(int64(ms))
	}
	if err := c.registry.Store(info); err != nil {
		return nil, fmt.Errorf("registry store: %w", err)
	}
	return info, nil
}

func (c *Core) otherTurnOwnsSentinel(ri *RunInfo, path string) bool {
	if path == "" {
		return false
	}
	if ri.SentinelPath != "" {
		return path != ri.SentinelPath
	}
	return c.registry.OtherTurnOwnsSentinel(ri.SupervisorID, ri.RuntimeID, ri.RunID, path)
}

func (c *Core) queryRunStatus(cl ControlClient, supervisorPath, runID string) (map[string]any, error) {
	ri := c.registry.Lookup(supervisorPath, runID)
	if ri != nil {
		result, err := cl.Status(ri.RuntimeID)
		if err != nil {
			if ts, ok := terminalStatusFromRunInfo(ri); ok {
				return ts, nil
			}
			return nil, fmt.Errorf("status: %w", err)
		}
		if c.otherTurnOwnsSentinel(ri, stringField(result, "sentinel_file")) {
			if ts, ok := terminalStatusFromRunInfo(ri); ok {
				ts["_historical_turn"] = true
				return ts, nil
			}
			return nil, fmt.Errorf("status for run %q unavailable: %w", ri.RunID, ErrRunMovedTurn)
		}
		ts := translateStatus(c.diag, ri.RuntimeID, result, ri.SentinelPath)
		applyRunInfoIdentity(ts, ri)
		ts["run_id"] = ri.RunID
		ts["label"] = ri.Label
		return ts, nil
	}

	result, err := cl.Status(runID)
	if err != nil {
		return nil, fmt.Errorf("status: %w", err)
	}
	runtimeID := stringField(result, "runtime_id")
	if runtimeID == "" {
		runtimeID = runID
	}
	ts := translateStatus(c.diag, runtimeID, result, "")
	ts["run_id"] = runID
	if _, ok := ts["label"]; !ok {
		ts["label"] = runID
	}
	return ts, nil
}

func (c *Core) recoverFinalOutput(supervisorPath, runID string) (string, bool) {
	ri := c.registry.Lookup(supervisorPath, runID)
	if ri == nil || ri.EventLogPath == "" {
		return "", false
	}
	output, found, err := readFinalOutput(ri.EventLogPath)
	if err != nil {
		return "", false
	}
	return output, found
}

func (c *Core) resultSupervisorID(runID, requestedSupervisorID string) string {
	if requestedSupervisorID != "" {
		return requestedSupervisorID
	}
	return c.supervisorForRunKey(runID)
}

func (c *Core) retrieveFinalOutput(cl ControlClient, supervisorPath, runID string, status map[string]any) {
	fullResultRetrieved := false
	output, found := c.recoverFinalOutput(supervisorPath, runID)
	if found {
		status["final_output"] = output
		status["final_output_truncated"] = false
		fullResultRetrieved = true
	}
	historical, _ := status["_historical_turn"].(bool)
	if results, ok := cl.(interface {
		Result(string) (map[string]any, error)
	}); ok && !historical && !fullResultRetrieved {
		runtimeID, _ := status["runtime_id"].(string)
		if result, err := results.Result(runtimeID); err == nil {
			info := c.registry.Lookup(supervisorPath, stringField(status, "run_id"))
			path := stringField(status, "sentinel_file")
			if info != nil {
				path = info.SentinelPath
			}
			matchesTurn := (info == nil && path == "") || (path != "" && stringField(result, "sentinel_file") == path)
			if output := stringField(result, "final_output"); output != "" && matchesTurn {
				status["final_output"] = output
				status["final_output_truncated"] = false
				fullResultRetrieved = true
			}
		}
	}
	if !fullResultRetrieved {
		if output != "" && stringField(status, "final_output") == "" {
			status["final_output"] = output
		}
		if _, ok := status["final_output"].(string); ok {
			status["final_output_truncated"] = true
		}
	}
}

func (c *Core) executeResult(ctx context.Context, args resultArgs) (map[string]any, error) {
	if args.RunID == "" {
		return nil, fmt.Errorf("run_id is required")
	}

	wait := args.Wait == nil || *args.Wait
	var requested time.Duration
	if args.Timeout != "" {
		seconds, err := parseTimeoutSeconds(args.Timeout)
		if err != nil {
			return nil, err
		}
		requested = time.Duration(seconds) * time.Second
	}
	effective, clamped := c.clampWait(requested)
	var deadline time.Time
	if effective > 0 {
		deadline = c.clock().Add(effective)
	}

	supervisorID := c.resultSupervisorID(args.RunID, args.SupervisorID)
	cl, cleanup, err := c.getReadClientForSupervisor(supervisorID)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	supervisorPath := c.getSupervisorPath(supervisorID)

	ri, err := c.lookupRun(cl, supervisorPath, args.RunID)
	if err != nil {
		return nil, err
	}
	key := args.RunID
	if ri != nil {
		key = ri.RunID
	}

	var status map[string]any
	var timedOut bool
	if wait {
		status, timedOut, err = c.waitForRun(ctx, cl, supervisorPath, key, waitTurnComplete, deadline)
	} else {
		status, err = c.queryRunStatus(cl, supervisorPath, key)
	}
	if err != nil {
		return nil, err
	}

	if isTerminalStatus(status) && !hasPendingPermission(status) {
		c.retrieveFinalOutput(cl, supervisorPath, key, status)
		if stringField(status, "final_output") == "" && status["_historical_turn"] != true {
			turn := RunInfo{SupervisorID: supervisorPath, RunID: key, RuntimeID: cmp.Or(stringField(status, "runtime_id"), key)}
			if ri != nil {
				turn = *ri
			}
			turn.SentinelPath = cmp.Or(turn.SentinelPath, stringField(status, "sentinel_file"))
			history, ok, err := c.runHistory(ctx, cl, &turn, nil, control.EventHistoryLimit)
			if err != nil {
				return nil, fmt.Errorf("read history: %w", err)
			}
			if ok {
				if preview := historyResultPreview(status, history.Events); preview != "" {
					status["final_output"], status["final_output_truncated"] = preview, true
				}
			}
		}
	}
	result := resultFromStatus(status, timedOut)
	if clamped && timedOut {
		result["wait_clamped"] = true
		target := stringField(status, "label")
		if target == "" {
			if rt := stringField(status, "runtime_id"); rt != "" {
				target = rt
			}
		}
		if target == "" {
			target = key
		}
		if c.isStdio() {
			result["wait_hint"] = fmt.Sprintf("The wait budget expired before the run finished. Run avenor await %s --until done --socket %s in a background shell to be woken when it settles.", shellquote.Quote(target), shellquote.Quote(supervisorPath))
		} else {
			result["wait_hint"] = fmt.Sprintf("The wait budget expired before the run finished. Call result again with run_id %q and an explicit timeout, such as \"30m\", to wait longer. A background tool call works well when your harness supports one.", key)
		}
	}
	return result, nil
}

func (c *Core) executeSpawn(ctx context.Context, args spawnArgs, binding peerBinding, call CallContext) (map[string]any, error) {
	extra := call.SpawnExtra
	dir := args.Dir
	if dir == "" {
		dir = extra.DefaultDir
	}
	if dir == "" {
		return nil, fmt.Errorf("dir is required")
	}
	if err := spawnselection.Validate(spawnselection.Input{
		Agent:       args.Agent,
		Model:       args.Model,
		Backend:     args.Backend,
		RosterFile:  args.RosterFile,
		RosterEntry: args.RosterEntry,
	}, false); err != nil {
		return nil, err
	}
	if err := runtime.ValidateThinking(args.Thinking); err != nil {
		return nil, err
	}
	if err := runtime.ValidateLaunchWrapper(args.LaunchWrapper); err != nil {
		return nil, fmt.Errorf("launch_wrapper: %w", err)
	}
	if len(args.IdempotencyKey) > 256 {
		return nil, fmt.Errorf("idempotency_key too long (max 256 bytes)")
	}

	runID := uuid.New().String()
	labelDerived := args.Label == ""
	label := args.Label
	if label == "" {
		label = runID
	}

	sentinelPath, eventLogPath := runArtifactPaths(runID)

	params := map[string]any{
		"dir":           dir,
		"label":         label,
		"sentinel_file": sentinelPath,
		"on_event":      eventLogPath,
	}

	if args.IdempotencyKey != "" {
		params["idempotency_key"] = "spawn:" + args.IdempotencyKey
		if labelDerived {
			params["label_derived"] = true
		}
	}
	if args.Agent != "" {
		params["agent"] = args.Agent
	}
	if args.Prompt != "" {
		params["prompt"] = args.Prompt
	}
	if args.PromptFile != "" {
		params["prompt_file"] = args.PromptFile
	}
	if args.Model != "" {
		params["model"] = args.Model
	}
	if args.Thinking != "" {
		params["thinking"] = args.Thinking
	}
	if len(args.LaunchWrapper) > 0 {
		params["launch_wrapper"] = args.LaunchWrapper
	}
	if args.Backend != "" {
		params["backend"] = args.Backend
	}
	if args.RosterFile != "" {
		params["roster_file"] = args.RosterFile
	}
	if args.RosterEntry != "" {
		params["roster_entry"] = args.RosterEntry
	}
	if args.AutoApprove {
		params["auto_approve"] = true
	}
	if args.PersistSession != nil {
		params["persist_sessions"] = *args.PersistSession
	}
	messagingChoice := args.Messaging
	if extra.Messaging != nil {
		messagingChoice = extra.Messaging
	}
	if messagingChoice != nil {
		params["messaging"] = *messagingChoice
	}
	delegationChoice := args.Delegation
	if extra.Delegation != nil {
		delegationChoice = extra.Delegation
	}
	if delegationChoice != nil {
		params["delegation"] = *delegationChoice
	}
	if args.Park != nil {
		params["park"] = *args.Park
	}
	if args.ServerURL != "" {
		params["server_url"] = args.ServerURL
	}
	if extra.AgentProfile != "" {
		params["agent_profile"] = extra.AgentProfile
	}
	if extra.SessionID != "" {
		params["session_id"] = extra.SessionID
	}
	if args.Timeout != "" {
		secs, err := parseTimeoutSeconds(args.Timeout)
		if err != nil {
			return nil, err
		}
		params["timeout"] = secs
	}

	cl, cleanup, supervisorPath, err := c.getClientForSupervisorWithPath(args.SupervisorID)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	// The parent route is injected only when the parent belongs to the target
	// supervisor; elsewhere no consumer serves that run, so the child starts
	// without a parent route.
	var parentRunID string
	parentRoute := false
	if call.ParentRunID != "" {
		if call.ParentSupervisorPath == supervisorPath || (call.ParentSupervisorPath == "" && args.SupervisorID == "") {
			parentRunID = call.ParentRunID
		} else if call.OnUnboundParent != nil {
			call.OnUnboundParent(supervisorPath)
		}
	}
	if parentRunID != "" {
		params["parent_run_id"] = parentRunID
		parentRoute = true
	} else if binding.file != "" {
		peer, err := readPeerRecord(binding.file, binding.host)
		if err != nil {
			return nil, fmt.Errorf("the avenor %s peer record cannot be used: %s", peerHostTitle(binding.host), sanitizeCredential(err.Error(), ""))
		}
		params["parent_run_id"] = peer.record.RunID
		params["parent_peer"] = true
		params["parent_broker_url"] = peer.record.BrokerURL
		parentRoute = true
	}

	if args.Label != "" && args.IdempotencyKey == "" {
		if err := c.checkLabelAvailable(cl, supervisorPath, args.Label); err != nil {
			return nil, err
		}
	}

	result, err := cl.SpawnMCP(params)
	if err != nil {
		if isMethodNotFound(err) {
			if len(args.LaunchWrapper) > 0 {
				return nil, errors.New("launch_wrapper: disabled for MCP on this supervisor")
			}
			return nil, errors.New("spawn: this supervisor predates the MCP-gated spawn_mcp verb")
		}
		return nil, fmt.Errorf("spawn: %w", err)
	}

	if args.IdempotencyKey != "" {
		if sent, ok := result["sentinel_file"].(string); ok && sent != "" {
			sentinelPath = sent
			if id := runstate.RunIDFromSentinel(sent); id != "" {
				runID = id
			}
		}
		if ev, ok := result["on_event"].(string); ok && ev != "" {
			eventLogPath = ev
		}
		if labelDerived {
			label = runID
		}
	}

	runtimeID, _ := result["runtime_id"].(string)
	sessionID, _ := result["session_id"].(string)
	if sessionID == "" {
		sessionID = extra.SessionID
	}
	identity := resolveSpawnIdentity(cl, runtimeID, result, args)
	if identity.AgentProfile == "" && extra.AgentProfile != "" {
		identity.AgentProfile = extra.AgentProfile
	}

	info := newRunInfo(runInfoBase{
		RunID:        runID,
		Label:        label,
		RuntimeID:    runtimeID,
		SessionID:    sessionID,
		SupervisorID: supervisorPath,
		SentinelPath: sentinelPath,
		EventLogPath: eventLogPath,
		Identity:     identity,
	})
	info.Thinking = args.Thinking
	info.Dir = dir
	info.AutoApprove = args.AutoApprove
	if err := c.registry.Store(info); err != nil {
		return nil, fmt.Errorf("registry store: %w", err)
	}

	var awaitCommand string
	var waitHint string
	if c.isStdio() {
		awaitCommand = fmt.Sprintf("avenor await %s --until done --socket %s", shellquote.Quote(label), shellquote.Quote(supervisorPath))
		waitHint = "Run await_command in a background shell to be woken when the run settles."
	} else {
		waitHint = "This client reaches the supervisor over the network, so a shell command naming the local socket cannot run where you are. Call result with run_id and an explicit timeout in a background tool call."
	}
	if c.opts.MaxWait > 0 {
		waitHint += " Without a timeout of your own, the wait is budgeted and can return early with wait_clamped."
	}
	response := map[string]any{
		"run_id":        runID,
		"label":         label,
		"supervisor_id": supervisorPath,
		"parent_route":  parentRoute,
		"wait_hint":     waitHint,
	}
	if runtimeID != "" {
		response["runtime_id"] = runtimeID
	}
	if awaitCommand != "" {
		response["await_command"] = awaitCommand
	}
	if parentWarning, _ := result["parent_warning"].(string); parentWarning != "" {
		response["parent_warning"] = parentWarning
	}
	if extra.Wait {
		var deadline time.Time
		if c.opts.MaxWait > 0 {
			deadline = c.clock().Add(c.opts.MaxWait)
		}
		status, timedOut, waitErr := c.waitForRun(ctx, cl, supervisorPath, runID, waitTerminal, deadline)
		if waitErr != nil {
			return nil, waitErr
		}
		if status != nil {
			response["status"] = status
		}
		if timedOut {
			response["timed_out"] = true
		}
	}
	return response, nil
}

func (c *Core) executeShutdown(ctx context.Context, args shutdownArgs) (map[string]any, error) {
	mode := "graceful"
	if args.Force {
		mode = "kill"
	}

	cl, cleanup, err := c.getClientForSupervisor(args.SupervisorID)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	c.supervisorMu.Lock()
	lifecycle := c.lifecycle
	controlClient := c.controlClient
	defaultSupervisorPath := c.defaultSupervisorPath
	supervisorPath := args.SupervisorID
	if supervisorPath == "" {
		supervisorPath = defaultSupervisorPath
	}
	useLifecycle := lifecycle != nil &&
		(args.SupervisorID == "" || supervisorPath == defaultSupervisorPath)
	if useLifecycle {
		// Hold supervisorMu across the shutdown so a concurrent acquisition
		// cannot install a replacement lifecycle that this shutdown then clears.
		shutdownErr := lifecycle.ShutdownWithMode(mode)
		if c.lifecycle == lifecycle {
			c.lifecycle = nil
		}
		if c.controlClient == controlClient {
			c.controlClient = nil
		}
		if c.defaultSupervisorPath == defaultSupervisorPath {
			c.defaultSupervisorPath = c.opts.SupervisorSocket
		}
		c.supervisorMu.Unlock()
		if shutdownErr != nil {
			return nil, fmt.Errorf("shutdown: %w", shutdownErr)
		}
	} else {
		c.supervisorMu.Unlock()
		if err := cl.Shutdown(mode); err != nil {
			return nil, fmt.Errorf("shutdown: %w", err)
		}
	}

	cleanedUp := []string{}
	for _, ri := range c.registry.All() {
		if ri.SupervisorID == supervisorPath {
			c.registry.Remove(ri.SupervisorID, ri.RunID)
			if _, statErr := os.Stat(ri.SentinelPath); statErr == nil {
				if rmErr := os.Remove(ri.SentinelPath); rmErr == nil {
					cleanedUp = append(cleanedUp, ri.SentinelPath)
				}
			}
			if _, statErr := os.Stat(ri.EventLogPath); statErr == nil {
				if rmErr := os.Remove(ri.EventLogPath); rmErr == nil {
					cleanedUp = append(cleanedUp, ri.EventLogPath)
				}
			}
		}
	}

	return map[string]any{
		"ok":         true,
		"cleaned_up": cleanedUp,
	}, nil
}

func (c *Core) executeKill(ctx context.Context, args killArgs) (map[string]any, error) {
	args.RunID = strings.TrimSpace(args.RunID)
	if args.RunID == "" {
		return nil, fmt.Errorf("run_id is required")
	}
	supervisorID := c.resultSupervisorID(args.RunID, args.SupervisorID)

	cl, cleanup, err := c.getClientForSupervisor(supervisorID)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	ri, err := c.lookupRun(cl, c.getSupervisorPath(supervisorID), args.RunID)
	if err != nil {
		return nil, err
	}

	runtimeID := ""
	if ri != nil && ri.RuntimeID != "" {
		runtimeID = ri.RuntimeID
	} else {
		runtimeID, err = resolveRuntimeIDFromList(cl, args.RunID)
		if err != nil {
			return nil, err
		}
	}

	if runtimeID == "" {
		return nil, fmt.Errorf("run %q resolved to no runtime_id", args.RunID)
	}

	if err := cl.Cancel(runtimeID); err != nil {
		return nil, fmt.Errorf("cancel: %w", err)
	}

	return map[string]any{
		"killed":     true,
		"run_id":     args.RunID,
		"runtime_id": runtimeID,
	}, nil
}

func (c *Core) executePrompt(ctx context.Context, args promptArgs) (map[string]any, error) {
	args.RunID = strings.TrimSpace(args.RunID)
	if args.RunID == "" {
		return nil, fmt.Errorf("run_id is required")
	}
	if strings.TrimSpace(args.Prompt) == "" {
		return nil, fmt.Errorf("prompt is required")
	}
	mode, err := control.ParsePromptMode(args.Mode)
	if err != nil {
		return nil, err
	}
	supervisorID := c.resultSupervisorID(args.RunID, args.SupervisorID)

	cl, cleanup, err := c.getClientForSupervisor(supervisorID)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	ri, err := c.lookupRun(cl, c.getSupervisorPath(supervisorID), args.RunID)
	if err != nil {
		return nil, err
	}
	runtimeID := ""
	if ri != nil && ri.RuntimeID != "" {
		runtimeID = ri.RuntimeID
	} else {
		runtimeID, err = resolveRuntimeIDFromList(cl, args.RunID)
		if err != nil {
			return nil, err
		}
	}

	if err := cl.PromptWithOptions(runtimeID, args.Prompt, control.PromptOptions{Mode: mode}); err != nil {
		return nil, fmt.Errorf("prompt: %w", err)
	}
	return map[string]any{
		"accepted":   true,
		"run_id":     args.RunID,
		"runtime_id": runtimeID,
		"mode":       string(mode),
	}, nil
}

func (c *Core) executeAnswerPermission(ctx context.Context, args permissionArgs) (map[string]any, error) {
	if err := runtime.ValidatePermissionMessage(args.Message); err != nil {
		return nil, err
	}
	supervisorID := c.resultSupervisorID(args.RunID, args.SupervisorID)

	cl, cleanup, err := c.getClientForSupervisor(supervisorID)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	ri, err := c.lookupRun(cl, c.getSupervisorPath(supervisorID), args.RunID)
	if err != nil {
		return nil, err
	}

	runtimeID := ""
	if ri != nil {
		runtimeID = ri.RuntimeID
	} else {
		runtimeID, err = resolveRuntimeIDFromList(cl, args.RunID)
		if err != nil {
			return nil, err
		}
	}

	requestID := args.RequestID
	if requestID == "" {
		statusResult, err := cl.Status(runtimeID)
		if err != nil {
			return nil, fmt.Errorf("status: %w", err)
		}
		if pending, _ := statusResult["pending_permission"].(bool); !pending {
			return nil, fmt.Errorf("no pending permission request for runtime %s; include request_id only when retrying a previously answered request", runtimeID)
		}
		perm, ok := statusResult["permission"].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("pending permission has no request details in status")
		}
		requestID, _ = perm["request_id"].(string)
		if requestID == "" {
			return nil, fmt.Errorf("pending permission missing request_id")
		}
	}

	var answerErr error
	if args.Message == "" {
		answerErr = cl.AnswerPermission(runtimeID, requestID, args.OptionID)
	} else if messageClient, ok := cl.(messagePermissionControlClient); ok {
		answerErr = messageClient.AnswerPermissionWithMessage(runtimeID, requestID, args.OptionID, args.Message)
	} else {
		answerErr = errors.New("control client does not support permission write-ins")
	}
	if answerErr != nil {
		return nil, fmt.Errorf("answer_permission: %w", answerErr)
	}

	return map[string]any{"ok": true}, nil
}

func (c *Core) executeEvents(ctx context.Context, args eventsArgs) (map[string]any, error) {
	var cl ControlClient
	ri := c.registry.LookupUnique(args.RunID)
	if ri != nil && args.SupervisorID != "" && ri.SupervisorID != args.SupervisorID {
		ri = nil
	}
	if ri == nil {
		var cleanup func()
		var err error
		cl, cleanup, err = c.getReadClientForSupervisor(args.SupervisorID)
		if err != nil {
			return nil, err
		}
		defer cleanup()
		supervisorPath := c.getSupervisorPath(args.SupervisorID)
		ri, err = c.lookupRun(cl, supervisorPath, args.RunID)
		if err != nil {
			return nil, err
		}
		if ri == nil {
			switch _, res := c.brokerPeer(ctx, cl, supervisorPath, args.RunID); res.Match {
			case messaging.MatchAmbiguous:
				return nil, router.AmbiguousName(args.RunID, res.Candidates)
			case messaging.MatchUnique:
				return nil, errBrokerPeerNoEvents
			}
			return nil, fmt.Errorf("run not found in registry")
		}
	}

	limit := args.Limit
	if limit <= 0 {
		limit = 50
	}
	events, latestSeq, oldest, err := c.readRunEvents(ctx, cl, ri, args.Types, limit, args.AfterSeq)
	if err != nil {
		return nil, err
	}
	result := map[string]any{"events": events, "latest_seq": latestSeq}
	if oldest != nil {
		result["oldest_seq"] = *oldest
	}
	return result, nil
}

func (c *Core) readRunEvents(ctx context.Context, cl ControlClient, ri *RunInfo, types []string, limit int, afterSeq *int64) ([]map[string]any, int64, *int64, error) {
	var oldest *int64
	events, latestSeq, err := readEvents(ri.EventLogPath, types, limit, afterSeq)
	if events == nil && ri.RuntimeID != "" {
		if cl == nil {
			var cleanup func()
			var dialErr error
			cl, cleanup, _, dialErr = c.acquireSupervisor(ri.SupervisorID, historyAccess)
			if dialErr != nil {
				return nil, 0, nil, dialErr
			}
			if cleanup != nil {
				defer cleanup()
			}
		}
		window := limit
		if afterSeq != nil || len(types) > 0 || window <= 0 {
			window = control.EventHistoryLimit
		}
		history, ok, historyErr := c.runHistory(ctx, cl, ri, afterSeq, window)
		if historyErr != nil {
			return nil, 0, nil, fmt.Errorf("read history: %w", historyErr)
		}
		if ok {
			page := eventPage{types: types, afterSeq: afterSeq, maxSeq: history.LatestSeq}
			for _, event := range history.Events {
				page.add(event)
			}
			events, latestSeq = page.page(limit)
			oldest = page.oldestSeq
			err = nil
		}
	}
	if err != nil {
		return nil, 0, nil, fmt.Errorf("read events: %w", err)
	}
	if events == nil {
		events = []map[string]any{}
	}
	return events, latestSeq, oldest, nil
}

func (c *Core) registerResumed(cl ControlClient, supervisorPath string, res messaging.ResumeResult) error {
	identity := resolvedSpawnIdentity{}
	var status map[string]any
	if res.RuntimeID != "" {
		if live, err := cl.Status(res.RuntimeID); err == nil {
			status = live
			applySpawnIdentity(live, &identity)
		}
	}
	info := newRunInfo(runInfoBase{
		RunID:        res.RunID,
		Label:        res.Label,
		RuntimeID:    res.RuntimeID,
		SessionID:    res.SessionID,
		SupervisorID: supervisorPath,
		SentinelPath: res.SentinelFile,
		EventLogPath: res.OnEvent,
		Identity:     identity,
	})
	if status != nil {
		info.Thinking, _ = status["thinking"].(string)
		info.Dir, _ = status["dir"].(string)
		info.AutoApprove, _ = status["auto_approve"].(bool)
	}
	if res.Label != "" && res.RuntimeID != "" {
		if holder := c.registry.LabelHolder(res.Label); holder != nil &&
			holder.SupervisorID == supervisorPath && holder.RuntimeID == res.RuntimeID &&
			holder.RunID != res.RunID {
			c.registry.UnlinkLabel(supervisorPath, res.Label)
		}
	}
	return c.registry.Store(info)
}

func (c *Core) executeWorkflow(ctx context.Context, raw json.RawMessage, call CallContext) (ToolResult, error) {
	if workflowtool.ActionOf(raw) == "cancel" && call.DefaultCancelActor != "" {
		raw = withDefaultCancelActorValue(raw, call.DefaultCancelActor)
	}
	action, err := workflowtool.Admit(raw)
	if err != nil {
		if res, ok := toolResultFromError(err); ok {
			return res, nil
		}
		return ToolResult{}, err
	}
	supervisorID := workflowtool.SupervisorIDOf(raw)
	var (
		cl      ControlClient
		cleanup func()
	)
	if workflowtool.IsReadOnly(action) {
		cl, cleanup, err = c.getReadClientForSupervisor(supervisorID)
	} else {
		cl, cleanup, err = c.getClientForSupervisor(supervisorID)
	}
	if err != nil {
		return ToolResult{}, err
	}
	defer cleanup()
	result, err := workflowtool.Execute(cl, raw, workflowtool.Options{ClampWait: c.clampWait})
	if err != nil {
		if res, ok := toolResultFromError(err); ok {
			return res, nil
		}
		return ToolResult{}, err
	}
	return ToolResult{
		Text:       result.Text(),
		Structured: result.Value,
	}, nil
}

func (c *Core) messageSurfaceFor(ctx context.Context, raw json.RawMessage, call CallContext) (messageSurface, error) {
	if call.MessageProviderFactory != nil {
		provider, supervisorPath, cleanup, err := call.MessageProviderFactory(ctx, raw)
		if err != nil {
			return messageSurface{}, err
		}
		if provider != nil {
			return messageSurface{provider: provider, supervisorPath: supervisorPath, cleanup: cleanup}, nil
		}
	}
	return c.defaultMessageSurface(ctx, raw, call)
}

func (c *Core) defaultMessageSurface(ctx context.Context, raw json.RawMessage, call CallContext) (messageSurface, error) {
	ownerClient, cleanup, resolvedPath, err := c.getClientForSupervisorWithPath(c.messageSupervisorPath(raw))
	if err != nil {
		return messageSurface{}, err
	}
	provider, err := newCoreMessageProvider(ctx, c, ownerClient, resolvedPath, call.Surface)
	if err != nil {
		cleanup()
		return messageSurface{}, err
	}
	return messageSurface{provider: provider, supervisorPath: resolvedPath, cleanup: cleanup}, nil
}

func (c *Core) executeMessage(ctx context.Context, raw json.RawMessage, call CallContext) (ToolResult, error) {
	surface, err := c.messageSurfaceFor(ctx, raw, call)
	if err != nil {
		if res, ok := toolResultFromError(err); ok {
			return res, nil
		}
		return ToolResult{}, err
	}
	defer surface.close()
	rt, err := router.NewRouter(surface.provider)
	if err != nil {
		return ToolResult{}, err
	}
	result, err := rt.Execute(ctx, raw)
	if err != nil {
		if res, ok := toolResultFromError(err); ok {
			return res, nil
		}
		return ToolResult{}, err
	}
	c.rememberMessageSupervisor(result.MessageID, surface.supervisorPath)
	return ToolResult{
		Text:       result.Text,
		Structured: result.Output(),
	}, nil
}

func (c *Core) executePeers(ctx context.Context, raw json.RawMessage, call CallContext) (ToolResult, error) {
	surface, err := c.messageSurfaceFor(ctx, raw, call)
	if err != nil {
		if res, ok := toolResultFromError(err); ok {
			return res, nil
		}
		return ToolResult{}, err
	}
	defer surface.close()
	result, err := router.ExecutePeers(ctx, surface.provider, raw)
	if err != nil {
		if res, ok := toolResultFromError(err); ok {
			return res, nil
		}
		return ToolResult{}, err
	}
	return ToolResult{
		Text:       router.PeersContent(result),
		Structured: router.PeersDetails(result),
	}, nil
}

func (c *Core) executeGroup(ctx context.Context, raw json.RawMessage, call CallContext) (ToolResult, error) {
	var provider messaging.GroupProvider
	if call.GroupProviderOverride != nil {
		provider = call.GroupProviderOverride
	} else {
		surface, err := c.messageSurfaceFor(ctx, raw, call)
		if err != nil {
			if res, ok := toolResultFromError(err); ok {
				return res, nil
			}
			return ToolResult{}, err
		}
		defer surface.close()
		groupProvider, ok := surface.provider.(messaging.GroupProvider)
		if !ok {
			return toolResultFromErrorResult(&router.ToolError{Code: "refused", Message: "Group calls require a bound broker peer."}), nil
		}
		provider = groupProvider
	}
	result, err := router.ExecuteGroup(ctx, provider, raw)
	if err != nil {
		if res, ok := toolResultFromError(err); ok {
			return res, nil
		}
		return ToolResult{}, err
	}
	return ToolResult{
		Text:       router.GroupContent(result),
		Structured: router.GroupDetails(result),
	}, nil
}

func toolResultFromErrorResult(err error) ToolResult {
	if res, ok := toolResultFromError(err); ok {
		return res
	}
	return ToolResult{Text: err.Error(), IsError: true}
}

// Wait helpers.

func (c *Core) waitForRun(ctx context.Context, cl ControlClient, supervisorPath, runID string, condition waitCondition, deadline time.Time) (map[string]any, bool, error) {
	if !condition.valid() {
		return nil, false, fmt.Errorf("invalid wait condition: %q", condition)
	}

	var initialPhase string
	firstSnapshot := true
	for {
		status, err := c.queryRunStatus(cl, supervisorPath, runID)
		if err != nil {
			return nil, false, err
		}
		if firstSnapshot {
			initialPhase, _ = status["phase"].(string)
			firstSnapshot = false
		}
		if waitConditionSatisfied(condition, status, initialPhase) {
			return status, false, nil
		}

		if !deadline.IsZero() {
			remaining := deadline.Sub(c.clock())
			if remaining <= 0 {
				return status, true, nil
			}
			if remaining < waitCadence {
				if err := c.waitSleep(ctx, remaining); err != nil {
					return nil, false, err
				}
				continue
			}
		}

		if err := c.waitSleep(ctx, waitCadence); err != nil {
			return nil, false, err
		}
	}
}

func (c *Core) waitSleep(ctx context.Context, delay time.Duration) error {
	if c.sleep != nil {
		return c.sleep(ctx, delay)
	}
	return sleepWithContext(ctx, delay)
}

// Supervisor acquisition.

func (c *Core) persistentControlClientForTest() ControlClient {
	c.supervisorMu.Lock()
	defer c.supervisorMu.Unlock()
	return c.controlClient
}

func (c *Core) getClientForSupervisor(supervisorID string) (ControlClient, func(), error) {
	cl, cleanup, _, err := c.acquireSupervisor(supervisorID, ownerAccess)
	return cl, orNoopCleanup(cleanup), err
}

func (c *Core) getReadClientForSupervisor(supervisorID string) (ControlClient, func(), error) {
	cl, cleanup, _, err := c.acquireSupervisor(supervisorID, readAccess)
	return cl, orNoopCleanup(cleanup), err
}

func (c *Core) getClientForSupervisorWithPath(supervisorID string) (ControlClient, func(), string, error) {
	cl, cleanup, path, err := c.acquireSupervisor(supervisorID, ownerAccess)
	return cl, orNoopCleanup(cleanup), path, err
}

func orNoopCleanup(cleanup func()) func() {
	if cleanup == nil {
		return func() {}
	}
	return cleanup
}

func (c *Core) acquireSupervisor(supervisorID string, access supervisorAccess) (ControlClient, func(), string, error) {
	dial := dialSupervisorClient
	if access == ownerAccess {
		dial = attachSupervisorClient
	}
	beforeSupervisorLock()
	c.supervisorMu.Lock()
	if c.closed {
		c.supervisorMu.Unlock()
		return nil, nil, "", fmt.Errorf("control client not available")
	}
	isDefault := supervisorID == "" || supervisorID == c.defaultSupervisorPath

	if !isDefault {
		c.supervisorMu.Unlock()
		if err := validateSupervisorSocketPath(supervisorID); err != nil {
			return nil, nil, "", err
		}
		cl, err := dial(supervisorID)
		if err != nil {
			return nil, nil, "", fmt.Errorf("dial supervisor socket %s: %w", supervisorID, err)
		}
		return cl, func() { cl.Close() }, supervisorID, nil
	}
	defer c.supervisorMu.Unlock()

	if c.opts.SupervisorSocket != "" {
		if c.controlClient == nil || c.controlClient.Closed() {
			cl, err := dial(c.opts.SupervisorSocket)
			if err != nil {
				c.controlClient = nil
				return nil, nil, "", fmt.Errorf("supervisor unavailable at %s: %w", c.opts.SupervisorSocket, err)
			}
			if access != ownerAccess {
				return cl, func() { cl.Close() }, c.defaultSupervisorPath, nil
			}
			c.controlClient = cl
		}
		return c.controlClient, nil, c.defaultSupervisorPath, nil
	}

	if c.controlClient == nil || c.controlClient.Closed() {
		if access == historyAccess {
			return nil, func() {}, "", nil
		}
		if c.opts.NoAutostart {
			return nil, nil, "", fmt.Errorf("no supervisor running: autostart disabled")
		}
		lc, err := startSupervisorFunc(c.opts.ControlSocket, c.opts.IdleTimeout, c.opts.MCPLaunchWrapperPolicyPath)
		if err != nil {
			return nil, nil, "", fmt.Errorf("autostart supervisor: %w", err)
		}
		ownerClient, ok := lc.Client.(ControlClient)
		if !ok {
			_ = lc.Close()
			return nil, nil, "", fmt.Errorf("autostart supervisor: the launcher's connection does not serve the MCP control surface")
		}
		c.lifecycle = lc
		c.controlClient = ownerClient
		c.defaultSupervisorPath = lc.SocketPath
	}
	return c.controlClient, nil, c.defaultSupervisorPath, nil
}

// SupervisorPath resolves supervisorID to the control socket path this Core
// uses for it, falling back to the configured default supervisor.
func (c *Core) SupervisorPath(supervisorID string) string {
	return c.getSupervisorPath(supervisorID)
}

func (c *Core) getSupervisorPath(supervisorID string) string {
	if supervisorID != "" {
		return supervisorID
	}
	c.supervisorMu.Lock()
	defer c.supervisorMu.Unlock()
	return c.defaultSupervisorPath
}

// Message supervisor bindings.

const maxMessageSupervisorBindings = 256

func (c *Core) rememberMessageSupervisor(messageID, supervisorPath string) {
	if messageID == "" || supervisorPath == "" {
		return
	}
	c.messageSupervisorMu.Lock()
	defer c.messageSupervisorMu.Unlock()
	if c.messageSupervisors == nil {
		c.messageSupervisors = make(map[string]string, maxMessageSupervisorBindings)
	}
	if _, bound := c.messageSupervisors[messageID]; !bound {
		for len(c.messageSupervisorOrder) >= maxMessageSupervisorBindings {
			oldest := c.messageSupervisorOrder[0]
			c.messageSupervisorOrder = c.messageSupervisorOrder[1:]
			delete(c.messageSupervisors, oldest)
		}
		c.messageSupervisorOrder = append(c.messageSupervisorOrder, messageID)
	}
	c.messageSupervisors[messageID] = supervisorPath
}

func (c *Core) messageSupervisorForMessageID(messageID string) string {
	if messageID == "" {
		return ""
	}
	c.messageSupervisorMu.Lock()
	defer c.messageSupervisorMu.Unlock()
	return c.messageSupervisors[messageID]
}

func (c *Core) messageSupervisorPath(raw json.RawMessage) string {
	for _, key := range router.SupervisorKeys(raw) {
		if router.IsReservedTarget(key) {
			continue
		}
		if supervisorID := c.supervisorForPeerKey(key); supervisorID != "" {
			return supervisorID
		}
	}
	var withdraw struct {
		MessageID string `json:"message_id"`
	}
	_ = json.Unmarshal(raw, &withdraw)
	return c.messageSupervisorForMessageID(withdraw.MessageID)
}

func (c *Core) supervisorForRunKey(key string) string {
	if info := c.registry.LookupUnique(key); info != nil {
		return info.SupervisorID
	}
	return ""
}

func (c *Core) supervisorForPeerKey(key string) string {
	if supervisorID := c.supervisorForRunKey(key); supervisorID != "" {
		return supervisorID
	}
	if info := c.registry.LookupRuntimeUnique(key); info != nil {
		return info.SupervisorID
	}
	return ""
}

// brokerPeer finds key in the broker's peer listing.
func (c *Core) brokerPeer(ctx context.Context, cl ControlClient, supervisorPath, key string) (messaging.PeerRecord, messaging.Resolution) {
	none := messaging.Resolution{Match: messaging.MatchNone}
	provider, err := newCoreMessageProvider(ctx, c, cl, supervisorPath, messaging.SurfaceMCP)
	if err != nil {
		return messaging.PeerRecord{}, none
	}
	defer func() { _ = provider.Close() }()
	peers, err := provider.listedPeers(ctx, key)
	if err != nil {
		return messaging.PeerRecord{}, none
	}
	res := matchListedPeer(peers, key)
	switch res.Match {
	case messaging.MatchAmbiguous:
		return messaging.PeerRecord{}, res
	case messaging.MatchUnique:
		for _, peer := range peers {
			if peer.RunID == res.RunID {
				return peer, res
			}
		}
	}
	return messaging.PeerRecord{}, none
}
