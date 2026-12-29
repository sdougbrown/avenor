package mcpserver

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/sdougbrown/avenor/client"
	"github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/diagnote"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/router"
	"github.com/sdougbrown/avenor/internal/runstate"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/workflowtool"
)

type ControlClient interface {
	Status(runtimeID string) (map[string]any, error)
	List() ([]map[string]any, error)
	Spawn(params map[string]any) (map[string]any, error)
	SpawnMCP(params map[string]any) (map[string]any, error)
	Shutdown(mode string) error
	Cancel(runtimeID string) error
	Close() error
	Closed() bool
	PromptWithOptions(runtimeID, text string, opts control.PromptOptions) error
	AnswerPermission(runtimeID, requestID, optionID string) error
	WorkflowStatus(workflowID string) (map[string]any, error)
	WorkflowWait(workflowID string, timeout time.Duration) (map[string]any, error)
	WorkflowInspect(workflowID string) (map[string]any, error)
	WorkflowEvents(workflowID string, afterSeq int64, limit int) (map[string]any, error)
	WorkflowComplete(workflowID string, fields map[string]any) (map[string]any, error)
	WorkflowGate(workflowID string, fields map[string]any) (map[string]any, error)
	WorkflowCancel(workflowID, actor, reason string) (map[string]any, error)
	WorkflowControllerStatus(controllerID string) (map[string]any, error)
	WorkflowControllerList() (map[string]any, error)
	WorkflowReady(controllerID string, limit int) (map[string]any, error)

	MessageSendContext(ctx context.Context, req messaging.SendRequest) (messaging.SendResult, error)
	MessageWaitContext(ctx context.Context, req messaging.WaitRequest) (messaging.WaitResult, error)
	MessageReplyContext(ctx context.Context, req messaging.ReplyRequest) (messaging.SendResult, error)
	MessageWithdrawContext(ctx context.Context, req messaging.WithdrawRequest) (messaging.WithdrawResult, error)
	MessageReceiveContext(ctx context.Context, req messaging.ReceiveRequest) (messaging.ReceiveResult, error)
	MessagePeersContext(ctx context.Context, req messaging.PeersRequest) (messaging.PeersResult, error)
	MessagePreflightContext(ctx context.Context) (messaging.PreflightResult, error)
	ResumeContext(ctx context.Context, req messaging.ResumeRequest) (messaging.ResumeResult, error)
	SessionRenameContext(ctx context.Context, sessionID, name string) (messaging.RenameResult, error)
	SessionWorkingOnContext(ctx context.Context, sessionID, workingOn string) (messaging.WorkingOnResult, error)
	SessionLastContext(ctx context.Context, runtimeID string) (messaging.PeerLast, error)
	SessionLastTurnContext(ctx context.Context, runtimeID, expectedSentinel string) (messaging.PeerLast, error)
}

type messagePermissionControlClient interface {
	AnswerPermissionWithMessage(runtimeID, requestID, optionID, message string) error
}

type Options struct {
	Transport        string
	ControlSocket    string
	SupervisorSocket string
	NoAutostart      bool
	IdleTimeout      time.Duration
	Addr             string
	AuthToken        string
	MaxWait          time.Duration
	AllowedHosts     []string
	ControlClient    ControlClient

	// Stderr is the writer unrecognized-status diagnostics are reported to.
	// Nil means os.Stderr. Tests inject a buffer to capture output.
	Stderr io.Writer

	// MCPLaunchWrapperPolicyPath is forwarded to a supervisor this server
	// autostarts, giving that supervisor its MCP launch wrapper allowlist.
	// Attaching to an already-running supervisor never changes its policy:
	// the path is ignored on attach.
	MCPLaunchWrapperPolicyPath string

	// BindHost and BindSession declare the native host conversation this
	// server was launched for, so that conversation's bound run is the
	// children's broker parent. They come from the launch, never from a tool
	// argument, and both are required together. Empty declares no
	// conversation: the server spawns children exactly as it always has.
	BindHost    string
	BindSession string
	// BindHandoff is the optional inherited private pipe the declared
	// conversation's messaging credentials are written to, as one JSON line
	// followed by EOF. A launch that omits it binds the conversation and keeps
	// the identity in memory, handing the credentials to nobody. When present,
	// the server owns the pipe: the handoff closes it, and its write must be
	// deadline-bounded — a launch whose host stops reading fails rather than
	// waits. The credentials appear on that pipe or in that memory alone: never
	// in a log, argv, file, MCP tool result or child environment.
	BindHandoff io.WriteCloser
}

type Server struct {
	*Core

	// opts and registry stay direct fields for MCP-only configuration and the
	// existing in-package test literals. In production registry aliases
	// Core.registry (one RunRegistry object); Core owns all shared state.
	opts     Options
	registry *RunRegistry

	mcpServer *mcp.Server
	// hostBind is the trusted host conversation this server was launched for,
	// nil when the launch declared none, together with the identity its one
	// bind resolved to.
	hostBind *hostBind
	// inbox is the bound conversation's broker inbox, nil unless a conversation
	// was bound: an unbound server has no run to consume from, so it serves no
	// inbox resource and starts no worker.
	inbox *mcpInbox
	// unboundNoteGate deduplicates the note about a spawn this server cannot
	// give a parent route, so a spawn loop aimed at another supervisor cannot
	// flood stderr.
	unboundNoteGate diagnote.Gate
	toolNames       []string
	coreInitMu      sync.Mutex
}

type statusArgs struct {
	RunID        string `json:"run_id,omitempty" jsonschema:"optional run ID or label to query"`
	View         string `json:"view,omitempty" jsonschema:"optional response detail: lifecycle or full"`
	WaitFor      string `json:"wait_for,omitempty" jsonschema:"optional wait condition: terminal, phase_change, turn_complete, or permission"`
	Timeout      string `json:"timeout,omitempty" jsonschema:"optional maximum wait time, such as 30s, 5m, or 1h"`
	SupervisorID string `json:"supervisor_id,omitempty" jsonschema:"optional supervisor socket path"`
}

type resultArgs struct {
	RunID        string `json:"run_id" jsonschema:"required run ID or label"`
	Wait         *bool  `json:"wait,omitempty" jsonschema:"optional wait for a terminal result (default true)"`
	Timeout      string `json:"timeout,omitempty" jsonschema:"optional maximum time to wait (for example 30s or 5m)"`
	SupervisorID string `json:"supervisor_id,omitempty" jsonschema:"optional supervisor socket path"`
}

type spawnArgs struct {
	Agent          string   `json:"agent,omitempty"`
	Dir            string   `json:"dir"`
	Prompt         string   `json:"prompt,omitempty"`
	PromptFile     string   `json:"prompt_file,omitempty"`
	Label          string   `json:"label,omitempty"`
	Timeout        string   `json:"timeout,omitempty"`
	Model          string   `json:"model,omitempty"`
	Thinking       string   `json:"thinking,omitempty"`
	Backend        string   `json:"backend,omitempty"`
	RosterFile     string   `json:"roster_file,omitempty"`
	RosterEntry    string   `json:"roster_entry,omitempty"`
	ServerURL      string   `json:"server_url,omitempty"`
	SupervisorID   string   `json:"supervisor_id,omitempty"`
	IdempotencyKey string   `json:"idempotency_key,omitempty"`
	LaunchWrapper  []string `json:"launch_wrapper,omitempty"`
	AutoApprove    bool     `json:"auto_approve,omitempty"`
	PersistSession *bool    `json:"persist_sessions,omitempty"`
	Messaging      *bool    `json:"messaging,omitempty"`
	Delegation     *bool    `json:"delegation,omitempty"`
	Park           *bool    `json:"park,omitempty"`
}

// UnmarshalJSON makes the Go MCP spawn tool a strict raw boundary: unknown
// keys — including misspelled or deferred selector keys such as "rosterFile"
// or "system" — are refused instead of silently ignored. Declared provider
// options (thinking, server_url, timeout, ...) remain covered by the struct
// tags and are unaffected.
func (a *spawnArgs) UnmarshalJSON(data []byte) error {
	type alias spawnArgs
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var out alias
	if err := dec.Decode(&out); err != nil {
		return err
	}
	*a = spawnArgs(out)
	return nil
}

type shutdownArgs struct {
	SupervisorID string `json:"supervisor_id,omitempty" jsonschema:"optional supervisor socket path"`
	Force        bool   `json:"force,omitempty" jsonschema:"optional force kill instead of graceful shutdown"`
}

type killArgs struct {
	RunID        string `json:"run_id" jsonschema:"required run ID or label"`
	SupervisorID string `json:"supervisor_id,omitempty" jsonschema:"optional supervisor socket path"`
}

type promptArgs struct {
	RunID        string `json:"run_id" jsonschema:"required run ID or label"`
	Prompt       string `json:"prompt" jsonschema:"required prompt text to send"`
	Mode         string `json:"mode,omitempty" jsonschema:"optional delivery mode: steer, follow-up (default), or interrupt"`
	SupervisorID string `json:"supervisor_id,omitempty" jsonschema:"optional supervisor socket path"`
}

type permissionArgs struct {
	RunID        string `json:"run_id" jsonschema:"required run ID or label"`
	OptionID     string `json:"option_id" jsonschema:"required option ID to select"`
	RequestID    string `json:"request_id,omitempty" jsonschema:"optional request ID (auto-detected if omitted)"`
	SupervisorID string `json:"supervisor_id,omitempty" jsonschema:"optional supervisor socket path"`
	Message      string `json:"message,omitempty" jsonschema:"optional write-in response text"`
}

func (p *permissionArgs) UnmarshalJSON(data []byte) error {
	var wire struct {
		RunID        string          `json:"run_id"`
		OptionID     string          `json:"option_id"`
		RequestID    string          `json:"request_id"`
		SupervisorID string          `json:"supervisor_id"`
		Message      json.RawMessage `json:"message"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	message, err := runtime.DecodePermissionMessageJSON(wire.Message)
	if err != nil {
		return err
	}
	p.RunID, p.OptionID, p.Message = wire.RunID, wire.OptionID, message
	p.RequestID, p.SupervisorID = wire.RequestID, wire.SupervisorID
	return nil
}

type eventsArgs struct {
	RunID        string   `json:"run_id" jsonschema:"required run ID or label"`
	Types        []string `json:"types,omitempty" jsonschema:"optional event types to filter by"`
	Limit        int      `json:"limit,omitempty" jsonschema:"optional max events to return (default 50)"`
	AfterSeq     *int64   `json:"after_seq,omitempty" jsonschema:"optional sequence cursor: return only events with seq > after_seq, oldest-first. On bounded history oldest_seq gives the first available sequence after the cursor before type filtering"`
	SupervisorID string   `json:"supervisor_id,omitempty" jsonschema:"optional supervisor socket path"`
}

// stderrOr resolves the server's diagnostic writer: the configured writer
// when set, else the process stderr.
func stderrOr(w io.Writer) io.Writer {
	if w != nil {
		return w
	}
	return os.Stderr
}

func NewServer(opts Options) (*Server, error) {
	if opts.Transport == "" {
		return nil, fmt.Errorf("transport is required")
	}
	if opts.Transport != "stdio" && opts.Transport != "http" {
		return nil, fmt.Errorf("unsupported transport: %s", opts.Transport)
	}
	if opts.Transport == "http" && strings.TrimSpace(opts.AuthToken) == "" {
		return nil, fmt.Errorf("--transport http requires MCP_AUTH_TOKEN, --auth-token, or --auth-token-file")
	}
	if opts.NoAutostart && opts.SupervisorSocket == "" && opts.ControlClient == nil {
		return nil, fmt.Errorf("--no-autostart requires --supervisor-socket")
	}
	hostBind, err := newHostBind(opts.Transport, opts.BindHost, opts.BindSession, opts.BindHandoff)
	if err != nil {
		return nil, err
	}

	// Only a bound conversation has a run to consume from, so an unbound server
	// holds no inbox, serves no resource and starts no worker. Constructing one
	// touches nothing outside this process, which keeps NewServer free of I/O.
	var inbox *mcpInbox
	if hostBind != nil {
		inbox = newMCPInbox()
	}

	core, err := NewCore(coreOptionsFromOptions(opts))
	if err != nil {
		return nil, err
	}
	s := &Server{
		Core:     core,
		opts:     opts,
		registry: core.registry,
		hostBind: hostBind,
		inbox:    inbox,
		toolNames: []string{
			"status",
			"result",
			"spawn",
			"shutdown",
			"prompt",
			"answer_permission",
			"message",
			"peers",
			"group",
			"events",
			"kill",
			"workflow",
		},
	}

	// Explicit sockets keep their socket path for lazy acquisition: the first
	// default-supervisor tool call dials, and redials after a dead connection.
	// The default autostart path is intentionally acquired by the first tool
	// call so constructing an MCP server does not race other constructors.
	if opts.SupervisorSocket != "" {
		s.defaultSupervisorPath = opts.SupervisorSocket
	}

	// The inbox resource is the one feature a bound conversation adds to the
	// protocol surface. A session subscribes through whichever style its protocol
	// version speaks, so both handlers are required together and neither exists
	// without a conversation to serve.
	var serverOpts *mcp.ServerOptions
	if inbox != nil {
		serverOpts = &mcp.ServerOptions{
			SubscribeHandler:   s.handleResourceSubscribe,
			UnsubscribeHandler: s.handleResourceUnsubscribe,
		}
	}
	mcpServer := mcp.NewServer(&mcp.Implementation{
		Name:    "avenor",
		Version: "dev",
	}, serverOpts)
	s.mcpServer = mcpServer
	if inbox != nil {
		mcpServer.AddResource(&mcp.Resource{
			URI:         InboxResourceURI,
			Name:        "inbox",
			Description: "Incoming Avenor broker messages for the bound conversation. Reading drains queued messages in arrival order.",
			MIMEType:    InboxMIMEType,
		}, s.handleReadInbox)
	}

	mcp.AddTool(mcpServer, &mcp.Tool{
		Name:        "status",
		Description: "Get lifecycle status of avenor runs; optionally wait for terminal, phase_change, turn_complete, or permission. Without run_id, returns an object with runs (array of status objects) and count. An explicit timeout is honored within one status poll. Without one, the wait budget bounds the wait. A broker peer with no runtime answers with its identity and broker status only, and cannot be waited on. A label shared by several peers answers with the matching run ids.",
	}, s.handleAvenorStatus)

	mcp.AddTool(mcpServer, &mcp.Tool{
		Name:        "result",
		Description: "Wait for a run to finish and return its complete final output. An explicit timeout is honored within one status poll. Without one, the wait budget bounds the wait. When the response carries wait_clamped, the budget supplied the bound. wait_hint names the wait to run instead: the shell-side avenor await on stdio, another result call with an explicit timeout on HTTP.",
	}, s.handleAvenorResult)

	mcpServer.AddTool(&mcp.Tool{
		Name:        "spawn",
		Description: "Spawn a new avenor run. Identity comes from one of two modes. In direct mode pass any of agent, model, and backend, and omitted values use runtime defaults. In roster mode pass roster_file with roster_entry, which names all three and rejects them as arguments. On a stdio server the response includes await_command: a ready-to-run avenor await shell command for waiting on the new run. An HTTP server returns only wait_hint, guiding a backgrounded result call.",
		InputSchema: publishedSpawnInputSchema(),
	}, s.handleAvenorSpawnRaw)

	mcp.AddTool(mcpServer, &mcp.Tool{
		Name:        "shutdown",
		Description: "Shutdown the avenor supervisor and clean up run artifacts",
	}, s.handleAvenorShutdown)

	mcp.AddTool(mcpServer, &mcp.Tool{
		Name:        "kill",
		Description: "Terminate a single run without shutting down the supervisor. Other runs and the supervisor itself keep running.",
	}, s.handleAvenorKill)

	mcp.AddTool(mcpServer, &mcp.Tool{
		Name:        "prompt",
		Description: "Send a prompt to a run. mode selects delivery: steer injects into the active turn before its next model call (starting the next turn when idle); follow-up (default) queues it for the next turn after the current one ends; interrupt stops the current turn and runs this prompt next.",
	}, s.handleAvenorPrompt)

	mcp.AddTool(mcpServer, &mcp.Tool{
		Name:        "answer_permission",
		Description: "Answer a pending permission request for a run",
	}, s.handleAvenorAnswerPermission)

	mcp.AddTool(mcpServer, &mcp.Tool{
		Name:        "events",
		Description: "Read recent events from a run's event log. A broker peer has no event log: use peers action last. A label shared by several peers answers with the matching run ids.",
	}, s.handleAvenorEvents)

	// The merged tools publish the flat object schema compiled from the shared
	// contract's per-action union, and register through the raw-arguments
	// handler: admission belongs to the router on every surface, so the SDK's own
	// schema validation must not answer first with an error shape the other
	// surfaces never produce.
	mcpServer.AddTool(&mcp.Tool{
		Name:        "message",
		Description: "Tell, ask, reply to, resume or withdraw a message between agent runs; control replies are not available on this surface. The call is bound to the supervisor this server knows the addressed run on, so a run on a non-default supervisor is addressable only once this server has registered it: call status with that supervisor_id first, for example after an MCP restart.",
		InputSchema: messaging.MessageInputFlatSchema(),
	}, s.handleAvenorMessage)

	mcpServer.AddTool(&mcp.Tool{
		Name:        "peers",
		Description: "List connected agent sessions, rename a run's display name, read a peer's last agent message, publish this session's working-on blurb, or search peers by keyword. A peer on a non-default supervisor is addressable only once this server has registered a run there (call status with that supervisor_id).",
		InputSchema: messaging.PeersInputFlatSchema(),
	}, s.handleAvenorPeers)
	mcpServer.AddTool(&mcp.Tool{Name: "group", Description: "List, join, leave, post to, read, update or close a group as the bound peer.", InputSchema: messaging.GroupInputFlatSchema()}, s.handleAvenorGroup)

	// The merged workflow tool publishes the flat object schema compiled from
	// the shared contract's per-action union and registers through the
	// raw-arguments handler: admission belongs to the router, so the SDK's own
	// schema validation must not answer first with an error shape the other
	// surfaces never produce.
	mcpServer.AddTool(&mcp.Tool{
		Name:        "workflow",
		Description: "Drive a durable workflow instance: read its status, detail, events or wait for it; report controller readiness or status; or record a gate decision, complete a handoff activation, or cancel the instance. Read-only actions need no permission; gate, complete and cancel keep their authority checks.",
		InputSchema: workflowtool.InputFlatSchema(),
	}, s.handleAvenorWorkflow)

	return s, nil
}

func coreOptionsFromOptions(opts Options) CoreOptions {
	return CoreOptions{
		ControlSocket:              opts.ControlSocket,
		SupervisorSocket:           opts.SupervisorSocket,
		NoAutostart:                opts.NoAutostart,
		IdleTimeout:                opts.IdleTimeout,
		MaxWait:                    opts.MaxWait,
		ControlClient:              opts.ControlClient,
		Stderr:                     opts.Stderr,
		MCPLaunchWrapperPolicyPath: opts.MCPLaunchWrapperPolicyPath,
		TransportMode:              opts.Transport,
	}
}

// coreForCall returns the Core this Server delegates to. Production servers
// get one from NewServer; package tests that build a literal Server with only
// opts/registry get a Core over those same fields.
func (s *Server) coreForCall() *Core {
	if s.Core != nil {
		return s.Core
	}
	s.coreInitMu.Lock()
	defer s.coreInitMu.Unlock()
	if s.Core != nil {
		return s.Core
	}
	core := newCore(coreOptionsFromOptions(s.opts))
	if s.registry != nil {
		core.registry = s.registry
	} else {
		s.registry = core.registry
	}
	s.Core = core
	return core
}

func (s *Server) callContext() CallContext {
	return CallContext{
		Surface:            messaging.SurfaceMCP,
		DefaultCancelActor: "mcp",
	}
}

func (s *Server) Close() error {
	// The inbox worker outlives no server: stop it before the connections it was
	// launched beside go away. It runs outside supervisorMu so a subscription
	// handler never waits on a mutex Close holds.
	s.stopInbox(true)

	var handoffErr error
	if s.hostBind != nil {
		handoffErr = s.hostBind.closeHandoff()
	}
	var closeErr error
	if s.Core != nil {
		closeErr = s.Core.Close()
	}
	if handoffErr != nil {
		return errors.Join(handoffErr, closeErr)
	}
	return closeErr
}

func (s *Server) clampWait(requested time.Duration) (time.Duration, bool) {
	return s.coreForCall().clampWait(requested)
}

func (s *Server) handleAvenorStatus(ctx context.Context, req *mcp.CallToolRequest, args statusArgs) (*mcp.CallToolResult, statusToolOutput, error) {
	out, err := s.coreForCall().executeStatus(ctx, args)
	if err != nil {
		return nil, statusToolOutput{}, err
	}
	return nil, out, nil
}

func (s *Server) handleAvenorResult(ctx context.Context, req *mcp.CallToolRequest, args resultArgs) (*mcp.CallToolResult, any, error) {
	out, err := s.coreForCall().executeResult(ctx, args)
	if err != nil {
		return nil, nil, err
	}
	return nil, out, nil
}

func (s *Server) handleAvenorSpawnRaw(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	raw, binding, err := splitPeerFile(toolArguments(req))
	if err != nil {
		return toolErrorResult(&router.ToolError{Code: "invalid_request", Message: err.Error(), Facts: map[string]string{}})
	}
	if err := validateSpawnInput(raw); err != nil {
		return toolErrorResult(&router.ToolError{Code: "invalid_request", Message: err.Error(), Facts: map[string]string{}})
	}
	var args spawnArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return toolErrorResult(&router.ToolError{Code: "invalid_request", Message: err.Error(), Facts: map[string]string{}})
	}
	res, out, err := s.handleAvenorSpawnWithBinding(ctx, req, args, binding)
	if err != nil {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: err.Error()}},
			IsError: true,
		}, nil
	}
	if res != nil {
		return res, nil
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	return &mcp.CallToolResult{
		Content:           []mcp.Content{&mcp.TextContent{Text: string(encoded)}},
		StructuredContent: out,
	}, nil
}

func (s *Server) handleAvenorSpawn(ctx context.Context, req *mcp.CallToolRequest, args spawnArgs) (*mcp.CallToolResult, any, error) {
	return s.handleAvenorSpawnWithBinding(ctx, req, args, peerBinding{})
}

func (s *Server) handleAvenorSpawnWithBinding(ctx context.Context, req *mcp.CallToolRequest, args spawnArgs, binding peerBinding) (*mcp.CallToolResult, any, error) {
	call := s.callContext()
	if s.hostBind != nil {
		boundPath, boundRun := s.hostBind.identity()
		if boundRun != "" {
			call.ParentRunID = boundRun
			call.ParentSupervisorPath = boundPath
			call.onUnboundParent = func(supervisorPath string) {
				s.reportUnboundParent("spawn targets supervisor %s, but the conversation's parent run %s lives on %s, so the child starts without a parent route", supervisorPath, boundRun, boundPath)
			}
		}
	}
	out, err := s.coreForCall().executeSpawn(ctx, args, binding, call)
	if err != nil {
		return nil, nil, err
	}
	return nil, out, nil
}

func (s *Server) handleAvenorShutdown(ctx context.Context, req *mcp.CallToolRequest, args shutdownArgs) (*mcp.CallToolResult, any, error) {
	out, err := s.coreForCall().executeShutdown(ctx, args)
	if err != nil {
		return nil, nil, err
	}
	return nil, out, nil
}

func (s *Server) handleAvenorKill(ctx context.Context, req *mcp.CallToolRequest, args killArgs) (*mcp.CallToolResult, any, error) {
	out, err := s.coreForCall().executeKill(ctx, args)
	if err != nil {
		return nil, nil, err
	}
	return nil, out, nil
}

func (s *Server) handleAvenorPrompt(ctx context.Context, req *mcp.CallToolRequest, args promptArgs) (*mcp.CallToolResult, any, error) {
	out, err := s.coreForCall().executePrompt(ctx, args)
	if err != nil {
		return nil, nil, err
	}
	return nil, out, nil
}

func (s *Server) handleAvenorAnswerPermission(ctx context.Context, req *mcp.CallToolRequest, args permissionArgs) (*mcp.CallToolResult, any, error) {
	out, err := s.coreForCall().executeAnswerPermission(ctx, args)
	if err != nil {
		return nil, nil, err
	}
	return nil, out, nil
}

func (s *Server) handleAvenorEvents(ctx context.Context, req *mcp.CallToolRequest, args eventsArgs) (*mcp.CallToolResult, any, error) {
	out, err := s.coreForCall().executeEvents(ctx, args)
	if err != nil {
		return nil, nil, err
	}
	return nil, out, nil
}

func (s *Server) handleAvenorWorkflow(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	res, err := s.coreForCall().executeWorkflow(ctx, toolArguments(req), s.callContext())
	if err != nil {
		return nil, err
	}
	return toolResultToCallResult(res), nil
}

func toolResultToCallResult(res ToolResult) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		Content:           []mcp.Content{&mcp.TextContent{Text: res.Text}},
		StructuredContent: res.Structured,
		IsError:           res.IsError,
	}
}

// Server forwarding methods keep the MCP handler surface and in-package tests
// on the same Core-owned state.

func (s *Server) lookupRun(cl ControlClient, supervisorPath, key string) (*RunInfo, error) {
	return s.coreForCall().lookupRun(cl, supervisorPath, key)
}

func (s *Server) lookupRunByPublicID(cl ControlClient, supervisorPath, runID string) (*RunInfo, error) {
	return s.coreForCall().lookupRunByPublicID(cl, supervisorPath, runID)
}

func (s *Server) checkLabelAvailable(cl ControlClient, supervisorPath, label string) error {
	return s.coreForCall().checkLabelAvailable(cl, supervisorPath, label)
}

func (s *Server) runInfoFromListEntry(entry map[string]any, supervisorPath string) (*RunInfo, error) {
	return s.coreForCall().runInfoFromListEntry(entry, supervisorPath)
}

func (s *Server) queryRunStatus(cl ControlClient, supervisorPath, runID string) (map[string]any, error) {
	return s.coreForCall().queryRunStatus(cl, supervisorPath, runID)
}

func (s *Server) recoverFinalOutput(supervisorPath, runID string) (string, bool) {
	return s.coreForCall().recoverFinalOutput(supervisorPath, runID)
}

func (s *Server) resultSupervisorID(runID, requestedSupervisorID string) string {
	return s.coreForCall().resultSupervisorID(runID, requestedSupervisorID)
}

func (s *Server) retrieveFinalOutput(cl ControlClient, supervisorPath, runID string, status map[string]any) {
	s.coreForCall().retrieveFinalOutput(cl, supervisorPath, runID, status)
}

func (s *Server) registerResumed(cl ControlClient, supervisorPath string, res messaging.ResumeResult) error {
	return s.coreForCall().registerResumed(cl, supervisorPath, res)
}

func (s *Server) runHistory(ctx context.Context, cl ControlClient, ri *RunInfo, after *int64, limit int) (client.HistoryResult, bool, error) {
	return s.coreForCall().runHistory(ctx, cl, ri, after, limit)
}

func (s *Server) brokerPeer(ctx context.Context, cl ControlClient, supervisorPath, key string) (messaging.PeerRecord, messaging.Resolution) {
	return s.coreForCall().brokerPeer(ctx, cl, supervisorPath, key)
}

func (s *Server) messageSupervisorPath(raw json.RawMessage) string {
	return s.coreForCall().messageSupervisorPath(raw)
}

func (s *Server) supervisorForRunKey(key string) string {
	return s.coreForCall().supervisorForRunKey(key)
}

func (s *Server) supervisorForPeerKey(key string) string {
	return s.coreForCall().supervisorForPeerKey(key)
}

func (s *Server) waitForRun(ctx context.Context, cl ControlClient, supervisorPath, runID string, condition waitCondition, deadline time.Time) (map[string]any, bool, error) {
	return s.coreForCall().waitForRun(ctx, cl, supervisorPath, runID, condition, deadline)
}

func (s *Server) persistentControlClientForTest() ControlClient {
	return s.coreForCall().persistentControlClientForTest()
}

func (s *Server) getClientForSupervisor(supervisorID string) (ControlClient, func(), error) {
	return s.coreForCall().getClientForSupervisor(supervisorID)
}

func (s *Server) getReadClientForSupervisor(supervisorID string) (ControlClient, func(), error) {
	return s.coreForCall().getReadClientForSupervisor(supervisorID)
}

func (s *Server) getClientForSupervisorWithPath(supervisorID string) (ControlClient, func(), string, error) {
	return s.coreForCall().getClientForSupervisorWithPath(supervisorID)
}

func (s *Server) getSupervisorPath(supervisorID string) string {
	return s.coreForCall().getSupervisorPath(supervisorID)
}

// ErrRunMovedTurn reports a run whose turn no longer owns its runtime and
// whose own terminal sentinel cannot be read: the live status belongs to the
// runtime's current turn, so the run's status is unavailable, but the run is
// a historical turn rather than a missing one.
var ErrRunMovedTurn = errors.New("runtime has moved to another turn")

func terminalStatusFromRunInfo(info *RunInfo) (map[string]any, bool) {
	if info == nil || info.SentinelPath == "" {
		return nil, false
	}
	sd, err := runstate.ReadSentinel(info.SentinelPath)
	if err != nil {
		return nil, false
	}
	if !runstate.IsTerminalSentinel(sd.Status) {
		return nil, false
	}
	status := make(map[string]any)
	applySentinelStatus(status, sd)
	applyRunInfoIdentity(status, info)
	if info.RuntimeID != "" {
		status["runtime_id"] = info.RuntimeID
	}
	if info.Dir != "" {
		status["dir"] = info.Dir
	}
	if info.Thinking != "" {
		status["thinking"] = info.Thinking
	}
	status["run_id"] = info.RunID
	status["label"] = info.Label
	return status, true
}

// runInfoBase carries the identity and base fields every registry entry build
// site supplies. Callers set the path-specific fields (Thinking, Dir,
// AutoApprove, resume status fields) on the returned entry.
type runInfoBase struct {
	RunID        string
	Label        string
	RuntimeID    string
	SessionID    string
	SupervisorID string
	SentinelPath string
	EventLogPath string
	Identity     resolvedSpawnIdentity
	CreatedAt    time.Time
}

// newRunInfo builds a registry entry from base so every identity field is
// copied from base.Identity in one place. An unset CreatedAt defaults to now.
func newRunInfo(base runInfoBase) *RunInfo {
	info := &RunInfo{
		RunID:            base.RunID,
		Label:            base.Label,
		RuntimeID:        base.RuntimeID,
		SessionID:        base.SessionID,
		SupervisorID:     base.SupervisorID,
		SentinelPath:     base.SentinelPath,
		EventLogPath:     base.EventLogPath,
		Agent:            base.Identity.EffectiveAgent,
		Model:            base.Identity.EffectiveModel,
		Backend:          base.Identity.EffectiveBackend,
		RosterFile:       base.Identity.RosterFile,
		RosterEntry:      base.Identity.RosterEntry,
		EffectiveAgent:   base.Identity.EffectiveAgent,
		EffectiveModel:   base.Identity.EffectiveModel,
		EffectiveBackend: base.Identity.EffectiveBackend,
		AgentProfile:     base.Identity.AgentProfile,
		CreatedAt:        base.CreatedAt,
	}
	if info.CreatedAt.IsZero() {
		info.CreatedAt = time.Now()
	}
	return info
}

func stringField(entry map[string]any, key string) string {
	value, _ := entry[key].(string)
	return value
}

func shapeStatusForView(status map[string]any, view string) map[string]any {
	if view == "" || view == "full" {
		return status
	}

	result := make(map[string]any)
	for _, key := range []string{"run_id", "label", "status", "runtime_id", "phase", "phase_label", "pending_permission", "permission", "permission_decider", "permission_model_decider", "permission_decider_exhausted", "latest_seq", "timed_out", "wait_clamped"} {
		if value, ok := status[key]; ok {
			result[key] = value
		}
	}
	return result
}

func resultFromStatus(status map[string]any, timedOut bool) map[string]any {
	state, _ := status["status"].(string)
	ready := isTerminalStatus(status) && !hasPendingPermission(status)
	result := map[string]any{
		"run_id": status["run_id"],
		"label":  status["label"],
		"status": state,
		"ready":  ready,
	}
	for _, key := range []string{"runtime_id", "session_id", "stop_reason", "pending_permission", "permission"} {
		if value, ok := status[key]; ok {
			result[key] = value
		}
	}
	if ready {
		if output, ok := status["final_output"]; ok {
			result["output"] = output
		}
		if truncated, _ := status["final_output_truncated"].(bool); truncated {
			result["output_truncated"] = true
			if eventPath, _ := status["event_path"].(string); eventPath != "" {
				result["output_event_path"] = eventPath
			}
		}
	}
	if timedOut {
		result["timed_out"] = true
	}
	return result
}

type resolvedSpawnIdentity struct {
	Agent            string
	Model            string
	Backend          string
	RosterFile       string
	RosterEntry      string
	EffectiveAgent   string
	EffectiveModel   string
	EffectiveBackend string
	AgentProfile     string
}

func applySpawnIdentity(raw map[string]any, identity *resolvedSpawnIdentity) {
	if raw == nil {
		return
	}
	if value, ok := raw["roster_file"].(string); ok && value != "" {
		identity.RosterFile = value
	}
	if value, ok := raw["roster_entry"].(string); ok && value != "" {
		identity.RosterEntry = value
	}
	if value, ok := raw["effective_agent"].(string); ok && value != "" {
		identity.EffectiveAgent = value
	}
	if value, ok := raw["effective_model"].(string); ok && value != "" {
		identity.EffectiveModel = value
	}
	if value, ok := raw["effective_backend"].(string); ok && value != "" {
		identity.EffectiveBackend = value
	}
	if value, ok := raw["agent_profile"].(string); ok && value != "" {
		identity.AgentProfile = value
	}
	if value, ok := raw["agent"].(string); ok && value != "" {
		identity.Agent = value
	}
	if value, ok := raw["model"].(string); ok && value != "" {
		identity.Model = value
	}
	if value, ok := raw["backend"].(string); ok && value != "" {
		identity.Backend = value
	}
	if identity.EffectiveAgent == "" {
		identity.EffectiveAgent = identity.Agent
	}
	if identity.EffectiveModel == "" {
		identity.EffectiveModel = identity.Model
	}
	if identity.EffectiveBackend == "" {
		identity.EffectiveBackend = identity.Backend
	}
}

func resolveSpawnIdentity(cl ControlClient, runtimeID string, result map[string]any, args spawnArgs) resolvedSpawnIdentity {
	identity := resolvedSpawnIdentity{
		Agent:            args.Agent,
		Model:            args.Model,
		Backend:          args.Backend,
		RosterFile:       args.RosterFile,
		RosterEntry:      args.RosterEntry,
		EffectiveAgent:   args.Agent,
		EffectiveModel:   args.Model,
		EffectiveBackend: args.Backend,
	}
	applySpawnIdentity(result, &identity)
	// SpawnResult is intentionally small on older supervisors. Query status
	// when available so registry metadata records the supervisor's resolved
	// backend/identity rather than re-resolving a roster in this server.
	if runtimeID != "" {
		if status, err := cl.Status(runtimeID); err == nil {
			applySpawnIdentity(status, &identity)
		}
	}
	return identity
}

// isMethodNotFound reports whether err is a control-protocol "method not
// found" failure (code -32601), as returned when the supervisor predates the
// spawn_mcp verb.
func isMethodNotFound(err error) bool {
	var rpcErr *client.RPCError
	if errors.As(err, &rpcErr) {
		return rpcErr.Code == -32601
	}
	return strings.Contains(err.Error(), "method not found")
}

func resolveRuntimeIDFromList(cl ControlClient, runID string) (string, error) {
	results, err := cl.List()
	if err != nil {
		return "", fmt.Errorf("list runs: %w", err)
	}
	for _, entry := range results {
		runtimeID, _ := entry["runtime_id"].(string)
		label, _ := entry["label"].(string)
		sessionID, _ := entry["session_id"].(string)
		runEntryID, _ := entry["run_id"].(string)
		if runID == runtimeID || runID == label || runID == sessionID || runID == runEntryID {
			if runtimeID == "" {
				return "", fmt.Errorf("run %q matched but has no runtime_id", runID)
			}
			return runtimeID, nil
		}
	}
	return "", fmt.Errorf("run %q not found", runID)
}

// withDefaultCancelActorValue supplies actor when a cancel call omits one or
// names nobody (""). The shared schema requires the actor, so the default is
// applied before admission rather than after it.
func withDefaultCancelActorValue(raw json.RawMessage, actor string) json.RawMessage {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return raw
	}
	if existing, ok := fields["actor"]; ok {
		var value string
		if err := json.Unmarshal(existing, &value); err != nil {
			return raw
		}
		if value != "" {
			return raw
		}
	}
	fields["actor"], _ = json.Marshal(actor)
	out, err := json.Marshal(fields)
	if err != nil {
		return raw
	}
	return out
}

func withDefaultCancelActor(raw json.RawMessage) json.RawMessage {
	return withDefaultCancelActorValue(raw, "mcp")
}

// dialSupervisorClient and attachSupervisorClient are the two seams for
// acquiring a supervisor control client. Read-only handlers dial anonymously
// so they never read or transmit the owner record; owner-gated handlers attach
// as the socket's published owner. Tests replace them to count or substitute
// acquisitions.
var (
	dialSupervisorClient   = client.Dial
	attachSupervisorClient = client.AttachOwner
)

// supervisorAccess selects what a supervisor client presents.
type supervisorAccess int

const (
	// readAccess acquires a credential-free connection.
	readAccess supervisorAccess = iota
	// historyAccess is an optional read that must never launch a supervisor.
	historyAccess
	// ownerAccess authenticates as the socket's published owner.
	ownerAccess
)

// beforeSupervisorLock is a no-op production hook used to coordinate callers
// at the lazy-supervisor lock boundary in concurrency tests.
var beforeSupervisorLock = func() {}

// persistentControlClientForTest returns the currently dialed persistent
// control client under the supervisor lock. Test-only accessor for
// asserting disconnect/redial behavior without reading unexported fields.
func (s *Server) Run() error {
	return s.ServeTransport(context.Background(), &mcp.StdioTransport{})
}

// ServeTransport serves the MCP protocol over transport until ctx is done. A
// declared host conversation is bound and handed to the launching host before
// the first call is served, so every spawn this server forwards names the run
// the conversation consumes and the host already holds.
func (s *Server) ServeTransport(ctx context.Context, transport mcp.Transport) error {
	// The served transport is what a subscription is delivered over, so the inbox
	// worker ends with it: a client that leaves takes its poller with it.
	defer s.stopInbox(false)
	if err := s.bindHostConversation(ctx); err != nil {
		// The launching host is reading the handoff pipe: close it so a failed
		// launch reads EOF instead of waiting for this process to exit.
		if s.hostBind != nil {
			_ = s.hostBind.closeHandoff()
		}
		return err
	}
	return s.mcpServer.Run(ctx, transport)
}

func (s *Server) RunHTTP(addr string) error {
	return http.ListenAndServe(addr, s.HTTPHandler())
}

func (s *Server) HTTPHandler() http.Handler {
	handler := mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		return s.mcpServer
	}, &mcp.StreamableHTTPOptions{Stateless: true})
	return s.authenticatedHTTPHandler(handler)
}

func (s *Server) authenticatedHTTPHandler(next http.Handler) http.Handler {
	token := strings.TrimSpace(s.opts.AuthToken)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.isAllowedHTTPHost(r.Host) || !s.isAllowedHTTPOrigin(r.Header.Get("Origin")) {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		if !bearerTokenMatches(r.Header.Get("Authorization"), token) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

var timeoutRE = regexp.MustCompile(`^(\d+)([smh]?)$`)

func parseTimeoutSeconds(value string) (int, error) {
	trimmed := strings.TrimSpace(value)
	match := timeoutRE.FindStringSubmatch(trimmed)
	if match == nil {
		return 0, fmt.Errorf("invalid timeout: %s", value)
	}
	amount, err := strconv.Atoi(match[1])
	if err != nil || amount <= 0 {
		return 0, fmt.Errorf("invalid timeout: %s", value)
	}
	switch match[2] {
	case "m":
		return amount * 60, nil
	case "h":
		return amount * 3600, nil
	default:
		return amount, nil
	}
}

func bearerTokenMatches(header, want string) bool {
	const prefix = "Bearer "
	if !strings.HasPrefix(strings.ToLower(header), strings.ToLower(prefix)) {
		return false
	}
	got := strings.TrimSpace(header[len(prefix):])
	if got == "" || want == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

func (s *Server) isAllowedHTTPOrigin(origin string) bool {
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	if u.Scheme == "http" && isLoopbackHost(u.Hostname()) {
		return true
	}
	if u.Scheme == "http" || u.Scheme == "https" {
		hostname := u.Hostname()
		if !isASCIIHost(hostname) {
			return false
		}
		for _, entry := range s.opts.AllowedHosts {
			if strings.EqualFold(hostname, entry) {
				return true
			}
		}
	}
	return false
}

func (s *Server) isAllowedHTTPHost(hostport string) bool {
	host, _, err := net.SplitHostPort(hostport)
	if err != nil {
		host = hostport
	}
	host = strings.Trim(host, "[]")
	if isLoopbackHost(host) {
		return true
	}
	if !isASCIIHost(host) {
		return false
	}
	for _, entry := range s.opts.AllowedHosts {
		if strings.EqualFold(host, entry) {
			return true
		}
	}
	return false
}

func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// isASCIIHost reports whether s contains only ASCII runes. Non-ASCII hosts are
// rejected before EqualFold because Unicode simple folding (e.g. the KELVIN
// SIGN U+212A folding to 'k') could otherwise let a non-ASCII host match an
// allowlist entry.
func isASCIIHost(s string) bool {
	for _, r := range s {
		if r > 0x7F {
			return false
		}
	}
	return true
}

func (s *Server) RegisteredToolNames() []string {
	names := make([]string, len(s.toolNames))
	copy(names, s.toolNames)
	return names
}
