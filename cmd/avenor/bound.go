package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/sdougbrown/avenor/client"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/supervisor"
	clicontract "github.com/sdougbrown/cli-contract"
)

// The environment a configured host session names its Avenor attachment in.
// Every value is static configuration — an optional supervisor socket, the native
// host and the native session id — so a plain host session reaches its own
// supervisor without a credential, a wrapper or a broker of its own. Only the
// session id is dynamic, and the host resolves it from its own session, never
// from a model argument.
const (
	envControlSocket = runtime.EnvControlSocket
	envBindHost      = runtime.EnvBindHost
	envBindSession   = runtime.EnvBindSession
)

// conversationShutdownTimeout bounds a conversation supervisor's shutdown so it
// finishes inside the grace a host gives the feed it is stopping. The feed is a
// poo feed, and poo sends SIGTERM and then kills the process group two seconds
// later; a shutdown still running then would be killed and could leave the
// supervisor's children behind.
const conversationShutdownTimeout = time.Second

// startConversationSupervisor is the one place a conversation's supervisor is
// started. Tests replace it to observe the launch without a real binary.
var startConversationSupervisor = supervisor.Start

// startOwnedConversationSupervisor starts the supervisor a derived conversation
// socket names, or attaches to the one already running, and returns the
// lifecycle the feed holds until it stops serving.
func startOwnedConversationSupervisor(coords boundCoordinates) (*supervisor.Lifecycle, error) {
	return startConversationSupervisor(coords.socket, 0, "", supervisor.Options{
		ShutdownTimeout:      conversationShutdownTimeout,
		ShutdownOnParentExit: true,
	})
}

// bindCoordinateFlags are the three flags every bound command carries: which
// supervisor the call speaks to, and which native conversation it speaks for.
// They are configuration, so a registered manifest fixes them in argv and its
// env map, and no model-facing argument can choose them.
func bindCoordinateFlags() []clicontract.Flag {
	return []clicontract.Flag{
		{Name: "socket", Kind: clicontract.String, Usage: "control socket of the configured supervisor (default: $" + envControlSocket + "; derived from the bind coordinates when unset)"},
		{Name: "bind-host", Kind: clicontract.String, Usage: "native host of the configured conversation (default: $" + envBindHost + ")"},
		{Name: "bind-session", Kind: clicontract.String, Usage: "native session id of the configured conversation (default: $" + envBindSession + ")"},
	}
}

// parentRunFlag is the run-scoped attachment a nested child uses in place of a
// bound conversation: its parent is a live run on the supervisor --socket
// names, and the supervisor checks that liveness at launch. It is deliberately
// not an environment default — an inherited parent id would outlive the run it
// names — so a surface bakes it into argv.
func parentRunFlag() clicontract.Flag {
	return clicontract.Flag{Name: "parent-run-id", Kind: clicontract.String, Usage: "broker run id of the parent run on --socket; mutually exclusive with --bind-host and --bind-session"}
}

// boundCoordinates are the coordinates of one configured conversation binding.
type boundCoordinates struct {
	socket  string
	host    string
	session string
	// parentRunID names a live parent run on socket instead of a bound
	// conversation. A nested child uses this form: its parent is the run that
	// spawned it, not a host conversation some feed bound.
	parentRunID string
	// derived reports that socket is this conversation's own derived supervisor
	// socket, not an operator-configured one. Only the feed may start what a
	// derived socket names; a configured socket is attach-only.
	derived bool
}

// runScoped reports that the attachment names a parent run rather than a bound
// conversation, so the command dials the socket as its owner and skips the
// conversation-binding lookup.
func (c boundCoordinates) runScoped() bool { return c.parentRunID != "" }

// boundCoordinatesFrom reads the coordinates from a command's flags and their
// environment defaults. requested reports whether the caller named a
// conversation: a socket alone names a supervisor, not a conversation, so a
// command that holds one keeps the path it had before this attachment existed.
func boundCoordinatesFrom(inv clicontract.Invocation) (coords boundCoordinates, requested bool) {
	// A run-scoped call ignores the conversation variables in its environment:
	// a poo child inherits the ones its conversation's supervisor was started
	// with, and reading them here would both misname its parent and collide
	// with the --parent-run-id its registry baked into argv. Only an explicit
	// flag can conflict with the run scope.
	if parentRunID := inv.Flags["parent-run-id"]; parentRunID != "" {
		coords = boundCoordinates{
			socket:      orDefault(inv.Flags["socket"], os.Getenv(envControlSocket)),
			host:        inv.Flags["bind-host"],
			session:     inv.Flags["bind-session"],
			parentRunID: parentRunID,
		}
		return coords, true
	}
	coords = boundCoordinates{
		socket:  orDefault(inv.Flags["socket"], os.Getenv(envControlSocket)),
		host:    orDefault(inv.Flags["bind-host"], os.Getenv(envBindHost)),
		session: orDefault(inv.Flags["bind-session"], os.Getenv(envBindSession)),
	}
	return coords, coords.host != "" || coords.session != ""
}

// complete resolves the coordinates into one attachment. A configured socket is
// used as given. A conversation that names no socket gets its own derived one, so
// a session needs no supervisor configuration at all; half a conversation names
// no session to serve, and guessing the rest would attach the call to a session
// the operator did not configure.
func (c *boundCoordinates) complete() error {
	if c.parentRunID != "" {
		if c.host != "" || c.session != "" {
			return usageErrorf("--parent-run-id is mutually exclusive with --bind-host and --bind-session")
		}
		if c.socket == "" {
			return usageErrorf("--parent-run-id requires --socket (or %s) naming the supervisor that holds the parent run", envControlSocket)
		}
		return nil
	}
	if c.host == "" || c.session == "" {
		return usageErrorf("--bind-host and --bind-session (or %s and %s) are required together; --socket (or %s) names a supervisor without a conversation", envBindHost, envBindSession, envControlSocket)
	}
	if c.socket != "" {
		return nil
	}
	socket, err := supervisor.ConversationSocket(c.host, c.session)
	if err != nil {
		return err
	}
	c.socket, c.derived = socket, true
	return nil
}

// attachBoundRead dials the configured supervisor as its owner and reads the
// conversation's live binding. The read never binds: a conversation whose feed
// has not attached yet, or whose bound run is gone, is refused here instead of
// minted behind the inbox that would have to read it.
func attachBoundRead(ctx context.Context, coords boundCoordinates) (*client.Client, messaging.MessageBindResult, error) {
	c, err := client.AttachOwner(coords.socket)
	if err != nil {
		return nil, messaging.MessageBindResult{}, fmt.Errorf("attach %s%s: %w", coords.attachTarget(), coords.attachHint(), err)
	}
	bound, err := c.MessageBindLookupContext(ctx, messaging.MessageBindRequest{Host: coords.host, SessionID: coords.session})
	if err != nil {
		c.Close()
		return nil, messaging.MessageBindResult{}, err
	}
	return c, bound, nil
}

// attachBoundCommand reads the attachment a command names. A run-scoped
// attachment has no conversation binding to read, so it dials the supervisor as
// its owner; the spawn verb checks the parent run's liveness itself.
func attachBoundCommand(ctx context.Context, coords boundCoordinates) (*client.Client, string, error) {
	if !coords.runScoped() {
		c, bound, err := attachBoundRead(ctx, coords)
		return c, bound.RunID, err
	}
	c, err := client.AttachOwner(coords.socket)
	if err != nil {
		return nil, "", fmt.Errorf("attach the supervisor at %s: %w", coords.socket, err)
	}
	return c, "", nil
}

// attachTarget names the supervisor a call wanted to reach: the conversation's
// own one for a derived socket, the operator's for a configured one.
func (c boundCoordinates) attachTarget() string {
	if c.derived {
		return fmt.Sprintf("the conversation's supervisor at %s", c.socket)
	}
	return fmt.Sprintf("the configured supervisor at %s", c.socket)
}

// attachHint tells a command's reader who starts the supervisor it could not
// reach. A derived socket belongs to the conversation's own supervisor, which only
// the conversation's feed starts: a command reports the missing attachment instead
// of starting one.
func (c boundCoordinates) attachHint() string {
	if c.derived {
		return " (its inbox feed starts it)"
	}
	return ""
}

// spawnCommand declares the model-facing spawn: a child on the configured
// supervisor whose broker parent is this conversation's live binding.
func spawnCommand() *clicontract.Command {
	return &clicontract.Command{
		Name:  "spawn",
		Short: "spawn a child run on a conversation-bound or run-scoped supervisor",
		Flags: append(bindCoordinateFlags(),
			parentRunFlag(),
			clicontract.Flag{Name: "prompt", Kind: clicontract.String, Usage: "task text for the child"},
			clicontract.Flag{Name: "prompt-stdin", Kind: clicontract.Bool, Usage: "read the task text from stdin to EOF (mutually exclusive with --prompt)"},
			clicontract.Flag{Name: "dir", Kind: clicontract.String, Usage: "working directory for the child", Required: true},
			clicontract.Flag{Name: "agent", Kind: clicontract.String, Usage: "agent name the supervisor's roster resolves"},
			clicontract.Flag{Name: "model", Kind: clicontract.String, Usage: "backend-specific model id; overrides the agent or conversation default"},
			clicontract.Flag{Name: "thinking", Kind: clicontract.String, Usage: "reasoning level: off, minimal, low, medium, high, xhigh, or max"},
			clicontract.Flag{Name: "label", Kind: clicontract.String, Usage: "free-form label for log correlation"},
			clicontract.Flag{Name: "backend", Kind: clicontract.String, Usage: "runtime backend for the child; defaults to the harness the bound conversation runs"},
			clicontract.Flag{Name: "delegation", Kind: clicontract.Bool, Usage: "give the child its own spawn, status, await and result tools on this supervisor"},
			clicontract.Flag{Name: "placement", Kind: clicontract.String, Usage: "placement configured on the supervisor handling this spawn; omit to use that supervisor's normal launch behavior"},
		),
		InputRules: []*clicontract.Rule{
			clicontract.EnabledOn("prompt", clicontract.Not(clicontract.Truthy("prompt-stdin")), "--prompt and --prompt-stdin are mutually exclusive"),
			clicontract.EnabledOn("dir", clicontract.Truthy("dir"), "--dir must not be empty"),
		},
		Handle: handleBoundSpawn,
	}
}

// handleBoundSpawn spawns through the gated spawn verb with a broker parent the
// caller's attachment names: the conversation's live binding, or a live parent
// run in the run-scoped form. The launch re-checks the parent's liveness, so one
// retired between the read and the launch is refused rather than adopted into a
// record no inbox reads.
func handleBoundSpawn(ctx context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
	coords, err := boundCommandCoordinates(inv, "avenor spawn")
	if err != nil {
		return nil, err
	}
	prompt := inv.Flags["prompt"]
	switch {
	case inv.Supplied["prompt-stdin"] && inv.Bools["prompt-stdin"]:
		text, err := readStdinText("prompt stdin", os.Stdin)
		if err != nil {
			return nil, fmt.Errorf("avenor spawn: %w", err)
		}
		if err := validateText("prompt stdin", text); err != nil {
			return nil, fmt.Errorf("avenor spawn: %w", err)
		}
		prompt = text
	case prompt == "":
		return nil, usageErrorf("avenor spawn: --prompt or --prompt-stdin is required")
	default:
		if err := validateText("--prompt", prompt); err != nil {
			return nil, fmt.Errorf("avenor spawn: %w", err)
		}
	}
	thinking := inv.Flags["thinking"]
	if err := runtime.ValidateThinking(thinking); err != nil {
		return nil, usageErrorf("avenor spawn: %v", err)
	}
	c, boundRunID, err := attachBoundCommand(ctx, coords)
	if err != nil {
		return nil, fmt.Errorf("avenor spawn: %w", err)
	}
	defer c.Close()
	params := map[string]any{
		"prompt": prompt,
		"dir":    inv.Flags["dir"],
	}
	if coords.runScoped() {
		// The supervisor checks that the parent run is live before it adopts
		// it, so the child's messages route to this run's inbox and no other.
		params["parent_run_id"] = coords.parentRunID
	} else {
		params["parent_run_id"] = boundRunID
	}
	// The child runs the harness the conversation runs, so a poo conversation
	// spawns poo children and a pi conversation pi ones, as each host's own
	// tooling does. A run-scoped call has no conversation to infer from; its
	// caller names the backend.
	if backend := inv.Flags["backend"]; backend != "" {
		params["backend"] = backend
	} else if !coords.runScoped() {
		if backend, ok := messaging.BindHostBackend(coords.host); ok {
			params["backend"] = backend
		}
	}
	for _, field := range []struct{ flag, key string }{{"agent", "agent"}, {"model", "model"}, {"thinking", "thinking"}, {"label", "label"}} {
		if value := inv.Flags[field.flag]; value != "" {
			params[field.key] = value
		}
	}
	if inv.Supplied["delegation"] {
		params["delegation"] = inv.Bools["delegation"]
	}
	if inv.Supplied["placement"] {
		params["placement"] = inv.Flags["placement"]
	}
	result, err := c.SpawnMCP(params)
	if err != nil {
		return nil, fmt.Errorf("avenor spawn: %w", err)
	}
	return result, nil
}

// statusCommand declares the model-facing status read: one runtime this
// conversation spawned, optionally waiting out its turn first.
func statusCommand() *clicontract.Command {
	return &clicontract.Command{
		Name:  "status",
		Short: "read one run's status, optionally waiting out its turn",
		Flags: append(bindCoordinateFlags(),
			parentRunFlag(),
			clicontract.Flag{Name: "runtime", Kind: clicontract.String, Usage: "runtime id reported by spawn", Required: true},
			clicontract.Flag{Name: "wait", Kind: clicontract.String, Usage: "wait for turn_complete before reading the status"},
			clicontract.Flag{Name: "timeout-ms", Kind: clicontract.Int, Usage: "bound on the wait in milliseconds", Default: 600000},
		),
		InputRules: nonEmptyRequiredRules("runtime"),
		Handle:     handleBoundStatus,
	}
}

// handleBoundStatus reads the conversation's binding, then the runtime's status.
// A --wait turn_complete wait goes through the supervisor's own bounded wait, so
// the call returns once the child's turn settles instead of polling.
func handleBoundStatus(ctx context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
	coords, err := boundCommandCoordinates(inv, "avenor status")
	if err != nil {
		return nil, err
	}
	if wait := inv.Flags["wait"]; wait != "" && wait != "turn_complete" {
		return nil, usageErrorf("avenor status: --wait takes turn_complete")
	}
	// A supplied bound of zero would reach the supervisor as an unbounded wait,
	// so the flag is refused rather than read as "no wait"; omitting it keeps
	// the flag's own default.
	if inv.Supplied["timeout-ms"] && inv.Ints["timeout-ms"] < 1 {
		return nil, usageErrorf("avenor status: --timeout-ms must be at least 1; omit it to use the 600000 ms default")
	}
	c, _, err := attachBoundCommand(ctx, coords)
	if err != nil {
		return nil, fmt.Errorf("avenor status: %w", err)
	}
	defer c.Close()
	runtimeID := inv.Flags["runtime"]
	if inv.Flags["wait"] == "turn_complete" {
		timeout := time.Duration(inv.Ints["timeout-ms"]) * time.Millisecond
		if _, err := c.WaitTurn(runtimeID, timeout); err != nil {
			return nil, fmt.Errorf("avenor status: wait for turn_complete on %s: %w", runtimeID, err)
		}
	}
	status, err := c.Status(runtimeID)
	if err != nil {
		return nil, fmt.Errorf("avenor status: %w", err)
	}
	return status, nil
}

// resultCommand declares the model-facing result read: the complete terminal
// reply of one runtime this conversation spawned.
func resultCommand() *clicontract.Command {
	return &clicontract.Command{
		Name:  "result",
		Short: "read one run's complete final reply",
		Flags: append(bindCoordinateFlags(),
			parentRunFlag(),
			clicontract.Flag{Name: "runtime", Kind: clicontract.String, Usage: "runtime id reported by spawn", Required: true},
		),
		InputRules: nonEmptyRequiredRules("runtime"),
		Handle:     handleBoundResult,
	}
}

// handleBoundResult reads the conversation's binding, then the runtime's result.
func handleBoundResult(ctx context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
	coords, err := boundCommandCoordinates(inv, "avenor result")
	if err != nil {
		return nil, err
	}
	c, _, err := attachBoundCommand(ctx, coords)
	if err != nil {
		return nil, fmt.Errorf("avenor result: %w", err)
	}
	defer c.Close()
	result, err := c.Result(inv.Flags["runtime"])
	if err != nil {
		return nil, fmt.Errorf("avenor result: %w", err)
	}
	return result, nil
}

// promptModeFlags are the shared delivery-mode options for prompt commands.
func promptModeFlags() []clicontract.Flag {
	return []clicontract.Flag{
		{Name: "steer", Kind: clicontract.Bool, Usage: "deliver into the active turn before its next model call (starts the next turn when idle)"},
		{Name: "follow-up", Kind: clicontract.Bool, Usage: "queue the prompt for the next turn after the current one ends (default)"},
		{Name: "interrupt", Kind: clicontract.Bool, Usage: "stop the current turn and run this prompt next"},
		{Name: "mode", Kind: clicontract.String, Usage: "delivery mode: steer, follow-up, or interrupt (manifest form; mutually exclusive with the mode flags)"},
	}
}

// promptCommand declares the model-facing prompt: send one prompt to a child
// this conversation or run spawned, in steer, follow-up, or interrupt mode.
func promptCommand() *clicontract.Command {
	flags := append(bindCoordinateFlags(),
		parentRunFlag(),
		clicontract.Flag{Name: "runtime", Kind: clicontract.String, Usage: "runtime id reported by spawn", Required: true},
		clicontract.Flag{Name: "prompt", Kind: clicontract.String, Usage: "prompt text to send"},
		clicontract.Flag{Name: "prompt-stdin", Kind: clicontract.Bool, Usage: "read the prompt text from stdin to EOF (mutually exclusive with --prompt)"},
		clicontract.Flag{Name: "prompt-token", Kind: clicontract.String, Usage: "the prompt_token avenor spawn reported for this child; read it from stdin with --prompt-token-stdin to keep it off argv"},
		clicontract.Flag{Name: "prompt-token-stdin", Kind: clicontract.Bool, Usage: "read the prompt token from stdin to EOF"},
	)
	flags = append(flags, promptModeFlags()...)
	return &clicontract.Command{
		Name:  "prompt",
		Short: "send a prompt to a child this conversation or run spawned",
		Flags: flags,
		InputRules: append(nonEmptyRequiredRules("runtime"),
			clicontract.EnabledOn("prompt", clicontract.Not(clicontract.Truthy("prompt-stdin")), "--prompt and --prompt-stdin are mutually exclusive"),
			clicontract.EnabledOn("prompt-stdin", clicontract.Not(clicontract.Truthy("prompt-token-stdin")), "--prompt-stdin and --prompt-token-stdin are mutually exclusive"),
		),
		Handle: handleBoundPrompt,
	}
}

func handleBoundPrompt(ctx context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
	coords, err := boundCommandCoordinates(inv, "avenor prompt")
	if err != nil {
		return nil, err
	}
	prompt := inv.Flags["prompt"]
	switch {
	case inv.Supplied["prompt-stdin"] && inv.Bools["prompt-stdin"]:
		text, err := readStdinText("prompt stdin", os.Stdin)
		if err != nil {
			return nil, fmt.Errorf("avenor prompt: %w", err)
		}
		if err := validateText("prompt stdin", text); err != nil {
			return nil, fmt.Errorf("avenor prompt: %w", err)
		}
		prompt = text
	case prompt == "":
		return nil, usageErrorf("avenor prompt: --prompt or --prompt-stdin is required")
	default:
		if err := validateText("--prompt", prompt); err != nil {
			return nil, fmt.Errorf("avenor prompt: %w", err)
		}
	}
	opts, err := promptOptionsFromInvocation(inv, "avenor prompt")
	if err != nil {
		return nil, err
	}
	promptToken := inv.Flags["prompt-token"]
	if inv.Bools["prompt-token-stdin"] {
		if promptToken != "" {
			return nil, usageErrorf("avenor prompt: --prompt-token and --prompt-token-stdin are mutually exclusive")
		}
		text, err := readStdinText("prompt token stdin", os.Stdin)
		if err != nil {
			return nil, fmt.Errorf("avenor prompt: %w", err)
		}
		promptToken = strings.TrimSpace(text)
	}
	if promptToken == "" {
		return nil, usageErrorf("avenor prompt: --prompt-token or --prompt-token-stdin is required")
	}
	c, _, err := attachBoundCommand(ctx, coords)
	if err != nil {
		return nil, fmt.Errorf("avenor prompt: %w", err)
	}
	defer c.Close()
	runtimeID := inv.Flags["runtime"]
	if err := c.PromptChild(promptToken, runtimeID, prompt, opts); err != nil {
		return nil, fmt.Errorf("avenor prompt: %w", err)
	}
	return map[string]any{"accepted": true, "runtime_id": runtimeID, "mode": string(opts.Mode)}, nil
}

func cancelCommand() *clicontract.Command {
	return &clicontract.Command{
		Name:  "cancel",
		Short: "cancel one child this parent spawned",
		Flags: append(bindCoordinateFlags(),
			parentRunFlag(),
			clicontract.Flag{Name: "runtime", Kind: clicontract.String, Usage: "runtime id reported by spawn", Required: true},
			clicontract.Flag{Name: "cancel-token", Kind: clicontract.String, Usage: "the cancel_token avenor spawn reported for this child; read it from stdin with --cancel-token-stdin to keep it off argv"},
			clicontract.Flag{Name: "cancel-token-stdin", Kind: clicontract.Bool, Usage: "read the cancel token from stdin to EOF"},
		),
		InputRules: nonEmptyRequiredRules("runtime"),
		Handle:     handleBoundCancel,
	}
}

func handleBoundCancel(ctx context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
	coords, err := boundCommandCoordinates(inv, "avenor cancel")
	if err != nil {
		return nil, err
	}
	cancelToken := inv.Flags["cancel-token"]
	if inv.Bools["cancel-token-stdin"] {
		if cancelToken != "" {
			return nil, usageErrorf("avenor cancel: --cancel-token and --cancel-token-stdin are mutually exclusive")
		}
		text, err := readStdinText("cancel token stdin", os.Stdin)
		if err != nil {
			return nil, fmt.Errorf("avenor cancel: %w", err)
		}
		cancelToken = strings.TrimSpace(text)
	}
	if cancelToken == "" {
		return nil, usageErrorf("avenor cancel: --cancel-token or --cancel-token-stdin is required")
	}
	c, _, err := attachBoundCommand(ctx, coords)
	if err != nil {
		return nil, fmt.Errorf("avenor cancel: %w", err)
	}
	defer c.Close()
	id := inv.Flags["runtime"]
	if err := c.CancelChild(cancelToken, id); err != nil {
		return nil, fmt.Errorf("avenor cancel: %w", err)
	}
	return map[string]any{"runtime_id": id, "cancel_requested": true}, nil
}

// boundCommandCoordinates resolves the coordinates a bound command requires,
// naming the command in the refusals so a model reading stderr knows which call
// was misconfigured.
func boundCommandCoordinates(inv clicontract.Invocation, command string, credentialFlags ...string) (boundCoordinates, error) {
	coords, requested := boundCoordinatesFrom(inv)
	if !requested {
		if coords.socket != "" {
			return coords, usageErrorf("%s: a socket names a supervisor without a conversation; --bind-host and --bind-session (or %s and %s) are required too, or --parent-run-id with --socket to name a live parent run", command, envBindHost, envBindSession)
		}
		return coords, usageErrorf("%s: --bind-host and --bind-session (or %s and %s) are required", command, envBindHost, envBindSession)
	}
	if err := refuseCredentialFlags(inv, command, credentialFlags); err != nil {
		return coords, err
	}
	if err := coords.complete(); err != nil {
		return coords, fmt.Errorf("%s: %w", command, err)
	}
	return coords, nil
}

// boundOptionalCoordinates resolves a command's attachment when one is
// configured, and leaves the command on its own credential path when none is.
// The credential flags a command must not combine with the coordinates are
// named by the caller, so one rule serves every configured command.
func boundOptionalCoordinates(inv clicontract.Invocation, command string, credentialFlags ...string) (boundCoordinates, bool, error) {
	coords, requested := boundCoordinatesFrom(inv)
	if !requested {
		return coords, false, nil
	}
	if err := refuseCredentialFlags(inv, command, credentialFlags); err != nil {
		return coords, true, err
	}
	if err := coords.complete(); err != nil {
		return coords, true, fmt.Errorf("%s: %w", command, err)
	}
	return coords, true, nil
}

// refuseCredentialFlags holds the one rule the configured commands share: a
// call names its attachment one way, in the coordinates or in a credential
// passed on the command line, never both.
func refuseCredentialFlags(inv clicontract.Invocation, command string, credentialFlags []string) error {
	for _, flag := range credentialFlags {
		if inv.Supplied[flag] {
			return usageErrorf("%s: --%s is mutually exclusive with --bind-host and --bind-session", command, flag)
		}
	}
	return nil
}
