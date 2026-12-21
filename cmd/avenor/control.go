package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/sdougbrown/avenor/client"
	"github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/spawnselection"
	clicontract "github.com/sdougbrown/cli-contract"
)

// controlClient dials the control socket the invocation names; owner verbs
// attach the parent-owner credential. An explicit socket is used as given. With
// none, the bind coordinates resolve the conversation's derived supervisor, so
// a configured session reaches `avenor control` without a socket path.
func controlClient(inv clicontract.Invocation, owner bool) (*client.Client, error) {
	socket, err := controlSocket(inv)
	if err != nil {
		return nil, err
	}
	if owner {
		return client.AttachOwner(socket)
	}
	return client.Dial(socket)
}

// controlSocket resolves the supervisor a control verb dials: the explicit
// socket (or AVENOR_SOCKET), else the socket derived from the bind coordinates.
func controlSocket(inv clicontract.Invocation) (string, error) {
	return controlSocketFor(inv, "avenor control")
}

// controlSocketFor resolves the same attachment for one command, so a refusal
// names the command that needs the socket.
func controlSocketFor(inv clicontract.Invocation, command string) (string, error) {
	coords, err := controlCoordinatesFor(inv, command)
	if err != nil {
		return "", err
	}
	return coords.socket, nil
}

// controlCoordinatesFor resolves a control attachment's coordinates, keeping
// the derived flag so a caller can tell a conversation's own supervisor from
// an operator-configured one.
func controlCoordinatesFor(inv clicontract.Invocation, command string) (boundCoordinates, error) {
	coords, _, err := boundOptionalCoordinates(inv, command)
	if err != nil {
		return coords, err
	}
	if coords.socket == "" {
		return coords, usageErrorf("%s: --socket is required (or --bind-host and --bind-session)", command)
	}
	return coords, nil
}

// handleControlStatus prints one runtime's snapshot, or every runtime's.
func handleControlStatus(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	c, err := controlClient(inv, false)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	rtID := ""
	if len(inv.Args) > 0 {
		rtID = inv.Args[0]
	}
	snap, err := c.Status(rtID)
	if err != nil {
		return nil, fmt.Errorf("avenor control: status: %w", err)
	}
	return snap, nil
}

// handleControlList prints every runtime on the socket.
func handleControlList(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	c, err := controlClient(inv, false)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	runtimes, err := c.List()
	if err != nil {
		return nil, fmt.Errorf("avenor control: list: %w", err)
	}
	return runtimes, nil
}

// handleControlTail streams events until the server stops them.
func handleControlTail(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	c, err := controlClient(inv, false)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	if code := controlTail(c); code != 0 {
		return exitCode(code), nil
	}
	return nil, nil
}

// handleControlSpawn spawns one runtime through the owner socket.
func handleControlSpawn(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	c, err := controlClient(inv, true)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	params, err := spawnParamsFromInvocation(inv)
	if err != nil {
		return nil, err
	}
	result, err := c.Spawn(params)
	if err != nil {
		return nil, fmt.Errorf("avenor control: spawn: %w", err)
	}
	return result, nil
}

// handleControlCancel cancels one runtime (or the whole session).
func handleControlCancel(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	c, err := controlClient(inv, true)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	rtID := ""
	if len(inv.Args) > 0 {
		rtID = inv.Args[0]
	}
	if err := c.Cancel(rtID); err != nil {
		return nil, fmt.Errorf("avenor control: cancel: %w", err)
	}
	fmt.Println("cancelled")
	return nil, nil
}

// promptOptionsFromInvocation resolves the mutually exclusive prompt-mode
// flags (or the manifest-facing --mode value) into one PromptOptions.
func promptOptionsFromInvocation(inv clicontract.Invocation, command string) (control.PromptOptions, error) {
	chosen := ""
	for _, flag := range []string{"steer", "follow-up", "interrupt"} {
		if !inv.Supplied[flag] || !inv.Bools[flag] {
			continue
		}
		if chosen != "" {
			return control.PromptOptions{}, usageErrorf("%s: --%s and --%s are mutually exclusive", command, chosen, flag)
		}
		chosen = flag
	}
	if modeFlag := inv.Flags["mode"]; modeFlag != "" {
		if chosen != "" {
			return control.PromptOptions{}, usageErrorf("%s: --mode and --%s are mutually exclusive", command, chosen)
		}
		mode, err := control.ParsePromptMode(modeFlag)
		if err != nil {
			return control.PromptOptions{}, usageErrorf("%s: %v", command, err)
		}
		return control.PromptOptions{Mode: mode}, nil
	}
	if chosen == "" {
		return control.PromptOptions{Mode: control.PromptModeFollowUp}, nil
	}
	mode, err := control.ParsePromptMode(chosen)
	if err != nil {
		return control.PromptOptions{}, usageErrorf("%s: %v", command, err)
	}
	return control.PromptOptions{Mode: mode}, nil
}

// handleControlPrompt sends one prompt to one runtime in the selected mode.
func handleControlPrompt(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	opts, err := promptOptionsFromInvocation(inv, "avenor control prompt")
	if err != nil {
		return nil, err
	}
	c, err := controlClient(inv, true)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	rtID := ""
	if len(inv.Args) >= 2 {
		rtID = inv.Args[1]
	}
	if err := c.PromptWithOptions(rtID, inv.Args[0], opts); err != nil {
		return nil, fmt.Errorf("avenor control: prompt: %w", err)
	}
	switch opts.Mode {
	case control.PromptModeSteer:
		fmt.Println("prompt sent")
	case control.PromptModeInterrupt:
		fmt.Println("interrupt queued")
	default:
		fmt.Println("prompt queued")
	}
	return nil, nil
}

// handleControlAnswerPermission answers one pending permission request.
func handleControlAnswerPermission(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	c, err := controlClient(inv, true)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	rtID := ""
	if len(inv.Args) >= 3 {
		rtID = inv.Args[2]
	}
	if err := c.AnswerPermission(rtID, inv.Args[0], inv.Args[1]); err != nil {
		return nil, fmt.Errorf("avenor control: answer-permission: %w", err)
	}
	fmt.Println("permission answered")
	return nil, nil
}

// handleControlAnswerChildPermission answers one pending request of a run this
// one spawned. The token the spawn result carried is the credential, so the verb
// needs no owner record and grants nothing beyond the run it was minted for. The
// token is read from stdin when the caller can arrange it, because argv is
// readable by every process of the same user.
func handleControlAnswerChildPermission(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	answerToken := inv.Flags["answer-token"]
	if inv.Bools["answer-token-stdin"] {
		if answerToken != "" {
			return nil, usageErrorf("avenor control: --answer-token and --answer-token-stdin are mutually exclusive")
		}
		text, err := readStdinText("answer token stdin", os.Stdin)
		if err != nil {
			return nil, fmt.Errorf("avenor control: %w", err)
		}
		answerToken = strings.TrimSpace(text)
	}
	if answerToken == "" {
		return nil, usageErrorf("avenor control: --answer-token or --answer-token-stdin is required")
	}
	c, err := controlClient(inv, false)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	err = c.AnswerChildPermission(answerToken, inv.Flags["runtime"], inv.Flags["request-id"], inv.Flags["option"], inv.Flags["message"])
	if err != nil {
		return nil, fmt.Errorf("avenor control: answer-child-permission: %w", err)
	}
	fmt.Println("permission answered")
	return nil, nil
}

// handleControlShutdown stops the supervisor: graceful by default.
func handleControlShutdown(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	c, err := controlClient(inv, true)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	mode := "graceful"
	if len(inv.Args) > 0 {
		mode = inv.Args[0]
	}
	if err := c.Shutdown(mode); err != nil {
		return nil, fmt.Errorf("avenor control: shutdown: %w", err)
	}
	fmt.Println("shutting down")
	return nil, nil
}

// spawnParamsFromInvocation validates the spawn flags and builds the spawn
// request: the prompt disjunction, thinking level, and selector rules run
// before any socket traffic.
func spawnParamsFromInvocation(inv clicontract.Invocation) (map[string]any, error) {
	prompt := inv.Flags["prompt"]
	promptFile := inv.Flags["prompt-file"]
	thinking := inv.Flags["thinking"]

	if prompt == "" && promptFile == "" {
		return nil, usageErrorf("avenor control: spawn: --prompt or --prompt-file is required")
	}
	if err := runtime.ValidateThinking(thinking); err != nil {
		return nil, usageErrorf("avenor control: spawn: %v", err)
	}
	if err := spawnselection.Validate(spawnselection.Input{
		Agent:       inv.Flags["agent"],
		Model:       inv.Flags["model"],
		Backend:     inv.Flags["backend"],
		RosterFile:  inv.Flags["roster-file"],
		RosterEntry: inv.Flags["roster-entry"],
	}, false); err != nil {
		return nil, usageErrorf("avenor control: spawn: %v", err)
	}
	params := map[string]any{}
	addString := func(key, value string) {
		if value != "" {
			params[key] = value
		}
	}
	addString("prompt", prompt)
	addString("prompt_file", promptFile)
	addString("dir", inv.Flags["dir"])
	addString("agent", inv.Flags["agent"])
	addString("label", inv.Flags["label"])
	addString("model", inv.Flags["model"])
	addString("thinking", thinking)
	addString("backend", inv.Flags["backend"])
	addString("roster_file", inv.Flags["roster-file"])
	addString("roster_entry", inv.Flags["roster-entry"])
	addString("server_url", inv.Flags["server-url"])
	addString("on_event", inv.Flags["on-event"])
	addString("sentinel_file", inv.Flags["sentinel-file"])
	addString("permission_handler", inv.Flags["permission-handler"])
	if inv.Bools["auto-approve"] {
		params["auto_approve"] = true
	}
	if inv.Bools["no-park"] {
		params["park"] = false
	}
	if inv.Supplied["persist-sessions"] {
		params["persist_sessions"] = inv.Bools["persist-sessions"]
	}
	if inv.Supplied["messaging"] {
		params["messaging"] = inv.Bools["messaging"]
	}
	if inv.Supplied["delegation"] {
		params["delegation"] = inv.Bools["delegation"]
	}
	if launchWrapper := launchWrapperFlag(inv.Events); len(launchWrapper) > 0 {
		params["launch_wrapper"] = []string(launchWrapper)
	}
	if timeout := inv.Ints["timeout"]; timeout > 0 {
		params["timeout"] = timeout
	}
	if maxRetries := inv.Ints["max-retries"]; maxRetries > 0 {
		params["max_retries"] = maxRetries
	}
	return params, nil
}

// launchWrapperFlag collects the repeatable --launch-wrapper argv prefix.
type launchWrapperFlag []string

// controlTail is the test seam for handleControlTail: it tails an already
// dialed client and returns the exit-code style result the tests assert on.
func controlTail(c *client.Client) int {
	if err := c.Subscribe(nil); err != nil && !errors.Is(err, client.ErrControlStopped) {
		fmt.Fprintf(os.Stderr, "avenor control: subscribe: %v\n", err)
		return 1
	}
	for ev := range c.Events() {
		data, _ := json.Marshal(ev.Raw)
		fmt.Println(string(data))
	}
	return 0
}
