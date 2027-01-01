package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/sdougbrown/avenor/internal/escalationbridge"
	clicontract "github.com/sdougbrown/cli-contract"
)

// escalationBridgeOptions parses the bridge's strict contract durations and
// builds its runtime options. Every duration flag rejects empty, zero,
// negative, and non-<integer><s|m|h> spellings with a usage error.
func escalationBridgeOptions(inv clicontract.Invocation) (escalationbridge.Options, error) {
	wait, err := escalationbridge.ParseDuration(inv.Flags["wait"])
	if err != nil {
		return escalationbridge.Options{}, usageErrorf("avenor escalation-bridge: --wait: %v", err)
	}
	gateTimeout, err := escalationbridge.ParseDuration(inv.Flags["gate-timeout"])
	if err != nil {
		return escalationbridge.Options{}, usageErrorf("avenor escalation-bridge: --gate-timeout: %v", err)
	}
	poll, err := escalationbridge.ParseDuration(inv.Flags["poll"])
	if err != nil {
		return escalationbridge.Options{}, usageErrorf("avenor escalation-bridge: --poll: %v", err)
	}
	return escalationbridge.Options{
		SocketPath:   inv.Flags["socket"],
		WorkflowID:   inv.Flags["workflow-id"],
		WebhookURL:   inv.Flags["webhook-url"],
		DecisionDir:  inv.Flags["decision-dir"],
		TemplatePath: inv.Flags["template"],
		Wait:         wait,
		GateTimeout:  gateTimeout,
		Poll:         poll,
	}, nil
}

// handleEscalationBridge runs the bridge until the workflow turns terminal or a
// SIGINT/SIGTERM cancels its context. A signal exits 130 after the bridge has
// closed its control client and logged the interruption.
func handleEscalationBridge(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	opts, err := escalationBridgeOptions(inv)
	if err != nil {
		return nil, err
	}
	runCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	opts.Log = func(message string) { fmt.Fprintln(stderr, message) }
	runErr := escalationbridge.Run(runCtx, opts)
	if runCtx.Err() != nil && (runErr == nil || errors.Is(runErr, context.Canceled)) {
		opts.Log("bridge: interrupted")
		return exitCode(130), nil
	}
	if runErr != nil {
		return nil, fmt.Errorf("avenor escalation-bridge: %w", runErr)
	}
	return exitCode(0), nil
}
