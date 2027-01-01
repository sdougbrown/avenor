package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sdougbrown/avenor/internal/bridge"
	"github.com/sdougbrown/avenor/internal/mcpserver"
	clicontract "github.com/sdougbrown/cli-contract"
)

func handleBridge(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	host := inv.Flags["host"]
	if inv.Supplied["host"] && !bridge.ValidHost(host) {
		return nil, usageErrorf("avenor bridge: --host must be pi, opencode or dsh")
	}
	if err := mcpMaxWaitError(inv.Durations["max-wait"]); err != nil {
		return nil, usageErrorf("avenor bridge: %v", err)
	}
	_, policy, err := resolveMCPLaunchWrapperPolicy(inv.Flags["mcp-launch-wrapper-policy"])
	if err != nil {
		return nil, fmt.Errorf("avenor bridge: launch wrapper policy: %w", err)
	}
	ignoreSIGPIPE()
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	bridge.Serve(ctx, os.Stdin, os.Stdout, host, mcpserver.CoreOptions{
		SupervisorSocket:           inv.Flags["supervisor-socket"],
		NoAutostart:                inv.Bools["no-autostart"],
		IdleTimeout:                orDefault(inv.Durations["idle-timeout"], 30*time.Minute),
		MaxWait:                    inv.Durations["max-wait"],
		MCPLaunchWrapperPolicyPath: policy,
		Stderr:                     stderr,
	})
	return nil, nil
}
