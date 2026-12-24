package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/sdougbrown/avenor/internal/admission"
	"github.com/sdougbrown/avenor/internal/brokeradmin"
	"github.com/sdougbrown/avenor/internal/stable"
	"github.com/sdougbrown/avenor/internal/token"
	"github.com/sdougbrown/cli-contract"
)

// newSupervisorFn is the supervisor constructor used by handleStable. Tests
// patch it to capture the Config without relying on Run's side effects.
var newSupervisorFn = stable.NewSupervisor

// handleStable runs the supervisor until it exits; the supervisor owns
// signal handling and returns the process exit code.
func handleStable(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	controlSocket := inv.Flags["control-socket"]
	if controlSocket == "" {
		return nil, usageErrorf("avenor stable: --control-socket is required")
	}
	idempotencyCapacity := inv.Ints["idempotency-capacity"]
	if idempotencyCapacity <= 0 {
		return nil, usageErrorf("avenor stable: --idempotency-capacity must be greater than 0")
	}

	credential := inv.Flags["broker-parent-token"]
	if credential == "" {
		credential = os.Getenv(token.EnvBrokerParentToken)
	}
	parentURL := inv.Flags["broker-parent-url"]
	if parentURL == "" {
		parentURL = strings.TrimSpace(os.Getenv(token.EnvBrokerParentURL))
	}
	advertiseURL := inv.Flags["broker-advertise-url"]
	if advertiseURL == "" {
		advertiseURL = os.Getenv(token.EnvBrokerAdvertiseURL)
	}
	observerToken := inv.Flags["broker-observer-token"]
	if observerToken == "" {
		observerToken = os.Getenv(token.EnvBrokerObserverToken)
	}
	operatorToken := inv.Flags["broker-operator-token"]
	if operatorToken == "" {
		operatorToken = os.Getenv(token.EnvBrokerOperatorToken)
	}
	if parentURL == "" && credential == "" {
		if client, ok, err := brokeradmin.LoadClientOptional(brokeradmin.DefaultClientConfigPath()); err != nil {
			fmt.Fprintf(stderr, "avenor stable: ignoring client config: %v\n", err)
		} else if ok {
			selfURLs := make([]string, 0, 2)
			if brokerAddr := strings.TrimSpace(inv.Flags["broker-addr"]); brokerAddr != "" {
				selfURLs = append(selfURLs, "http://"+brokerAddr)
			}
			if advertiseURL != "" {
				selfURLs = append(selfURLs, advertiseURL)
			}
			self := false
			for _, candidate := range selfURLs {
				if brokeradmin.SameBrokerURL(client.BrokerURL, candidate) {
					self = true
					break
				}
			}
			if !self {
				parentURL = client.BrokerURL
				credential = client.NodeToken
			}
		}
	}
	if parentURL != "" && credential == "" {
		return nil, usageErrorf("avenor stable: %s or --broker-parent-token must be set when %s or --broker-parent-url supplies a parent broker URL",
			token.EnvBrokerParentToken, token.EnvBrokerParentURL)
	}

	startup, err := prepareSupervisorStartup(controlSocket, inv.Flags["mcp-launch-wrapper-policy"])
	if err != nil {
		return nil, fmt.Errorf("avenor stable: %w", err)
	}

	sup := newSupervisorFn(stable.Config{
		ControlSocket:              controlSocket,
		TombstoneFile:              startup.TombstoneFile,
		HTTPDebug:                  inv.Flags["http-debug"],
		MaxRuntimes:                inv.Ints["max-runtimes"],
		MaxTreeBudget:              inv.Ints["max-tree-budget"],
		IdempotencyCapacity:        idempotencyCapacity,
		TreeBudgetFile:             startup.TreeBudgetFile,
		IdleTimeout:                inv.Durations["idle-timeout"],
		ShutdownTimeout:            inv.Durations["shutdown-timeout"],
		ParkedRuntimeTimeout:       inv.Durations["parked-timeout"],
		WorkflowLeaseSweepInterval: inv.Durations["lease-sweep-interval"],
		PermissionClaimTimeout:     inv.Durations["permission-claim-timeout"],
		WorkflowRoot:               inv.Flags["workflow-root"],
		WorkflowAdapterDir:         inv.Flags["workflow-adapter-dir"],
		WorkflowControllerDir:      inv.Flags["workflow-controller-dir"],
		MCPLaunchWrapperPolicy:     startup.MCPLaunchWrapperPolicy,
		BrokerParentURL:            parentURL,
		BrokerParentToken:          credential,
		BrokerAddr:                 inv.Flags["broker-addr"],
		BrokerAdvertiseURL:         advertiseURL,
		BrokerObserverToken:        observerToken,
		BrokerOperatorToken:        operatorToken,
	})
	return runSupervisor(sup, startup.TreeBudgetFile), nil
}

type supervisorStartup struct {
	TreeBudgetFile         string
	TombstoneFile          string
	MCPLaunchWrapperPolicy *stable.MCPLaunchWrapperPolicy
}

// prepareSupervisorStartup performs the process-level scaffolding shared by
// `avenor stable` and `avenor broker run`: inherit the tree budget, clear a
// stale tombstone, and load the MCP launch-wrapper policy.
func prepareSupervisorStartup(controlSocket, mcpPolicyFlag string) (supervisorStartup, error) {
	treeBudgetFile := os.Getenv(admission.EnvTreeBudget)
	tombstoneFile := controlSocket + ".dead"
	if err := os.Remove(tombstoneFile); err != nil && !os.IsNotExist(err) {
		return supervisorStartup{}, fmt.Errorf("remove stale tombstone: %w", err)
	}
	mcpPolicy, _, err := resolveMCPLaunchWrapperPolicy(mcpPolicyFlag)
	if err != nil {
		return supervisorStartup{}, fmt.Errorf("mcp launch wrapper policy: %w", err)
	}
	return supervisorStartup{
		TreeBudgetFile:         treeBudgetFile,
		TombstoneFile:          tombstoneFile,
		MCPLaunchWrapperPolicy: mcpPolicy,
	}, nil
}

// runSupervisor propagates the tree budget path when this process roots the
// tree and runs the supervisor to shutdown.
func runSupervisor(sup *stable.Supervisor, treeBudgetFile string) exitCode {
	if treeBudgetFile == "" {
		// Root: propagate the tree budget path to descendant processes.
		if p := sup.TreeBudgetPath(); p != "" {
			os.Setenv(admission.EnvTreeBudget, p)
		}
	}
	return exitCode(sup.Run())
}

// orDefault substitutes the fallback when the flag value is the zero value:
// declared defaults document intent, handlers apply them.
func orDefault[T comparable](v, fallback T) T {
	var zero T
	if v == zero {
		return fallback
	}
	return v
}
