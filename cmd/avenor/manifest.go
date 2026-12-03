package main

import (
	"context"
	"fmt"
	"io"

	"github.com/sdougbrown/avenor/internal/manifest"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/token"
	clicontract "github.com/sdougbrown/cli-contract"
)

// sessionIDReference is poo's scoped environment reference to the session's own
// id. A manifest stays conversation-agnostic: the runtime that loads it
// resolves the reference for the session executing the entry.
const sessionIDReference = "session:id"

// manifestCommand declares the two canonical manifests a host session attaches
// to. They are printed as JSON, so a host registers them without copying argv.
func manifestCommand() *clicontract.Command {
	return &clicontract.Command{
		Name:  "manifest",
		Short: "print the canonical feed and CLI-registry manifests",
		Subcommands: []*clicontract.Command{
			{
				Name:  "feed",
				Short: "print the feed manifest",
				Flags: append(manifestAttachmentFlags(),
					clicontract.Flag{Name: "parent-broker-env", Kind: clicontract.Bool, Usage: "add AVENOR_PARENT_BROKER_URL and AVENOR_PARENT_BROKER_TOKEN to the feed's environment for a top-level session joining an outer broker"},
					clicontract.Flag{Name: "lock-dir", Kind: clicontract.String, Usage: "feed lock directory; omitted uses avenor feed broker's default"},
					clicontract.Flag{Name: "asks-dir", Kind: clicontract.String, Usage: "inbound ask claim directory; omitted uses avenor feed broker's default"},
				),
				InputRules: manifestAttachmentRules(),
				Handle:     handleManifestFeed,
			},
			{
				Name:  "cli-registry",
				Short: "print the CLI-registry manifest",
				Flags: append(manifestAttachmentFlags(),
					clicontract.Flag{Name: "delegation", Kind: clicontract.Bool, Usage: "include the spawn, status, await, result and answer permission entries alongside avenor_message"},
					clicontract.Flag{Name: "asks-dir", Kind: clicontract.String, Usage: "inbound ask claim directory for avenor_message; omitted uses its default"},
				),
				InputRules: manifestAttachmentRules(),
				Handle:     handleManifestCLIRegistry,
			},
		},
	}
}

// manifestAttachmentFlags are the flags both manifests share: how the entries
// reach a supervisor, and which executable they invoke.
func manifestAttachmentFlags() []clicontract.Flag {
	return []clicontract.Flag{
		{Name: "bind-host", Kind: clicontract.String, Usage: "native host whose conversation the entries serve; emits AVENOR_BIND_HOST and AVENOR_BIND_SESSION"},
		{Name: "broker-env", Kind: clicontract.Bool, Usage: "attach the entries through AVENOR_BROKER_URL, AVENOR_RUN_ID and AVENOR_BROKER_TOKEN instead of bind coordinates"},
		{Name: "socket", Kind: clicontract.String, Usage: "control socket the entries target instead of one derived from the bind coordinates"},
		{Name: "executable", Kind: clicontract.String, Usage: "executable the emitted commands invoke", Default: "avenor"},
	}
}

// manifestAttachmentRules refuse a call that names neither attachment or both:
// the entries reach one supervisor exactly one way.
func manifestAttachmentRules() []*clicontract.Rule {
	either := clicontract.Or(clicontract.Truthy("bind-host"), clicontract.Truthy("broker-env"))
	return []*clicontract.Rule{
		clicontract.EnabledOn("bind-host", either, "--bind-host or --broker-env is required"),
		clicontract.EnabledOn("broker-env", either, "--bind-host or --broker-env is required"),
		clicontract.EnabledOn("bind-host", clicontract.Not(clicontract.Truthy("broker-env")), "--bind-host and --broker-env are mutually exclusive"),
		clicontract.EnabledOn("broker-env", clicontract.Not(clicontract.Truthy("bind-host")), "--bind-host and --broker-env are mutually exclusive"),
	}
}

// handleManifestFeed prints the feed manifest.
func handleManifestFeed(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	env, socketFlag, err := manifestAttachment(inv, "avenor manifest feed")
	if err != nil {
		return nil, err
	}
	if inv.Bools["parent-broker-env"] {
		env[token.EnvBrokerParentURL] = "env:" + token.EnvBrokerParentURL
		env[token.EnvBrokerParentToken] = "env:" + token.EnvBrokerParentToken
	}
	command := []string{manifestExecutable(inv), "feed", "broker"}
	command = appendManifestFlag(command, socketFlag)
	command = appendManifestFlag(command, flagValue("lock-dir", inv.Flags["lock-dir"]))
	command = appendManifestFlag(command, flagValue("asks-dir", inv.Flags["asks-dir"]))
	feed, err := manifest.RenderFeed(manifest.Spec{FeedCommand: command, FeedEnv: env})
	if err != nil {
		return nil, fmt.Errorf("avenor manifest feed: %w", err)
	}
	return rawOutput(feed), nil
}

// handleManifestCLIRegistry prints the CLI-registry manifest.
func handleManifestCLIRegistry(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	env, socketFlag, err := manifestAttachment(inv, "avenor manifest cli-registry")
	if err != nil {
		return nil, err
	}
	executable := manifestExecutable(inv)
	message := []string{executable, "message"}
	message = appendManifestFlag(message, socketFlag)
	message = appendManifestFlag(message, flagValue("asks-dir", inv.Flags["asks-dir"]))
	spec := manifest.Spec{
		MessageCommand: message,
		MessageEnv:     env,
		Delegation:     inv.Bools["delegation"],
		DelegationEnv:  env,
	}
	spec.SpawnCommand = appendManifestFlag([]string{executable, "spawn"}, socketFlag)
	spec.StatusCommand = appendManifestFlag([]string{executable, "status"}, socketFlag)
	spec.AwaitCommand = appendManifestFlag([]string{executable, "await"}, socketFlag)
	spec.AwaitCommand = append(spec.AwaitCommand, "--until=done", "--print-output", "--format=json", "--timeout=35m")
	spec.ResultCommand = appendManifestFlag([]string{executable, "result"}, socketFlag)
	spec.AnswerCommand = appendManifestFlag([]string{executable, "control"}, socketFlag)
	spec.AnswerCommand = append(spec.AnswerCommand, "answer-child-permission")
	registry, err := manifest.RenderRegistry(spec)
	if err != nil {
		return nil, fmt.Errorf("avenor manifest cli-registry: %w", err)
	}
	return rawOutput(registry), nil
}

// manifestAttachment resolves the one attachment a manifest names into the
// environment its entries run with, plus the socket flag they carry when the
// caller fixed one.
func manifestAttachment(inv clicontract.Invocation, command string) (map[string]string, string, error) {
	host := inv.Flags["bind-host"]
	brokerEnv := inv.Bools["broker-env"]
	switch {
	case host == "" && !brokerEnv:
		return nil, "", usageErrorf("%s: --bind-host or --broker-env is required", command)
	case host != "" && brokerEnv:
		return nil, "", usageErrorf("%s: --bind-host and --broker-env are mutually exclusive", command)
	}
	env := map[string]string{}
	if host != "" {
		env[runtime.EnvBindHost] = host
		env[runtime.EnvBindSession] = sessionIDReference
	} else {
		for _, name := range []string{runtime.EnvBrokerURL, runtime.EnvBrokerRunID, runtime.EnvBrokerToken} {
			env[name] = "env:" + name
		}
	}
	socketFlag := flagValue("socket", inv.Flags["socket"])
	return env, socketFlag, nil
}

// manifestExecutable is the executable the emitted commands invoke.
func manifestExecutable(inv clicontract.Invocation) string {
	return orDefault(inv.Flags["executable"], "avenor")
}

// flagValue renders one optional flag argument, or "" when the value is unset.
func flagValue(name, value string) string {
	if value == "" {
		return ""
	}
	return "--" + name + "=" + value
}

// appendManifestFlag appends a flag argument unless it is unset.
func appendManifestFlag(command []string, flag string) []string {
	if flag == "" {
		return command
	}
	return append(command, flag)
}
