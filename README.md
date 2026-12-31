# Avenor

Most agent harnesses let you call one layer of sub-agents. That's normally all you need. For large projects it stops being enough. (I hit the ceiling.)

Avenor runs teams of agents across the machines you own and the harnesses you already pay for. That means Claude Code, Codex, Antigravity, OpenCode, Pi, poo, and the rest. The agents talk to each other. When one needs permission, the question goes upstream to whoever is supervising instead of stalling the run. The whole thing keeps going after you close the laptop. Your sub-agents can spawn sub-agents. Let your horses run wild!

The way I organize it: a "jockey" agent that is write-restricted, so it has to spawn "horse" or "mule" sub-agents for anything that touches files. An amusing pattern, and it keeps the implementers from wandering off. Each layer narrows the prompt, so the agent holding the keyboard only sees the part it needs.

## What's underneath

- **Spawn, await, result.** Start a child run on any backend, wait for it to need attention or finish, read its complete final reply. This is the whole dispatch loop, and it works the same whichever harness is on the other end. See [CLI reference](docs/cli.md) and [backends](docs/backends.md).
- **Peer messaging and groups.** Sessions find each other and `tell` or `ask` across machines. They can also share a group: a message board with a roster and a pinned summary that one owner keeps current. See [messaging](docs/messaging.md) and [peer groups](docs/groups.md).
- **Permission brokering.** A backend can ask for approval mid-run. Avenor's job is to broker that request to a parent, a file, or a human without turning the harness into a blocking prompt. See [permission handler](docs/permission-handler.md).
- **The hub.** A broker joins sessions and supervisors on different machines into one peer view. See [Join a hub](#join-a-hub).
- **Durable supervisors.** `avenor stable` holds many child runtimes under one control socket and outlives any single agent. See [stable](docs/stable.md) and [control protocol](docs/control-protocol.md).
- **Workflows.** A workflow splits work into stages, each an attempt, and the kernel only completes a stage when its declared evidence exists. A model that skips a stage and claims it ran fails instead of passing on its own say-so. Stages, gates, and progress live in a durable store, so they survive agent and supervisor replacement. See [workflows](docs/workflow.md), the [workflow controller](docs/workflow-controller.md), and [human gate escalation](docs/escalation.md).

## Run, loop, team, or workflow

| You have | Use | It guarantees |
| --- | --- | --- |
| One task, and you'll check the result yourself | `avenor run` | One run, an event log, a sentinel when it settles. |
| Build once, then test, review, fix until clean | [Loop](docs/loop.md) | Phases repeat until one exits, aborts, or hits `max_iterations`. |
| Independent work that fans out, then needs reconciling | [Team](docs/team.md) | Parallel agents, each owning a task, then a post phase to collect. |
| Stages that can't be skipped and must survive a crash | [Workflow](docs/workflow.md) | A stage completes only when its declared evidence exists. Gates can wait on CI or a human. Progress is durable. |

Each step down that table adds state to keep and rules to learn. Start at the top.

## Install

An agent can do this for you. Hand it this page and tell it to install Avenor. The CLI is mostly meant for the agent anyway. (Hilariously, you're the secondary user.)

```bash
# Homebrew (macOS)
brew install sdougbrown/tap/avenor

# mise (macOS & Linux)
mise use -g github:sdougbrown/avenor

# Install script (macOS & Linux)
curl -fsSL https://avenor.douggo.com/install.sh | sh

# Go
go install github.com/sdougbrown/avenor/cmd/avenor@latest
```

Binaries, `.deb`, and `.rpm` packages are on [GitHub Releases](https://github.com/sdougbrown/avenor/releases/latest).

Then give your harness the plugin. It bundles the MCP server (`avenor mcp`) and the orchestration skills (`avenor-orchestrate`, `avenor-groups`, `avenor-workflow`), so the agent doesn't have to find the tools itself. Start a new session afterward; plugins load at session start.

```bash
# Claude Code
claude plugin marketplace add sdougbrown/avenor
claude plugin install avenor@avenor

# Codex
codex plugin marketplace add sdougbrown/avenor
codex plugin add avenor@avenor
```

Plugin guides: [Claude Code](docs/claude-plugin.md), [Codex](docs/codex-plugin.md), [Antigravity](docs/agy-plugin.md).

### MCP without the plugin

Any MCP client can run the Go-native server. No Node or Bun needed:

```json
{
  "mcpServers": {
    "avenor": {
      "command": "avenor",
      "args": ["mcp"]
    }
  }
}
```

[docs/mcp.md](docs/mcp.md) covers the HTTP transport and every tool. Separate `@dougbots/avenor-*` packages provide harness integrations (Pi, OpenCode, DSH, and the escalation bridge).

A template pack in [`templates/`](templates/) covers the dispatch matrix: Claude Code to an OpenCode jockey, Claude Code to Codex, and Codex to an OpenCode jockey. Each folder has agent prompts, permission boundaries, and dispatch skills to adapt.

## One night, three issues

Say you have three issues in [poo](https://github.com/sdougbrown/poo). Each runs as its own pipeline: assess, plan, harden the plan, execute stage by stage, review, correct, open draft PRs. One coordinator session starts them, and you go to bed.

- Around two in the morning the coordinator hits a provider limit and goes dormant. A second session notices, joins the group, reads the campaign's state files, and takes over. Nothing is lost because the state lives in files, not in a transcript.
- That relief session runs 117 of the campaign's 136 runs. It applies the decision policy on its own and parks the two calls it can't own on a pending list.
- The original coordinator wakes up to hours-old completions. It checks the files, finds a live manager, and steps back instead of becoming a second writer.
- In the morning the returning session becomes a liaison and moves into a chat room. The campaign logs 28 decisions in all. The agents make most of them under the policy. The ones that need you, you answer from your phone, and the liaison relays them to the manager.

That night happened, on [poo issues #865–#867](https://github.com/sdougbrown/poo/issues/865).

No single agent was clever here. The state was durable, the writer was singular, and groups and messages carried the rest.

## Join a hub

A hub broker connects top-level sessions on different machines and includes local supervisors in the same peer view. On the hub host, create a profile and start it:

```bash
avenor broker init --addr 127.0.0.1:8787 --advertise-url https://hub.example.com
avenor broker run
```

On each additional node, request pairing:

```bash
avenor broker enroll --url https://hub.example.com
```

The client prints a pairing code and waits. Accept it on the hub with `avenor broker accept <CODE>`. Run `avenor broker pending` to list pending requests, or `avenor broker accept --batch` to accept several nodes. After enrollment, these read the node client config and join the hub automatically:

- `avenor stable` and autostarted supervisors
- the Pi extension
- the OpenCode plugin
- the Claude Code, Codex, and Antigravity plugin hooks

See [Broker profiles](docs/messaging.md#broker-profiles-and-node-client-config) and [Enrolling a node](docs/messaging.md#enrolling-a-node).

## Control sockets

A run can expose a Unix-domain control socket. While the run works, another process can use the socket to inspect status, tail events, answer permissions, cancel, or steer it:

```bash
avenor run \
  --control-socket /tmp/avenor.sock \
  --prompt "List the files in this directory and exit." \
  --on-event /tmp/events.ndjson \
  --sentinel-file /tmp/done.env

avenor control --socket /tmp/avenor.sock status
avenor control --socket /tmp/avenor.sock tail
avenor control --socket /tmp/avenor.sock prompt "Continue with the next step"
avenor control --socket /tmp/avenor.sock cancel
```

For long-lived orchestration, `avenor stable` supervises many child runtimes:

```bash
avenor stable --control-socket /tmp/avenor-stable.sock

avenor control --socket /tmp/avenor-stable.sock spawn \
  --prompt "Review PR #42" \
  --dir /repo/A \
  --label review-42

avenor control --socket /tmp/avenor-stable.sock list
avenor control --socket /tmp/avenor-stable.sock prompt "Continue" rt_1
avenor control --socket /tmp/avenor-stable.sock cancel rt_1
avenor control --socket /tmp/avenor-stable.sock shutdown graceful
```

The socket also speaks newline-delimited JSON-RPC 2.0. See [control protocol](docs/control-protocol.md) and [stable](docs/stable.md).

## Permissions, loops, and events

- **Permissions.** When a backend forwards tool approval through ACP `session/request_permission`, point `--permission-handler file:<path>` at a file. Avenor writes the request there and `avenor answer --option <id> <path>` writes the response back atomically. See [permission handler](docs/permission-handler.md).
- **Loops.** `avenor run --loop-file loop.json --auto-approve --sentinel-file run.done` runs the phases in a config. Phases emit `<|workflow: exit | label|>` to finish clean or `<|workflow: abort | reason|>` to escalate. See [loop](docs/loop.md).
- **Events.** Every run writes a typed NDJSON event log; `avenor watch --follow --classify /tmp/events.ndjson` tails and classifies it. See [events](docs/events.md) and [watch](docs/watch.md).

## Backends

`opencode-acp` (default), `opencode-http`, `codex-app-server`, `agy`, `gemini-acp`, `cursor-acp`, `dsh`, `fx`, `pi`, `claude`, and `poo`. Pass `--backend` to choose. See [backends](docs/backends.md).

## Development

This repo is Go-first, with a small JS workspace for package integrations. `mise` is the convenience layer for common local tasks; it wraps the underlying `go` and `bun` CLI commands rather than replacing them.

```bash
mise run build       # Go binary + JS packages
mise run test        # Go tests + JS typecheck + JS package tests

mise run go-build    # Go binary only
mise run go-test     # Go tests only
mise run js-build    # JS packages only
mise run js-typecheck # tsc --noEmit across the JS packages
mise run js-test     # JS tests only
```

The direct equivalents are still ordinary commands such as `go build -o avenor ./cmd/avenor`, `go test ./...`, `bun run build`, and `bun run test`.

## Name

*Avenor* is the chief stable officer of a king, a nod to the horse/mule/groom/jockey vocabulary already used in agent orchestration frameworks.

Someone still has to clean out the stables, but at least the naming keeps the chore list from bolting.
