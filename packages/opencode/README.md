# @dougbots/avenor-opencode

OpenCode plugin that registers avenor agent runs as tools in your OpenCode session. When you need a sub-agent to handle a well-defined task — write code, run tests, search a codebase — avenor operates in the background while you keep your session focused.

## Setup

Install the package alongside its peer dependency:

```bash
bun add @dougbots/avenor-opencode @opencode-ai/plugin@1.15.3
```

OpenCode 2 additionally loads the plugin definition shape directly from the default export, so no OpenCode 2 package is needed at runtime; OpenCode 1 hosts (1.18.29+) call the same entrypoint's `server()`.

You also need the `avenor` binary. Either add it to your `PATH` or set the `AVENOR_BIN` environment variable to its location.

```bash
# Option 1 — add to PATH (e.g. via mise, brew, or manual install)
which avenor

# Option 2 — explicit path
export AVENOR_BIN=~/.botfiles/bin/avenor
```

## Register the plugin

Add `@dougbots/avenor-opencode` to your OpenCode configuration. If you use a global config:

```json
// ~/.opencode.json
{
  "plugins": ["@dougbots/avenor-opencode"]
}
```

For a project-level config, add the same entry to `.opencode.json` in your repo root.

Once registered, the plugin exposes these tools that your OpenCode agent can call directly — no extra configuration required: `avenor_spawn`, `avenor_status`, `avenor_result`, `avenor_inspect`, `avenor_answer_permission`, `avenor_message`, `avenor_peers`, `avenor_events`, `avenor_kill`, `avenor_shutdown`, and `avenor_workflow`.

## Top-level peers on a hub

Enroll this node once with `avenor broker enroll` (or run `avenor broker init` on
the hub host). Each top-level OpenCode session then also registers a direct hub
peer from the node client config. Unless the process carries provisioned child
credentials, the plugin reads `broker_url` and `node_token` from the config and
registers an `opencode-*` peer. It writes the peer record under
`$AVENOR_HOME/peers/opencode/<session>/identity.json` and drains the hub inbox as
prompts into the session. `avenor_message` and `avenor_peers` combine the local
supervisor binding with the hub peer provider. Execution and lifecycle tools stay
on the local supervisor binding. If the local bind fails, replies still work
through the hub peer. See [Enrolling a node](../../docs/messaging.md#enrolling-a-node).

## Behaviour

When a run is dispatched with `avenor_spawn`, the plugin:

1. **Returns at once by default** — the tool dispatches the run and returns `run_id` immediately. The run's lifecycle transitions (a pending permission, done, failed) are pushed into the session's inbox and delivered as prompts, so the model is woken when the run needs it. `wait=true` opts into the blocking call, which shows live progress and returns at the run's first stopping point.
2. **Re-prompts on lifecycle transitions** — for a run the session spawned as the parent, the supervisor pushes the transition into the session's broker inbox and the plugin renders it (the completion text, or the pending permission with `avenor_answer_permission` instructions). When no parent route exists — the bind failed or the spawn targeted another supervisor, reported as `parent_warning` in the result — the plugin's own monitor prompts the session instead.
3. **Routes permissions** — when a sub-agent running under the `opencode-http` backend requests a permission, the plugin injects a re-prompt into the orchestrating session. The LLM can call `avenor_answer_permission` to respond; the normal permission dialog is also shown as a fallback.
4. **Formats results** — OpenCode returns concise, bounded prose in its shared `output` for `avenor_status`, `avenor_result`, `avenor_answer_permission`, `avenor_message`, `avenor_peers`, `avenor_events`, `avenor_inspect`, and `avenor_shutdown`. Structured metadata stays in host/session state.
5. **Publishes its own finished turn** — each conversation publishes its settled turns as its own bound run through the broker's peer last-message route, in per-conversation order, so a peer's `avenor_peers` `action: "last"` reads the conversation it names.
6. **Receives messages** — a bound conversation runs one `avenor feed broker`
   consumer, authenticated as the conversation's own run. Each feed record
   arrives as a prompt marked as another session's words, one record at a time
   in arrival order. A top-level session with a node client config also drains
   its hub peer inbox. The native title publishes as the run's harness name, so
   peers see the conversation's own name. With no native title, the conversation
   takes `opencode-<repo>` from its directory. It applies the same hostname and
   run-id-tail rule the Pi extension uses. See [messaging](../../docs/messaging.md#opencode-conversations).

MCP clients render their own results.

## View run transcripts in OpenCode 2

In an OpenCode terminal session, enter `/avenor` or select **Open Avenor Runs**
from the command palette. The read-only panel opens the transcript directly
when the session has one run. With several runs, press `r` to pick one.

The transcript follows new output until you scroll back. It shows recent
messages, tool activity, and the final result, when available. Within the panel,
press `f` for full screen or `Esc` to close it.

Only runs dispatched by the current conversation appear. Recent completed
runs remain available until the server plugin reloads or the plugin's shared
history evicts them. The panel does not load older runs from disk.

## Tools

### `avenor_spawn`

Dispatch an agent run in the current working directory.

**Push mode (default, `wait` omitted or `false`):** returns immediately with `run_id`. Lifecycle transitions arrive as inbox pushes; see [Behaviour](#behaviour). The result carries `parent_warning` when pushes are unavailable for the run.

**Blocking (`wait=true`):** the tool call shows live progress updates and returns a structured result when the run finishes or asks for a permission.

| Argument | Required | Description |
|---|---|---|
| `agent` | no | Agent name; omission uses the supplied model or runtime defaults |
| `prompt` | no | Prompt text |
| `prompt_file` | no | Path to a prompt file |
| `label` | no | Human-readable label for the run |
| `timeout` | no | Timeout duration (e.g. `3600s`, `30m`) |
| `model` | no | Model override |
| `thinking` | no | Run-level reasoning control; unsupported effective backends reject explicit values |
| `backend` | no | Backend override; direct mode defaults to Avenor's `opencode-acp` backend when omitted |
| `roster_file` | no | Path to a top-level roster map |
| `roster_entry` | no | Key within `roster_file` |
| `wait` | no | Block until the run settles or asks for a permission (default `false`) |
| `supervisor_id` | no | Reuse an existing supervisor by socket path |

The spawn's parent route is the conversation's own bound run, so it is passed
only when the spawn is routed to the supervisor holding that run — the default
singleton, or the same socket named explicitly. A spawn pointed at another
supervisor still runs there, without a parent route.

The working directory (`dir`) is injected automatically from your OpenCode session context — it is not a user-facing argument.

#### Direct and roster modes

Use `roster_file` plus `roster_entry` to select a complete identity. Every roster entry requires `backend` and at least one of `agent` or `model`; roster mode rejects direct `agent`, `model`, and `backend` overrides. Direct mode allows all three identity fields to be omitted independently, including backend-only selection. Roster mode does not apply the direct `opencode-acp` default.

```json
{
  "prompt": "Review the repository",
  "roster_file": "/repo/roster.json",
  "roster_entry": "reviewer",
  "wait": true
}
```

Roster entries carry `backend`, `agent`, `model`, and an optional `thinking` default; `system` is rejected. An explicit run-level `thinking` wins over the entry's, and is validated against the effective backend. A resumed session cannot change backend. The plugin passes `roster_file` as supplied, so an absolute path avoids ambiguity when the OpenCode process directory differs from the project directory.

### `avenor_status`

Get status of a specific run or all active runs. Use the compact `lifecycle` view for progress and pending permission checks; `full` remains the compatibility default.

| Argument | Required | Description |
|---|---|---|
| `run_id` | no | Specific run ID to query (omit for all runs) |
| `view` | no | Response detail: `lifecycle` or `full` (default) |
| `supervisor_id` | no | Reuse an existing supervisor by socket path |

### `avenor_result`

Wait for a run to finish and return its complete final output without transcript or event details. This is the output retrieval tool; `avenor_status` remains a lifecycle check.

| Argument | Required | Description |
|---|---|---|
| `run_id` | yes | Run ID to await |
| `wait` | no | Wait for a terminal result (default `true`) |
| `timeout` | no | Maximum time to wait (for example `30s` or `5m`) |
| `supervisor_id` | no | Reuse an existing supervisor by socket path |

A blocked run returns its pending permission instead of waiting forever. If this tool's own timeout expires, it returns the latest status with `ready: false` and `timed_out: true`.

### `avenor_inspect`

Use `avenor_inspect` to review a bounded snapshot. The snapshot includes transcript, completed and live tools, permissions, and final output. Use `avenor_events` when raw event records are required.

| Argument | Required | Description |
|---|---|---|
| `run_id` | yes | Run ID to inspect |
| `limit` | no | Max events to reduce into the snapshot |
| `after_seq` | no | Only include events after this sequence number |
| `supervisor_id` | no | Reuse an existing supervisor by socket path |

### `avenor_answer_permission`

Answer a pending permission request. The `option_id` comes from the `pending_permission.options` array returned by `avenor_status`.

| Argument | Required | Description |
|---|---|---|
| `run_id` | yes | Run ID with the pending permission |
| `option_id` | yes | Option ID from `pending_permission.options` |
| `request_id` | no | Request ID (auto-discovered if omitted) |
| `supervisor_id` | no | Reuse an existing supervisor by socket path |

### `avenor_message`

Tell, ask, reply to, resume or withdraw a message between runs, or deliver a control reply. Every action is explicit and every result states whether a failed ask can still be withdrawn.

| `action` | Required fields | What it does |
|---|---|---|
| `tell` | `target`, `message` | Deliver a message without creating an ask edge |
| `ask` | `target`, `message`, optional `timeout_ms` | Deliver a message and wait for a reply |
| `reply` | `reply_to`, `message` | Answer an inbound message. An ask this surface received is answered through its claim; a tell is routed back to its sender by the broker. A message id with no route reports `edge-absent` |
| `resume` | `target`, `message`, optional `label`, `idempotency_key` | Resume a completed run from its persisted session |
| `withdraw` | `message_id` | Withdraw a pending ask |
| `control_reply` | `target`, optional `payload` | Deliver a control reply where the provider supports it |

`target` is a run id, a peer label, or `"self"`. For `tell` and `ask` only, `"parent"` addresses the run that spawned you. Omit `node` with `"parent"`. `timeout_ms` must be an integer no greater than the shared ask cap. This tool does not take `supervisor_id`; it is bound to the default supervisor.

A conversation speaks as its own bound run, not the supervisor: `tell`, `ask`, `reply` and `withdraw` route as the conversation, `resume` stays owner-only, and `control_reply` has no supported surface here. A reply is answered through the feed's claim store — an ask this conversation's feed delivered is answerable, a second reply reports `edge-absent`.

The tool's structured metadata is the shared contract object in snake_case (`action`, `outcome`, `text`, and `message_id`, `run_id`, `label`, `reply`, `sentinel_file`, `on_event` when the outcome carries them), the same fields the MCP hosts return.

### `avenor_peers`

List the visible agent sessions, rename a run, read a run's last agent message, publish this session's working-on blurb, or search peers by keyword.

| `action` | Fields | What it does |
|---|---|---|
| `list` (default) | — | List the visible peers |
| `rename` | `name`, optional `session_id` | Change a display name, self by default |
| `last` | `target` | Read the target's last agent message with its stop reason |
| `update` | optional `working_on` | Publish, replace or clear this session's working-on blurb; omitted or empty clears it |
| `search` | at least one of `query`, `repo`, `harness` | List peers whose label or working-on blurb contains `query`, whose working directory contains `repo`, and whose backend is `harness`, all case-insensitive |

`last` is read-only and returns the shared empty result when the target has no completed turn yet. `target` accepts a run id, a label, or `"self"`. The structured metadata is `{peers}`, `{renamed}`, `{last}`, `{updated}` or `{search}` in snake_case, the same object the MCP hosts return.

### `avenor_events`

Read events from a run, optionally filtered by type. Returns the last N events.

| Argument | Required | Description |
|---|---|---|
| `run_id` | yes | Run ID to read events from |
| `types` | no | Filter by event type (array of strings) |
| `limit` | no | Max events to return (default 50) |
| `supervisor_id` | no | Reuse an existing supervisor by socket path |

### `avenor_kill`

Terminate a run without shutting down the supervisor. Other runs and the supervisor itself keep running.

| Argument | Required | Description |
|---|---|---|
| `run_id` | yes | Run ID or label of the run to terminate |
| `supervisor_id` | no | Supervisor ID for multi-supervisor mode |

### `avenor_workflow`

Drive a durable workflow instance. One `action` selects the verb; every action takes an optional `supervisor_id` for multi-supervisor mode. Read-only actions need no permission; `gate`, `complete` and `cancel` keep their authority checks.

| Action | Arguments | Purpose |
|---|---|---|
| `status` | `workflow_id` | Lightweight instance status |
| `inspect` | `workflow_id` | Full instance detail |
| `events` | `workflow_id`, `after_seq`, `limit` | The instance's log events |
| `wait` | `workflow_id`, `timeout` | Wait for a terminal state or a timeout |
| `ready` | `controller_id`, `limit` | Claimable auto-dispatch candidates; grants no lease |
| `controller_status` | `controller_id` | One controller's status with an advisory candidate count, or a summary list without it |
| `gate` | `workflow_id`, `node_id`, `gate_id`, `activation_id`, `operation`, and the operation's fields | Record a gate decision on a parked `awaiting_gate` activation |
| `complete` | `workflow_id`, `node_id`, `activation_id`, `attempt_id`, `lease_id`, `owner_token`, `outcome`, `outputs`, `artifacts` | Complete a machine/external handoff activation |
| `cancel` | `workflow_id`, `actor`, `reason` | Cancel the whole instance (terminal `canceled`) |

The underlying control methods are in [`docs/control-protocol.md`](../../docs/control-protocol.md).

### `avenor_shutdown`

Shut down the avenor supervisor process and clean up temp files. Call this when you are done delegating work or if the supervisor has crashed.

| Argument | Required | Description |
|---|---|---|
| `supervisor_id` | no | Supervisor to shut down (defaults to the singleton) |
| `force` | no | Force shutdown instead of graceful |

A shutdown names one supervisor. Naming another one leaves this plugin's bound
conversations, their feeds and their credentials alone; only a shutdown of the
supervisor a conversation is bound to drops it.

## Typical workflows

**Push mode (default):**
```
1. avenor_spawn × N         →  each returns run_id immediately
2. (child transitions)      →  supervisor pushes waiting/done/failed into this session's inbox;
                               the plugin renders the notice as a prompt
3. avenor_answer_permission →  when a push reports a pending permission
4. avenor_result            →  after a done push, retrieve the complete final output
5. avenor_message           →  optionally iterate with action "resume"
6. avenor_shutdown          →  clean up when finished
```

**Blocking (`wait=true`):**
```
1. avenor_spawn            →  tool call shows live progress, blocks until done
2. (avenor_answer_permission  →  if a permission is routed to this session mid-run)
3. tool call returns       →  completion preview with status + session_id
4. avenor_result           →  retrieve the complete final output when needed
5. avenor_message          →  optionally iterate with action "resume"
6. avenor_shutdown         →  clean up when finished
```

## Dependencies

- **Peer:** `@opencode-ai/plugin` v1.15.3 (the runtime that host agents use to mount plugins)
- **Dependencies:** `@opentui/solid` 0.7.0 and `solid-js` 1.9.12. They must stay declared so the plugin loads, but the `./tui` part must not bind to them: inside an npm install the plugin's files live under `node_modules`, where OpenCode's loader neither rewrites bare specifiers nor runs the Solid transform, so a bare `solid-js` import would bind a second Solid runtime and the panel would render once and never update. `src/tui.tsx` therefore imports the host's runtime through the loader's virtual module ids — see the note at the top of that file before touching it. (They must remain ordinary dependencies rather than peers: OpenCode's installer is npm/arborist, and declared UI peers interact badly with the engine-aware placement of `@opencode-ai/plugin`'s optional `@opentui/core` peer (`@opentui/core` 0.7.0 needs Node >=26.4.0, so npm steers the optional range to an old 0.5.10 and the required peer cannot be placed). `@opentui/core` itself arrives transitively at the exact version `@opentui/solid` pins.)
- **Host-provided:** `@opencode/plugin` is resolved to the OpenCode host's own module instances at load time and is deliberately not declared — a copy in the flat plugin install tree clashes with the host's `effect` version.

`src/tui.tsx` ships as raw source (no build step covers it), contains no JSX syntax, and reaches the host runtime only through the `opentui:runtime-module:*` ids declared in `src/runtime-modules.d.ts`. Re-adding JSX syntax or bare `solid-js` / `@opentui/*` imports there reintroduces the frozen panel with no local signal — typecheck and tests stay green. (anomalyco/opencode#39986)
- **Binary:** `avenor` must be available on `PATH` or at `AVENOR_BIN` (checked at first tool invocation, not at plugin load time)
