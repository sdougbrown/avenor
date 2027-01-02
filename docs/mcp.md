# MCP server

Your MCP client needs to spawn Avenor runs and monitor them. `avenor mcp` is the canonical MCP server that gives your client these tools.

It's built into the Go binary—no Node, Bun, npm, or separate package needed.

```bash
avenor mcp
```

An autostarted supervisor uses the node client config as its default parent
link. An enrolled node's sessions can then join its hub without extra flags. See
[Enrolling a node](messaging.md#enrolling-a-node) and
[Linking a branch](messaging.md#linking-a-branch) for the addressability
requirements.

## Transports

### stdio

stdio is the default transport and is the best choice for most MCP clients.

```bash
avenor mcp
```

Example MCP host configuration:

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

If `avenor` is not on the host's `PATH`, use the absolute path:

```json
{
  "mcpServers": {
    "avenor": {
      "command": "/path/to/avenor",
      "args": ["mcp"]
    }
  }
}
```

### HTTP

HTTP transport uses MCP Streamable HTTP and is intended for local, long-lived clients.

```bash
MCP_AUTH_TOKEN="my-secret" avenor mcp --transport http
```

By default it binds to `127.0.0.1:3748`. HTTP requires a bearer token, supplied with either `MCP_AUTH_TOKEN` or `--auth-token`:

```bash
avenor mcp --transport http --addr 127.0.0.1:3748 --auth-token "my-secret"
```

Example MCP host configuration:

```json
{
  "mcpServers": {
    "avenor": {
      "url": "http://127.0.0.1:3748",
      "headers": {
        "Authorization": "Bearer my-secret"
      }
    }
  }
}
```

The HTTP server rejects non-loopback hosts and non-loopback browser origins. Keep it on loopback unless you are deliberately putting another authenticated local proxy in front of it.

## Typical workflow

When you (an LLM) are using this MCP server to automate work, a run moves
through a set of lifecycle states. Your supervision code must distinguish them
because each requires a different action.

### Run lifecycle states

| Status | Means | Next action |
|---|---|---|
| `running` | Agent is active; `pending_permission: true` may still interrupt it. | Answer permission if pending; otherwise keep waiting. |
| `done` (has output) | Agent finished and produced a result. Final output and file changes exist. | Report the outcome. |
| `done` (no output) | Agent finished without writing anything. It likely asked a clarifying question. | Inspect, then call `message` with `action: "resume"` and your answer. |
| `failed` | Agent hit an error mid-run. | Report the failure. |
| `timeout` | Run exceeded its timeout. | Report the timeout. |
| `killed` | Run was forcefully terminated. | Report the kill. |
| `waiting` (`pending_permission`) | Agent hit a tool approval gate. It is blocked mid-task. | Answer via `answer_permission`, then resume waiting. |

### Supervision approaches

**Option A: Blocking** — let `result` handle the loop:

```
spawn(agent="jockey", dir="/path/to/repo", prompt="fix the tests")
→ { "run_id": "...", "label": "...", "supervisor_id": "...", "await_command": "...", "wait_hint": "..." }

(An HTTP server omits `await_command`; its `wait_hint` guides a backgrounded `result` call instead.)

result(run_id="...")
→ { "status": "done", "ready": true, "output": "..." }

events(run_id="...")
→ { "events": [ { "type": "...", ... }, ... ] }

shutdown()
→ { "ok": true, "cleaned_up": [...] }
```

1. Call `spawn` with an agent name and repository path.
2. Call `result` to wait. It returns on terminal completion or a
   current pending permission. Answer the permission with
   `answer_permission`, then call `result` again.
3. Call `events` only when you need raw recent history.
4. Call `shutdown` when the session is done.

**Option B: Targeted waits** — use `status` when you need lifecycle
control without implementing a caller-side poll loop:

```
spawn(agent="jockey", dir="/path/to/repo", prompt="fix the tests")
→ { "run_id": "...", "label": "...", "supervisor_id": "...", "await_command": "...", "wait_hint": "..." }

(An HTTP server omits `await_command`; its `wait_hint` guides a backgrounded `result` call instead.)

status(run_id="...", wait_for="turn_complete", timeout="5m", view="lifecycle")
→ { "status": "done", "phase": "done" }
```

Each wait requires one `run_id`. The server polls internally at a fixed cadence.
A caller does not provide a poll interval. A wait returns when its condition is
met, when a current permission request appears, or when its timeout expires.

### What not to watch for

- **File changes alone.** An agent that ends its turn without writing anything
  has still ended its turn. Do not treat an empty working tree as "still
  running." Check `status` instead.
- **`session.end` alone.** A permission-blocked run never reaches
  `session.end`. Check `pending_permission` separately.

### Prompt a run

Call `prompt` with `run_id`, `prompt`, and an optional `mode` to prompt an ongoing
run. `steer` delivers into the active turn before its next model call.
`follow-up` (default) queues the next turn after the current one ends.
`interrupt` stops the current turn and runs this prompt next. The Pi, OpenCode,
and DeepSeek Harness plugins expose the same tool as `avenor_prompt`. The
delegation manifest exposes `avenor_prompt` to a nested poo child.

### Continue a run

Call `message` with `action: "resume"` when a `done` run needs more direction.
It spawns a new session continuing from the prior one. Treat the resumed run as
a new run through the same lifecycle. The existing `auto_approve` policy is
inherited, so approved runs remain unattended across continuation turns, and a
pi run's persisted-session choice is inherited so a persisted run stays
resumable.

A `failed` or permission-`blocked` run whose backend session persisted can also
be resumed: `resume` continues the recorded session instead of rebuilding
context from scratch. `timeout` and `killed` runs are not resumable.

### Progress notifications

This issue uses long-poll responses instead of MCP progress notifications. The
Go SDK exposes notification capability, but Claude Code host rendering and
useful progress semantics are not established. Wait correctness is independent
of notifications.

For background callers, a shell-side `avenor await` replaces log-tail monitors;
`result` remains the in-protocol equivalent.

## Supervisor lifecycle

By default, `avenor mcp` starts a private child supervisor:

```bash
avenor stable --control-socket <socket> --idle-timeout 30m
```

The socket defaults to `~/.avenor/sockets/avenor-mcp-<pid>.sock`. You can override it:

```bash
avenor mcp --control-socket ~/.avenor/sockets/avenor-mcp.sock
```

To connect to an existing supervisor instead of starting one:

```bash
avenor stable --control-socket /tmp/avenor-stable.sock
avenor mcp --supervisor-socket /tmp/avenor-stable.sock --no-autostart
```

`--supervisor-socket` disables autostart. `--no-autostart` requires `--supervisor-socket`.

The server reaches a supervisor as its owner, not anonymously. An autostarted child hands back its per-attempt identity token, and the server authenticates on the connection that proved it; an existing supervisor is reached by loading the record published beside its socket, binding the connection, and presenting the capability. Read-only calls that do not reuse that connection stay credential-free. See [Control Protocol → Owner Semantics](control-protocol.md#owner-semantics).

Tool arguments can only target a supervisor socket directly inside the sockets root (`AVENOR_HOME/sockets` when set, otherwise `~/.avenor/sockets`) with the `avenor-mcp-*.sock` naming; other paths are rejected with `invalid supervisorId`. The configured `--supervisor-socket` and the autostarted default are exempt. This mirrors the TypeScript core and prevents clients from pointing the server at an arbitrary local Unix socket.

## Flags

| Flag | Default | Description |
|---|---:|---|
| `--transport` | `stdio` | `stdio` or `http` |
| `--addr` | `127.0.0.1:3748` | HTTP bind address |
| `--auth-token` | `MCP_AUTH_TOKEN` | Bearer token required for HTTP |
| `--control-socket` | per-process socket | Socket path for the autostarted child supervisor |
| `--supervisor-socket` | none | Existing supervisor socket to connect to |
| `--no-autostart` | `false` | Require an existing supervisor |
| `--idle-timeout` | `30m` | Idle timeout for the autostarted child supervisor |
| `--allowed-host` | none | Exact hostname (case-insensitive) allowed to connect over HTTP; repeatable; loopback is always allowed |
| `--max-wait` | `25s` | Polling budget for blocking tools that name no timeout; an explicit `0` disables the budget, and a call's own timeout is honored within one status poll |
| `--auth-token-file` | none | Mode-0600 token file; precedence flag > file > `MCP_AUTH_TOKEN`; conflicts with `--auth-token` |
| `--bind-host` | none | Native host conversation this stdio server is bound to (requires `--bind-session`; `--bind-output-fd` optional) |
| `--bind-session` | none | Native session ID paired with `--bind-host` |
| `--bind-output-fd` | none | Optional inherited writable pipe descriptor (`>= 3`) receiving the conversation's bind JSON line before closing |

## Bound conversation inbox (`avenor://inbox`)

When launched on stdio with `--bind-host` and `--bind-session` (with or without `--bind-output-fd`), `avenor mcp` binds the conversation on its supervisor before serving and exposes the bound run's broker inbox as a subscribable MCP resource:

- **URI**: `avenor://inbox` (`application/json`)
- **Subscriptions**: Supported on both MCP `2025-11-25` (`resources/subscribe` / `resources/unsubscribe`) and MCP `2026-07-28` (`subscriptions/listen` with `resourceSubscriptions: ["avenor://inbox"]` and `notifications/cancelled`). On `2026-07-28`, one active listen per session is enforced; an overlapping listen for `avenor://inbox` on the same session is refused so the active subscription ID is not overwritten.
- **Lock & polling lifecycle**: The server acquires the shared per-(broker, run) advisory lock (`<StateHome>/feed-locks/<BrokerKey>.lock` via `durablefile.TryLock`) and starts polling only when a client subscribes, releasing the lock when the last subscriber unsubscribes, the transport reaches EOF, or the server closes. This prevents double-consumption with `avenor feed broker` (when both share the same state home / lock directory) and leaves `#696` hosts that pass `--bind-output-fd` and run `avenor feed broker` untouched when they do not subscribe.
- **Read & drain contract**: `resources/read` on `avenor://inbox` destructively drains all buffered messages in arrival order as:

```json
{
  "messages": [
    {
      "id": "msg_1",
      "from": "run_child",
      "text": "Should I drop the fallback?",
      "expects_reply": true,
      "answerable": true
    }
  ]
}
```

Empty reads return `{"messages":[]}`. Responses carry `ttlMs: 0` and `cacheScope: "private"` so modern clients do not cache drained batches. `text` is the raw broker message body; `expects_reply` reflects the broker ask bit, while `answerable` is `false` only when an ask lacked a stamped sender or ask-claim recording failed.
- **Client first-wake rule**: Install the `notifications/resources/updated` handler, wait for the `resources/subscribe` response (2025-11-25) or `notifications/subscriptions/acknowledged` notification (2026-07-28), perform one initial `resources/read("avenor://inbox")` drain, then drain on subsequent update notifications.
- **Backpressure & teardown**: The poller pauses further broker polls when the unread buffer reaches 64 messages or 4 MiB and resumes when `resources/read` drains it. Unsubscribe, EOF, or `Close` cancels any in-flight broker poll promptly so teardown does not wait out a 15s idle poll; every batch already decoded is queued before exit.
- **Replies & peer identity**: On a bound server, `message` (all actions except `resume`) and `peers` speak as the bound conversation's run and claim ask records from the default `<StateHome>/feed-asks/<BrokerKey>` directory, so `message(action: "reply")` works whether the ask was delivered through `avenor://inbox` or `avenor feed broker` (when the feed uses the default asks directory; a feed configured with a custom `--asks-dir` must be answered via `avenor message --action reply --asks-dir`, because `avenor mcp` has no `--asks-dir` flag). `message(action: "resume")` stays on the owner control path. Unbound servers do not register `avenor://inbox` or advertise resource subscriptions.

## Remote access over a tailnet

To serve remote MCP clients over a tailnet, run `avenor mcp --transport http` with an auth token and an allowed host, backed by a durable `avenor stable` supervisor. The control socket stays Unix-only; the HTTP endpoint is the only network surface.

### Flags

- `--allowed-host` — exact hostname allowed to connect, case-insensitive. Repeatable. Loopback is always allowed. HTTP-only: stdio has no host check.
- `--max-wait` — polling budget for blocking tools that name no timeout. Defaults to 25s on both transports; an explicit `0` disables the budget entirely. A call that names its own timeout is honored within one status poll, past the budget included.
- `--auth-token-file` — path to a mode-0600 token file. Precedence: `--auth-token` flag > `--auth-token-file` > `MCP_AUTH_TOKEN`. Conflicts with `--auth-token`.

### Reconnect behavior

The MCP server redials an explicit supervisor socket (`--supervisor-socket`) when the connection dies. Startup order between the two processes does not matter: the MCP server recovers when the supervisor comes back.

### Client-side reliability

- Send `idempotency_key` on `spawn` and on `message` with `action: "resume"` so retries never double-spawn. A retried key with different parameters fails with a tool error whose message contains `idempotency key reused with different parameters (key "...")`; an exhausted idempotency store fails with `idempotency capacity exhausted (capacity N)`. These arrive as failed tool calls (error text), not JSON-RPC error codes — the control-plane codes behind them are documented in `control-protocol.md`.
- Poll `events` with `after_seq` starting at `0`, feeding back `latest_seq` to page forward.
- A clamped `result` wait returns `wait_clamped: true` with a `wait_hint` naming the wait to run instead: the background `avenor await` on a stdio server, another `result` call with an explicit timeout on an HTTP server. A clamped `status` wait returns only `wait_clamped: true`. A call that names its own timeout is honored within one status poll, so a backgrounded `result` call can wait for as long as the work takes.
- Key namespaces are per supervisor and shared by every client: choose `idempotency_key` values that are unique to your client (for example prefix them with an identifier) — a colliding key with matching parameters returns the other client's run.

For the full deployment walkthrough — service units, token generation, Tailscale exposure, containerized clients (Docker), and smoke tests — see `templates/remote-mcp/README.md` in the repository.

## Tools

This server registers tool names **without** the `avenor_` prefix: `spawn`, `status`, `result`, `prompt`, `answer_permission`, `message`, `peers`, `group`, `events`, `kill`, `shutdown`, and `workflow`. An MCP client namespaces its own servers (Claude Code shows `spawn` as `mcp__avenor__spawn`), so the prefix would only repeat itself. The Pi extension and the OpenCode plugin register the same tools with the `avenor_` prefix (`avenor_spawn`, `avenor_message`, and so on). Every tool here is scoped to this MCP process's supervisor.

### `spawn`

Starts a new run.

The supervisor `resume` operation preserves the run's messaging choice. A raw `spawn` with `session_id` uses the caller's `messaging` choice or its default instead. `avenor run --resume` has no supervisor choice and treats messaging as off; a poo session created with messaging on may fail to resume when its recorded tools are unavailable.

The supervisor `resume` operation also preserves the run's parking choice: the follow-up of a `park: false` run ends when its turn succeeds instead of parking and holding a backend the prior run released, while a run that parked keeps parking its follow-ups.

**Required:**
- `dir` — working directory for the run

**Optional:**
- `agent` — agent persona to run (e.g., `"jockey"`, `"butler"`). The backend resolves the name to a prompt, tool set, and permission policy
- `prompt` — initial prompt text
- `prompt_file` — path to file containing the initial prompt
- `label` — human-friendly label (defaults to `run_id`)
- `timeout` — timeout as seconds or duration (e.g., `"90s"`, `"5m"`, `"1h"`)
- `model` — model override; independent of `agent` and `backend`, so a model can be named alone
- `backend` — runtime backend (e.g., `"opencode-acp"`, `"codex-app-server"`, `"agy"`, `"pi"`, `"claude"`). Naming one avoids relying on a runtime default
- `messaging` — request poo messaging on or off. Omitted defaults on for an ordinary spawn and off for workflow nodes, loop or team phases, and permission-decider runs. True is refused for loop and team spawns. A poo launch with it on receives the `avenor-inbox` feed and the `avenor_message` entry.
- `delegation` — give a poo child its own `avenor_spawn`, `avenor_status`, `avenor_await`, `avenor_result`, `avenor_prompt`, `avenor_cancel` and `avenor_answer_permission` entries on this supervisor. Off by default, or the value the selected roster entry declares; an explicit `true` or `false` here overrides it. Requires messaging and a supervisor control socket. The entries that address the supervisor are fixed to the child's own run as parent through a socket baked into their argv, so the model cannot choose another socket or parent run; The prompt, answer, and cancel entries carry the child's token and reach only runs the caller spawned.
- `park` — whether a successful turn parks the run for a follow-up prompt. Omitted (or true) parks: the backend process stays alive until a prompt arrives or the supervisor's `--parked-timeout` reaps it. `false` ends the run when its turn succeeds and releases the backend immediately, so `prompt` in any mode then reports that the run has ended; a follow-up has to resume it in a new runtime (`message` with `action: "resume"`, which continues the session only when the backend persisted it). Loop, team, workflow, and permission-decider runs already end after their work and ignore the field. Only the Go MCP server publishes it; the pi and OpenCode spawn tools do not list the field. A resume carries the choice: the follow-up of a `park: false` run ends after its turn too.
- `roster_file` — path to a roster map; pair it with `roster_entry` to select a whole loadout by key. Setting `roster_entry` turns on roster mode, which rejects `agent`, `model`, and `backend`
- `roster_entry` — roster entry key; the selected entry supplies backend, agent, and model as one identity, and its optional `thinking` is only a default. Requires `roster_file`
- `server_url` — server URL for opencode-http backend
- `launch_wrapper` — optional argv prefix; disabled unless the selected supervisor enables an operator allowlist. Must exactly match an approved argv array. No shell expansion (see [backends.md](backends.md#mcp-surfaces-operator-allowlist))
- `supervisor_id` — supervisor socket to use instead of the default. Must be an `avenor-mcp-*.sock` directly inside the sockets root (`AVENOR_HOME/sockets` when set, otherwise `~/.avenor/sockets`), the same containment rule the TypeScript core enforces; a custom supervisor location is reachable only by configuring it as the MCP server's `--supervisor-socket`

::: warning Renamed in 0.47.0
The working directory argument is `dir`. It was `repo_dir` before 0.47.0, and a
client that still sends that name is refused with `unexpected additional
properties ["repo_dir"]` rather than having it ignored.
:::

`schemas/spawn.input.json` is the single source for every field above: the server publishes its filtered copy, and the Pi and OpenCode JavaScript surfaces read their field text from it. Reword or add a spawn field there, not in this list.

#### Direct and roster modes

`spawn` selects its identity one of two ways. Direct mode specifies `agent`, `model`, or `backend`, and each is independently optional: a persona alone, a model alone, a backend alone, any combination, or none. Omitted values come from the runtime default, though naming `backend` explicitly avoids depending on it. Roster mode specifies `roster_file` with `roster_entry`, whose entry supplies all three. The modes are mutually exclusive: a call carrying `roster_entry` rejects `agent`, `model`, and `backend`, and the refusal names the field to drop.

Because a roster entry defines the complete identity, a persona selected from a roster cannot take a model override. To run a persona on another model, name the identity directly instead of selecting it by key. `thinking` is not part of the identity: the entry supplies it only as a default, and an explicit `thinking` wins.

**Returns:**
```json
{
  "run_id": "...",
  "label": "...",
  "supervisor_id": "...",
  "await_command": "avenor await \"...\" --until done --socket \"...\"",
  "wait_hint": "Run await_command in a background shell to be woken when the run settles; ..."
}
```

The returned `run_id` is generated and unique. Pass it to other tools to query or control this run. On a stdio server the client shares the supervisor's host, so `await_command` is a ready-to-run shell command: it names the label (`avenor await` resolves a run ID, runtime ID, or label) and this run's supervisor socket. Naming the socket keeps the command correct on any same-host deployment: another host's sockets are invisible to a scan, a custom socket can sit outside the scanned root, and a same-host scan can hit an ambiguous label.

An HTTP server serves clients that may be anywhere, so its response omits `await_command`: the client's shell has no path to the Unix socket. Its `wait_hint` instead guides a backgrounded `result` call with an explicit timeout, which a harness that runs tool calls in the background can wait on for as long as the work takes.

### `status`

Queries the status of runs. Use this for lifecycle and permission checks, not final output retrieval.

**Optional:**
- `run_id` — specific run ID or label to query; omit to list all runs
- `view` — `lifecycle` for a compact response or `full` for compatibility (default: `full`)
- `wait_for` — wait for `terminal`, `phase_change`, `turn_complete`, or `permission`
- `timeout` — maximum wait such as `30s`, `5m`, or `1h`; only valid with `wait_for`
- `supervisor_id` — supervisor socket to query (default: the autostarted supervisor)

A wait requires one `run_id`. Without `wait_for`, `status` performs its
existing one-shot query or list operation. The server polls internally at a fixed
one-second cadence; callers do not provide a poll interval.

**Wait conditions:**
- `terminal` — returns on normalized `done`, `failed`, `timeout`, or `killed` status.
- `phase_change` — returns when normalized `phase` differs from the first snapshot,
    or when a terminal status is reached (even if the phase string did not change).
- `turn_complete` — returns on safely normalized completion of the current turn.
  Parked idle runs with a terminal phase count as complete. Active runs with a
  transient terminal phase do not.
- `permission` — returns when a current permission request is pending.

A pending permission interrupts every wait condition, including `terminal`.
Inspect `pending_permission`, answer the request with `answer_permission`,
and then issue another wait. When a permission request is pending, the status
carries a `permission` record with the request details (`request_id`,
`description`, `options`), so callers can answer without a second query. The
legacy `waiting` status remains supported.

**Returns:** One status object if `run_id` is given, or an object with `runs`
(an array of status objects) and `count` if omitted.
A timed-out wait returns the latest status with `timed_out: true`; it does not
cancel the underlying run. Lifecycle view retains `timed_out` and the
`permission` record but omits `final_output` and usage. Use `result` to
harvest complete output.

### `result`

Waits for one run and returns its complete final output without transcript or raw event details.

**Required:**
- `run_id` — run ID or label to await

**Optional:**
- `wait` — wait for a terminal result (default: `true`)
- `timeout` — maximum time to wait, such as `30s` or `5m`
- `supervisor_id` — supervisor socket to query

A terminal response has `ready: true` and includes the complete `output` when the backend exposed final assistant text. A blocked run returns its `pending_permission` immediately, even when its public status is still `running`, together with the `permission` record holding the request details. Answer the request before waiting again. If an older or unavailable control endpoint prevents lossless retrieval and a presentation fallback is returned, `output_truncated: true` and `output_event_path` make its possible truncation explicit; retry `result` or read the durable event path. If the result tool's own timeout expires, it returns the latest state with `ready: false` and `timed_out: true`; the underlying run keeps going. An explicit timeout is honored within one status poll, so a backgrounded call can wait as long as the work takes; a call that names no timeout gets the wait budget as its bound, and the response then carries `wait_clamped: true`. The `wait_hint` names the wait to run instead: the background `avenor await` on a stdio server, another `result` call with an explicit timeout on an HTTP server.

### `answer_permission`

Responds to a pending permission request.

**Required:**
- `run_id` — run ID or label
- `option_id` — which option to select

**Optional:**
- `request_id` — specific request ID to answer; if omitted, answers the current pending request
- `supervisor_id` — supervisor socket to use

**Returns:**
```json
{ "ok": true }
```

### `events`

Reads historical events from a run's event log.

**Required:**
- `run_id` — run ID or label

**Optional:**
- `types` — event types to filter by (e.g., `["phase"]`)
- `limit` — maximum events to return (default: `50`)
- `supervisor_id` — supervisor socket to use

**Returns:**
```json
{ "events": [ ... ] }
```

The event log skips malformed lines and returns the last N matching events.

### `message`

One tool for every message between runs, with an explicit `action`. The shared router enforces the per-action argument rules, so a property outside the chosen action's field set — or an unknown property — is a tool error rather than a silent no-op. The published input schema is the flat object schema compiled from the contract's per-action union (`schemas/message.input.flat.json`), which keeps `timeout_ms` an integer and `payload` an object in clients that lose those types from a `oneOf`; the router, not the schema, still decides what each action accepts.

| `action` | Required fields | What it does |
|---|---|---|
| `tell` | `target`, `message`, optional `node` | Deliver a message and return; no ask edge is created. |
| `ask` | `target`, `message`, optional `node`, `timeout_ms`, `return_if_busy` | Deliver a message and wait for the reply. The wait is bounded; the ask stays open until answered, withdrawn, or its acceptance deadline passes. |
| `reply` | `reply_to`, `message` | Answer an inbound message: an ask through its claim, a tell through the broker's route. |
| `resume` | `target`, `message`, optional `node`, `label`, `idempotency_key` | Continue a completed run's session in a new run. |
| `withdraw` | `message_id` | Retract a pending ask. |
| `control_reply` | `target`, optional `payload` | Deliver a control reply (no surface can deliver one; the action answers `unsupported_action`) |

`node` restricts the target to a node name, ignoring case. If you omit it and several peers share a label, the sole peer with that label on your own node wins. To reach another node's peer, pass `node` or its conversation or run ID. This rule also applies to `peers` with `action: "last"`.

`target` is a conversation ID, a run ID, a peer label, or `"self"`. For `tell` and `ask` only, `"parent"` addresses the run that spawned you. `"operator"` addresses [the person who runs the agents](messaging.md#message-the-operator). Omit `node` with either. `timeout_ms` is an integer no larger than the shared ask cap (ten minutes). The tool takes no `supervisor_id`: it is bound to the supervisor this server knows the addressed run on.

`resume` is the follow-up: it spawns a new runtime that continues the prior session instead of prompting the old one. The default label is `<prior-label>-followup`, an `auto_approve` policy is inherited, and the result carries `run_id`, `label`, `sentinel_file` and `on_event` for the new run. A keyed `resume` whose key already produced a run replays that run rather than spawning a second one.

`reply` answers an inbound message. An ask this surface received is answered through its claim. A tell has no claim: the broker routes the reply back to the tell's sender, so a reply to a tell returns `sent`. The reply carries its own route key (`<id>.reply`) and the id it answers, so the recipient can answer the answer; an `ask` result with outcome `replied` carries that route key as `reply_id`. An ask reply whose edge has already retired is delivered to the asker and returns `sent`, because the answer is queued for it. A reply that names no target and matches no route answers `edge-absent` with the text "no ask … is pending on this surface; nothing was sent".

`control_reply` is retained in the contract for the retired claude-channel backend's reply path, and no surface can deliver one any more. Every surface rejects it with code `unsupported_action` and the static reason `action "control_reply" is retained in the contract but no surface can deliver one`.

Every result is the same snake_case object on every surface: `action`, `outcome` and `text` always, plus `message_id`, `run_id`, `label`, `reply`, `sentinel_file` and `on_event` when the outcome carries them. The text comes from the shared outcome table, not from this server. A router failure is a failed tool call (`isError: true`) whose text is a fixed sentence and whose structured content carries the error `code`.

| `outcome` | Means |
|---|---|
| `sent` | A tell, reply or control reply was delivered. For `ask` with `return_if_busy: true`, the local target was still running and your inbox still had a consumer after one second. The reply will arrive as a message; use `message_id` to withdraw the ask. |
| `replied` | The ask's reply arrived; `reply` holds its text. |
| `timed-out` | No reply before `timeout_ms`. When known, `picked_up` says whether the target drained the question from its queue and `target_status` gives its status after the wait. The ask keeps its edge, so an answer that arrives later is delivered to the asker as an ordinary message; `withdraw` still retracts it. |
| `withdrawn` | The ask was retracted. |
| `edge-absent` | No pending ask or tell route matched; nothing was sent or withdrawn. |
| `lost` | The message provably cannot arrive. For `reply`, no receipt survived and the reply may or may not have landed. |
| `possibly-pending` | Delivery could not be confirmed. Keep `message_id` and never re-send; withdraw it if no reply arrives. |
| `not-sent` | The message provably never left the surface. |
| `auth-rejected` | The broker refused the caller's credentials. |
| `resumed` | `resume` started a new run. |

### `group`

The MCP server exposes `group` without a prefix. Use `action` to list, join, leave, post, read, update or close [peer groups](groups.md). It requires a bound broker peer identity for every `group` call, including reads.

### `peers`

Lists connected agent sessions, renames a session's display name, or reads a peer's last agent message.

| `action` | Fields | What it does |
|---|---|---|
| `list` (default) | optional `node` | List the visible peers: `node` (when known), `run_id`, `label`, `kind`, `status`, `backend`, `model`, `dir`. |
| `rename` | `name`, optional `session_id` | Change a display name. |
| `search` | One or more of `query`, `repo`, `harness`, `node` | Find peers by keyword or filters. `node` matches a full node name, ignoring case. |
| `last` | `target`, optional `node` | Read the target's last agent message with its stop reason. |

A display name is 1–64 runes with no control or formatting characters, and cannot be a reserved reference (`self`, `parent`, `supervisor`, or `operator`). Two permission levels decide a rename: the control owner — which this server is — may rename **only the supervisor session**, and a broker-authenticated run may rename **only itself**. So `rename` with no `session_id` renames this server's supervisor session; naming a child run answers `not_permitted`. The rename persists first and then publishes `session.renamed` on the control stream, and the renamed session's outbound sender name follows. A session whose harness supplied its own user-defined name keeps that name: the harness name outranks a rename, so peers see it until the harness clears it, and the rename is kept underneath for when it does.

`last` reads a bounded peek, not a result channel: `text` is the header plus the recorded message, and the structured result is `{last: {run_id, runtime_id, label, final_output, stop_reason, final_output_truncated}}`. A known run with no completed turn is a success whose text says so; a run that finished with no text reports its stop reason and an empty `final_output`. Full text stays with `result`. Any caller may read any target it can list.

### `kill`

Terminates a single run without shutting down the supervisor. Other runs and
the supervisor itself keep running. The killed run's status becomes `killed`
(exit code 130, stop reason `cancelled`), and its sentinel records `KILLED`.

**Required:**
- `run_id` — run ID or label to terminate

**Optional:**
- `supervisor_id` — supervisor socket to use

**Returns:**
```json
{
  "killed": true,
  "run_id": "...",
  "runtime_id": "rt_1"
}
```

### `shutdown`

Shuts down the supervisor and cleans up MCP-owned files.

**Optional:**
- `supervisor_id` — supervisor socket to shut down (default: the autostarted supervisor)
- `force` — request kill instead of graceful shutdown (default: `false`)

**Returns:**
```json
{
  "ok": true,
  "cleaned_up": [
    "path/to/sentinel/file",
    "path/to/event/log"
  ]
}
```

### Workflow tool

The `workflow` tool drives a [durable workflow](workflow.md) against a supervisor's control socket. It requires the supervisor to have workflow support (a `--workflow-root` manager); otherwise the call fails with a method-not-found error. One `action` selects the verb:

| Action | Purpose |
|--------|---------|
| `status` | Lightweight status for a workflow instance. |
| `wait` | Wait for a workflow to reach a terminal state or until timeout. |
| `inspect` | Full instance detail for a workflow. |
| `events` | Read log events from a workflow instance's event log. |
| `ready` | Read-only: report claimable auto-dispatch candidates for a controller; grants no lease. |
| `controller_status` | Read-only: with `controller_id`, the full status for that controller; without it, a summary list of all controllers. |
| `gate` | Record a gate decision on a parked `awaiting_gate` activation. |
| `complete` | Atomically complete a machine/external handoff activation. |
| `cancel` | Cancel a whole workflow instance (terminal `canceled`). |

Every action takes an optional `supervisor_id` (supervisor socket path). `status`, `inspect`, and `events` take `workflow_id` (and `after_seq`/`limit` for events). `wait` takes `workflow_id` and an optional `timeout` (e.g. `30s`, `5m`). `ready` takes `controller_id` and an optional `limit`. `controller_status` takes an optional `controller_id`. `complete` takes `workflow_id`, `node_id`, `activation_id`, `attempt_id`, `lease_id`, `owner_token`, `outcome`, and optional `outputs`/`artifacts`. `gate` takes `workflow_id`, `node_id`, `gate_id`, `activation_id`, `operation` (`satisfy`, `reject`, `waive`, or `external_result`), and the operation's fields. `cancel` takes `workflow_id`, the required `reason`, and `actor` — who is cancelling. The manager rejects a missing actor before it looks at the reason, so this server supplies the caller's value or defaults it to `mcp`; the Pi and OpenCode tools require `actor` explicitly.

`workflow` is a host-surface tool. The Pi extension (`avenor_workflow`), the OpenCode plugin, and this server register it; the Go child tool servers (`channeltools`) register no workflow tools at all. A Pi child still sees `avenor_workflow` registered — the extension publishes the whole host tool set in both modes — but it holds no control connection, so a cancel from a child fails. See [trust model and control surfaces](/trust#controls) for where each control exists across MCP, the CLI and the socket, and what the socket boundary does not confine.

### Workflow controllers

`workflow` with `action: "controller_status"` is read-only: pass `controller_id` to get that controller's full status, or omit it to list all controllers with summary state. `action: "ready"` reports the claimable auto-dispatch candidates for one controller without granting a lease. Creating, enabling, and disabling a workflow controller are CLI-only, via `avenor workflow controller create|enable|disable`. A controller is registered with `avenor workflow controller create` (`controller_id` and a positive `max_inflight`) and starts **disabled**; `avenor workflow controller enable` turns it on so it dispatches and polls, and `avenor workflow controller disable` (with a `reason`) stops future dispatch and polling but never cancels running attempts. The underlying control methods are documented in [control-protocol.md](control-protocol.md#workflow-methods).

## Registry scope: important limitation

The Go MCP server keeps an in-memory run registry scoped to the MCP process. This registry maps `run_id` (generated by this MCP server) to stable runtime IDs, sentinel files, event logs, and other metadata.

**This means:**

- `events` requires a run spawned by this MCP process (must be in the registry).
- `message` with `action: "resume"` requires the prior run to be in this MCP process's registry.
- `message` and `peers` are answered by the platform that serves the supervisor they are bound to. A run on a non-default supervisor is addressable only after this server has registered a run there, so after an MCP restart the way to reach one is the status-first flow: call `status` with that `supervisor_id` first, then address the run with `message` or `peers`.
- If you spawn a run with one MCP server and then try to query it with another MCP server, it will fail.

Durable cross-process recovery is intentionally out of scope. If you need to connect to an existing supervisor's runs from a different MCP process, use `supervisor_id` to point at that supervisor's control socket and query by stable runtime ID—but you won't be able to read events or resume those runs.

`inspect` is not registered on this server. The bounded transcript snapshot is a TypeScript-surface tool (`avenor_inspect` on Pi and OpenCode); its Go port is tracked separately.
