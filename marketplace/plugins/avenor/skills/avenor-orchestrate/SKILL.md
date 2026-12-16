---
name: avenor-orchestrate
description: Select an available backend, then delegate and supervise independent agent runs through the Avenor MCP tools. Use when the user explicitly asks to use Avenor, dispatch work to jockey or another Avenor agent, run nested agent delegation, inspect an Avenor run, answer a run's permission request, or continue a completed Avenor session.
---

# Orchestrate with Avenor

Use the Avenor MCP tools for spawning, inspecting, messaging, and answering permissions. Do not replace those calls with shell commands while the tools are available. The one exception is waiting: on a stdio MCP server, run `spawn`'s `await_command` in a background shell to wake when a run settles.

These are the MCP server's tool names — `spawn`, `status`, `result`, `prompt`, `answer_permission`, `message`, `peers`, `events`, `kill`, `shutdown` and `workflow` — because that server registers them without a prefix. Agent extensions register the same tools with an `avenor_` prefix (`avenor_spawn`, `avenor_message`, and so on), and `avenor_inspect` exists only on Pi and OpenCode.

## Start a run

1. Confirm that delegation is explicit in the request. Do not dispatch ordinary tasks merely because they could be delegated.
2. Resolve `dir` to the absolute path of the repository the user placed in scope.
3. Select the backend using the workflow below.
4. Preserve any requested agent, model, label, and timeout. Omit optional overrides rather than guessing them.
5. Call `spawn` with a complete, self-contained prompt and the selected `backend`. Retain the returned `run_id`, `label`, `supervisor_id`, and (on stdio MCP) `await_command`.

## Select a backend

1. Run `python3 <skill-dir>/scripts/detect_backends.py --json`, resolving `<skill-dir>` to this skill's directory. Pass `--server-url` for an OpenCode HTTP endpoint and `--prefer <backend>` only when the user explicitly requested or previously stated a backend preference.
2. Treat an explicitly requested backend as authoritative. If detection says it is unavailable, explain the missing executable or endpoint and ask before substituting another backend.
3. Without an explicit preference, use `recommended` only when `selection_reason` is `single_candidate`. When multiple candidates are detected, ask the user to choose; backend choice affects runtime configuration, capabilities, billing, and identity. Do not encode a personal preference as a public default.
4. Treat configuration results as a preflight heuristic, not an authentication guarantee. If startup fails, report the error. Try another backend only when no task work began and doing so cannot duplicate side effects.
5. Always pass the chosen backend explicitly so Avenor does not fall back to its `opencode-acp` default. For `opencode-http`, also pass the same `server_url` used during detection.

## Select an agent and model

- Never invent a default `agent` or `model`.
- For Pi, pass an explicitly requested named agent only when `pi_agents_extension` and `named_agents_ready` are true and the name appears in `agent_profiles`. A profile file without the extension is not usable.
- For OpenCode ACP, pass an explicitly requested agent only when it appears in `agent_profiles`.
- Omit `agent` for other backends; Avenor does not configure named profiles for them.
- Pass an explicit model only when `model_selection_supported` is true. `configured_models` is intentionally unknown because provider catalogs, aliases, authentication, and account access are runtime-owned. Explain that the model is validated at startup.
- When the user specifies neither agent nor model, omit both and let the selected runtime use its own configured defaults.

## Supervise the run

A run can settle into one of several states while you wait. Your monitoring
must distinguish them because each requires a different action.

### Run lifecycle states

| Status | Means | Next action |
|---|---|---|
| `running` | Agent is actively working (reading, thinking, running tools). | Keep waiting. Do not treat unchanged `running` as a failure. |
| `done` (with output) | Agent finished its turn and produced a result (`final_output` present, files changed). | Report the outcome. Verified changed files against the workspace. |
| `done` (no output) | Agent ended its turn without writing anything. It is likely asking a clarifying question or needs direction. | Inspect output with the host-specific tools below. If the agent asked a question, answer it with `message` and `action: "resume"`. |
| `failed` | Agent encountered an error mid-run. | Report the failure and any partial artifacts. |
| `timeout` | Run exceeded its configured timeout. | Report the timeout and any partial artifacts. |
| `killed` | Run was forcefully terminated. | Report the kill. |
| `waiting` (`pending_permission`) | Agent hit a tool approval gate. It is blocked mid-task, not finished. | Inspect the offered options. Call `answer_permission` with an offered `option_id`, then resume monitoring. |
| `unknown` | Supervisor reported a status this client does not recognize. | Keep waiting; report it if it persists. |

### Supervision patterns

Choose the first pattern your host supports:

**1. Peer-layer lifecycle push (preferred when the host peer layer is active)**

- With an active peer layer (Antigravity sidecar, Claude Code peer layer, Codex poller, MCP `avenor://inbox`, or the Pi and OpenCode plugins' push delivery), `spawn` binds your peer automatically. On Pi and OpenCode, `avenor_spawn` returns at once (wait defaults to false) and the transitions are delivered as session notices; `wait=true` opts back into the blocking call.
- Child transitions (`waiting (pending_permission)`, `done`, `failed`, `timeout`, `killed`) push into your inbox without polling or background shells.
- Check the `spawn` result for `parent_warning`. If present, the target supervisor cannot reach your peer; fall back to a pattern below.
- When a push arrives, call `answer_permission` (on `pending_permission`) or `result` (on `done`) for the full output.

**2. Background `await_command` (stdio hosts without an active peer layer)**

- On a stdio MCP server, `spawn` returns `await_command` (an `avenor await ... --socket ...` command) and `wait_hint`.
- Run `await_command` in a background shell so the host wakes you when the run emits `ATTENTION`, `TURN-DONE`, or `END`. No polling loop or `sleep` is needed.
- When woken, call `answer_permission` (on `ATTENTION`) or `result` (on `TURN-DONE` / `END`), then re-arm if the run continues.
- If a host sandbox blocks the supervisor socket under `~/.avenor/sockets/`, fall back to `result` or polling instead of retrying.

**3. Blocking `result` (synchronous wait or HTTP MCP)**

- Call `result` to wait until the run reaches a terminal state (`done`, `failed`, `timeout`, `killed`) or `pending_permission`.
- Without an explicit `timeout`, the wait budget can return early with `wait_clamped: true` and a `wait_hint`. Pass an explicit `timeout` (for example `"10m"`) to wait through the turn. Background the tool call when your host supports it, which is the default on HTTP MCP where `await_command` is omitted.
- After `pending_permission`, call `answer_permission` and call `result` again.

**4. Polling `status` (fallback only)**

Use polling only when you must work in parallel and cannot use peer pushes, background `await_command`, or background `result`. Prefer the host's native timer or scheduler over shell `sleep`:

```
loop:
  s = status(run_id, view="lifecycle")

  if s.status == "running":
    schedule a brief check (avoid shell sleep), repeat the loop

  if s.status == "waiting" and s.pending_permission:
    answer permission, then repeat the loop

  if s.status == "done":
    full = result(run_id, wait=false)
    check full output and changed files
    if output is a question or empty:
      call message with action="resume" and your answer
    else:
      report results, exit loop

  if s.status in ("failed", "timeout", "killed"):
    report failure, exit loop
```

### Common monitoring pitfalls

- **Falling into a shell `sleep` loop.** Prefer peer-layer pushes, `spawn`'s `await_command` in a background shell, or `result` with an explicit `timeout`. When polling is unavoidable, use the host's native timer or scheduler instead of `sleep`.
- **Ignoring `parent_warning`.** When `spawn` returns `parent_warning`, lifecycle pushes are disabled for that run; supervise it with `await_command`, `result`, or `status`.
- **Ignoring `wait_clamped: true`.** A `result` call without an explicit `timeout` can return early when the server's wait budget expires. Follow its `wait_hint` rather than treating the early return as a finished or failed run.
- **Watching only for file changes.** An agent that finishes its turn without
  writing anything has still finished its turn. Do not treat an empty working
  tree as "still running." Check `status` or `result` to see if the run is done
  and inspect its output.
- **Watching only for `session.end`.** A permission-blocked run never reaches
  `session.end`. `avenor await`, `result`, and the `status` check above all
  surface both waiting (`pending_permission`) and terminal states.
- **Confusing "done but empty" with "still running."** A file-watch cannot
  distinguish them. One needs a follow-up; the other needs patience.

### When to inspect or follow up

- For the complete terminal output, call `result`. It waits for the
  run to finish (or hit a permission gate) and returns the full `final_output`
  on every host, including Claude Code.
- `status` with `view: "full"` returns lifecycle detail and may include
  a bounded `final_output` preview, flagged `final_output_truncated` when cut.
  For the authoritative, unbounded reply use `result` instead.
- Do not look for `final_output` in `view: "lifecycle"`; that compact polling
  view omits it.
- On Pi and OpenCode, call `avenor_inspect` after a `done` run for a bounded
  transcript, tool calls, and final output. Claude Code does not expose this
  tool.
- On every host, use `events` only when you need raw event history, such
  as permission history or detailed timing.
- Call `prompt` with `run_id`, `prompt`, and `mode` (`steer`, `follow-up`, or `interrupt`) to redirect an ongoing run: `steer` reaches the active turn before its next model call, `follow-up` queues the next turn, and `interrupt` stops the current turn and runs this prompt next.
- Call `message` with `action: "resume"` when a `done` run needs more direction. It spawns a
  new session continuing from the prior one, and reports the new `run_id` and
  `label`. Supervise the resumed run through the same lifecycle: watch for
  permission gates, terminal states, and clarifying questions.

## Clean up

Call `shutdown` only when the user asks to stop Avenor or when all relevant runs are terminal and no follow-up is expected. Do not shut down a supervisor that may own unrelated active runs.
