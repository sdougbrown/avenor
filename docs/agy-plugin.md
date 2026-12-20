# Antigravity (`agy`) plugin

Manually registering Avenor's MCP server gives Antigravity the tools, but it leaves the session unbound from the broker and unable to receive push-style peer messages. The Avenor plugin packages the existing Go MCP server (`avenor mcp`), orchestration skills, lifecycle hooks, and the inbound peer-poller sidecar.

This is not another Avenor implementation. It shares `marketplace/plugins/avenor` with the [Claude Code](claude-plugin.md) and [Codex](codex-plugin.md) plugins, adding Antigravity's native `.antigravity-plugin/plugin.json`, root `mcp_config.json`, root `hooks.json`, and `sidecars/peer-poller/sidecar.json` alongside them.

## Prerequisites

- Install Avenor and make sure `avenor` is on your `PATH`.
- Install the Antigravity CLI (`agy`) or Antigravity desktop app.

## Setup

1. Install the plugin from this repository (local checkout or GitHub):

```bash
agy plugin install /absolute/path/to/avenor/marketplace/plugins/avenor
```

2. Enable the bundled peer-poller sidecar in `~/.gemini/config/config.json` so Antigravity launches it with `ANTIGRAVITY_LS_ADDRESS` and `ANTIGRAVITY_CSRF_TOKEN`:

```json
{
  "sidecars": {
    "avenor/peer-poller": {
      "enabled": true
    }
  }
}
```

3. Enroll this node once with `avenor broker enroll` (or `avenor broker init` on
   the hub host). The hooks then read `broker_url` and `node_token` from the node
   client config. Alternatively, start a new Antigravity session with
   `AVENOR_BROKER_URL` pointing at your `avenor stable` supervisor's broker (and
   optionally `AVENOR_LABEL` for a display name):

```bash
AVENOR_BROKER_URL=http://127.0.0.1:8787 AVENOR_LABEL=agy-main agy
```

When both an explicit `AVENOR_BROKER_URL` and a node client config exist, the
explicit URL wins. The config's `node_token` is sent only when the config's
`broker_url` names the same scheme, host, and port as the session's resolved
broker URL. See [Enrolling a node](messaging.md#enrolling-a-node).

## How the peer layer works

- **Register & drain (`SessionStart` / `PreInvocation` / `Stop`)**: `hooks/agy/session-start.mjs` resolves `broker_url` and `node_token` from the node client config when no explicit broker environment is set. It registers the conversation on the broker, or attaches with a one-shot `AVENOR_RUN_ID` + `AVENOR_BROKER_TOKEN` pair. It writes a mode-0600 record under `$AVENOR_HOME/peers/agy/<conversationId>/identity.json`. Unnamed self-registered sessions take the default label `agy-<repo>`. When no App sidecar or CLI watcher holds `poller.lock`, `PreInvocation` and `hooks/agy/stop.mjs` (`Stop` on `NO_TOOL_CALL`) drain queued broker messages with `POST /poll-control` (`nowait: true`), record inbound asks for `message(action="reply")`, and inject them into the turn.
- **Bind outbound tools (`PreToolUse`)**: `hooks/agy/pre-tool-use.mjs` intercepts `call_mcp_tool` (for `ServerName: "avenor"`, `ToolName: "message" | "peers" | "spawn"`) as well as direct MCP tool names, refuses any model-supplied peer binding argument, and injects `agy_peer_file` via `overwrite` so `message` (non-`resume`), `peers`, and `spawn` speak as this conversation's broker run. When a spawned child's supervisor can reach this broker peer, child lifecycle transitions (`waiting (pending_permission)`, `done`, `failed`, `timeout`, `killed`) push into the conversation's inbox automatically.
- **Push inbound messages (`sidecars/peer-poller` & CLI watcher)**: In Antigravity App, `hooks/agy/sidecar.mjs` runs as an Antigravity-managed sidecar, discovers active conversations owned by the running Language Server (`agy agentapi get-conversation-metadata`), long-polls `POST /poll-control`, records inbound asks for `message(action="reply")`, and pushes each framed message directly into the conversation with `agy agentapi send-message` — waking an idle conversation automatically and queueing into an active turn. In `agy` CLI (where plugin sidecars do not run and hooks do not receive `ANTIGRAVITY_LS_ADDRESS` / `ANTIGRAVITY_CSRF_TOKEN`), run `node <plugin-root>/hooks/agy/watch.mjs --detach` once from an unsandboxed `run_command` shell to start the same `poller.lock`-guarded watcher for live async idle wakeups. Under `agy server start`, one watcher covers every conversation on that shared CLI server; in standalone CLI sessions, `--exit-when-gone` finishes the peer and exits when the session closes.

## Known limits

- **`agy` CLI idle wakeups**: Antigravity CLI (`1.6.x`) does not launch plugin sidecars and supplies `ANTIGRAVITY_LS_ADDRESS` / `ANTIGRAVITY_CSRF_TOKEN` only to `run_command` shells. Hook-based inbox drain works automatically during active turns and on the next user prompt; async idle wakeups require running `hooks/agy/watch.mjs --detach` once in a `run_command` shell (or once per shared `agy server` instance).
- **Plugin skill reads outside the `avenor` repository**: `agy plugin install` registers the plugin under `~/.gemini/config/plugins/avenor`. Antigravity's config-directory protection can reject `read_file` on paths under `~/.gemini/config/` when working in other repositories. To make `avenor-orchestrate`, `avenor-workflow` and `avenor-groups` readable from any workspace, symlink them into `~/.gemini/skills/` or `~/.agents/skills/`.
- **Unlinked supervisors**: when `spawn` targets a supervisor whose broker cannot reach this conversation's peer, `spawn` returns `parent_warning` and disables lifecycle pushes for that run. Supervise those runs with `result` using an explicit `timeout`, or run `spawn`'s `await_command` in a background shell when the sandbox allows `~/.avenor/sockets/`.

## Verification

Validate the plugin manifest and layout:

```bash
agy plugin validate ./marketplace/plugins/avenor
```

See `skills/verify-avenor/features/agy-peers.md` for the live drive, proof state, and known limits.
