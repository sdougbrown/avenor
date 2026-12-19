# Antigravity (`agy`) peer layer — plugin hooks & sidecar

`marketplace/plugins/avenor` ships Antigravity's native plugin files
(`.antigravity-plugin/plugin.json`, `mcp_config.json`, `hooks.json`, and
`sidecars/peer-poller/sidecar.json`) alongside the Claude Code and Codex
manifests:

- **Register (`SessionStart` / `PreInvocation`):** `hooks/agy/session-start.mjs`
  trades a provisioned attach credential (`AVENOR_RUN_ID` + `AVENOR_BROKER_TOKEN`)
  once, or self-registers as `agy-<hex>` through `/register` and names itself
  through `/rename` (`agy-<repo>` when unnamed). Identity lives in a mode-0600
  record under `$AVENOR_HOME/peers/agy/<conversationId>/identity.json`.
  Launcher-owned ACP children (`AVENOR_RUNTIME_ID` with no `AVENOR_RUN_ID`) stay
  off because the launcher already supplies channel-tools MCP.
- **Bind tools (`PreToolUse`):** `hooks/agy/pre-tool-use.mjs` intercepts both
  lazy `call_mcp_tool` calls (`ServerName` matching `avenor` and `ToolName` in
  `message`/`peers`) and direct MCP tool names, denies any call whose model
  supplied a peer binding property (`claude_peer_file`, `codex_peer_file`,
  `agy_peer_file`), passes `message` `resume` through to the supervisor, and
  adds `agy_peer_file` via `overwrite`.
- **Push inbound (`sidecars/peer-poller`, CLI hook drain, & `hooks/agy/watch.mjs`):**
  - In Antigravity App, `hooks/agy/sidecar.mjs` runs as an Antigravity-managed
    sidecar (which receives `ANTIGRAVITY_LS_ADDRESS` and `ANTIGRAVITY_CSRF_TOKEN`
    from the Language Server; hooks do not). It discovers active records under
    `$AVENOR_HOME/peers/agy/`, verifies ownership with
    `agy agentapi get-conversation-metadata`, long-polls `/poll-control`, records
    asks under `asks/<messageId>.json` for `message(action="reply")`, and pushes
    each framed message via `agy agentapi send-message`.
  - In `agy` CLI (where plugin sidecars do not launch), `PreInvocation`
    (`session-start.mjs`) and `Stop` (`stop.mjs`, on `NO_TOOL_CALL`) drain
    queued broker messages with `POST /poll-control` (`nowait: true`) whenever
    no process holds `poller.lock`. Mid-turn `PreInvocation` polls gate on the
    broker's `Avenor-Poll-Nowait: 1` response header.
  - For async idle wakeups in `agy` CLI, `hooks/agy/watch.mjs --detach` runs
    `sidecar.mjs --exit-when-gone` inside an unsandboxed `run_command` shell
    where `ANTIGRAVITY_LS_ADDRESS` and `ANTIGRAVITY_CSRF_TOKEN` are set,
    sharing `poller.lock` so hooks back off automatically while the watcher is
    active.

## Driving it

Validate the plugin structure:

```sh
agy plugin validate ./marketplace/plugins/avenor
```

Offline tests:

```sh
node --test marketplace/plugins/avenor/test/agy-hooks.test.mjs
go test ./internal/mcpserver -run 'Peer|Codex|Agy|HooksStrip|AskClaim|Split'
```

Live drive (scratch `AVENOR_HOME` + scratch `avenor stable` supervisor +
workspace `.agents/plugins/avenor` copy in a git-initialized temp dir):

1. Start `./avenor stable --control-socket <scratch>/live.sock --idle-timeout 0`.
2. Run `agy --model "Gemini 4 Carbon (Low)" --dangerously-skip-permissions -p "Call the avenor peers tool with action list, then reply with READY and your own broker run_id."` with `AVENOR_HOME=<scratch>/home`, `AVENOR_BROKER_URL=<broker>`, `AVENOR_LABEL=agy-live`.
3. Confirm mode-0600 `$AVENOR_HOME/peers/agy/<conversationId>/identity.json`,
   `GET /sessions` listing `agy-live`, `SessionStart` injecting the startup
   `system_message`, and `agy`'s response naming its bound `agy-<hex>` run ID
   from `peers list`.

## Proof state

Verified live on 2026-12-19 (`agy` CLI 1.6.1, `Gemini Hydrogen (Low)`, scratch
`avenor stable` broker):
- `agy plugin validate ./marketplace/plugins/avenor` passed (`skills 2 · hooks 1 · mcpServers 1 · sidecars 1`).
- Option 1 (hook drain): live `agy --no-server -p` session registered on the
  real broker (`agy-dde12d`), received a live peer message during the turn via
  `Stop` hook drain (`POST /poll-control` with `nowait: true` and
  `Avenor-Poll-Nowait: 1` cached in `drain-state.json`), continued the turn,
  and printed the delivered codeword (`GOT_7749`).
- Option 2 (CLI watcher): live `agy --no-server -p` session ran
  `node .../hooks/agy/watch.mjs --detach` inside a `run_command` shell,
  acquired `poller.lock` against the real `ANTIGRAVITY_LS_ADDRESS` /
  `ANTIGRAVITY_CSRF_TOKEN`, and exited cleanly (`--exit-when-gone`) releasing
  `poller.lock` and posting `/finish` once the `agy` CLI process exited.
- Offline Node tests (`agy-hooks.test.mjs`, 17 tests; full plugin suite 166
  tests) and Go broker tests (`TestPeerPollControlNoWaitReturnsImmediatelyAndDrainsQueued`)
  passed.

Previously verified live on 2026-12-01 (`agy` CLI 1.5.21, `Gemini 4 Carbon (Low)`, scratch
`avenor stable` broker):
- `agy plugin validate ./marketplace/plugins/avenor` passed (`skills 2 · hooks 1 · mcpServers 1 · sidecars 1`).
- Live `agy` session loaded the plugin, fired `SessionStart`, registered
  `agy-59a8af` (`label: agy-live`) with mode `0600` `identity.json`, injected
  the startup `system_message`, bound `call_mcp_tool(ServerName="avenor", ToolName="peers")`
  with `agy_peer_file`, and answered `READY agy-59a8af`.
- Offline Node tests (`agy-hooks.test.mjs`) proved `sidecar.mjs` peer discovery,
  ask recording, `agy agentapi send-message` delivery, JSON error-envelope
  parsing, `PreToolUse` lazy + direct binding and spoof refusal, and
  `SessionStart` / `PreInvocation` idempotency.
- Go tests (`internal/mcpserver/peer_record_test.go`) proved `agy_peer_file`
  splitting, `peers` + `message` routing as the Antigravity run, and
  cross-hook `PEER_BINDINGS` parity (`TestHooksStripEveryPeerBinding`).

## Known limits

- **Sidecar opt-in:** Antigravity disables plugin sidecars by default; users
  must install the plugin globally (`agy plugin install`) and enable
  `"avenor/peer-poller": { "enabled": true }` under `"sidecars"` in
  `~/.gemini/config/config.json` for live push delivery. Workspace-local
  `.agents/plugins/` loads hooks, skills, and MCP servers, but not sidecars.
- **No `SessionEnd` hook:** Antigravity's `hooks.json` has no `SessionEnd`
  event, so `sidecar.mjs` detects ended conversations via
  `agy agentapi get-conversation-metadata` / Language Server exit and posts
  `/finish` when a conversation or server goes away.
- **Same-user boundary:** Like the Codex peer layer, `identity.json` is mode
  `0600` and holds the run token for same-UID local hooks and the MCP server.
- `AVENOR_AGY_BIN` overrides the `agy` binary used by the sidecar when neither
  `ANTIGRAVITY_AGENTAPI_EXE` nor `PATH` points at it.
