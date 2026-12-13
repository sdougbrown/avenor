# Avenor plugin (Claude Code, Codex, and Antigravity)

Delegate work to independent avenor runs and supervise them without leaving the
conversation. The plugin ships the Avenor MCP server (`avenor mcp`) plus the
skill set that teaches a model how to drive it.

## Antigravity (`agy`) peer layer

`.antigravity-plugin/plugin.json`, `mcp_config.json`, `hooks.json`, and
`sidecars/peer-poller/sidecar.json` form the native Antigravity plugin:
- `SessionStart` and `PreInvocation` (`hooks/agy/session-start.mjs`) register
  the conversation as its own broker run (`agy-<hex>`, default label
  `agy-<repo>`) and store a mode-0600 identity record under
  `$AVENOR_HOME/peers/agy/<conversationId>/identity.json`.
- `PreToolUse` (`hooks/agy/pre-tool-use.mjs`) binds Avenor's `message`
  (non-`resume`), `peers`, and `spawn` tools via `agy_peer_file` for both lazy
  `call_mcp_tool` calls and direct MCP tool names, and denies calls carrying
  model-supplied peer binding arguments. Binding `spawn` lets the supervisor
  push child lifecycle transitions (`pending_permission`, `done`, `failed`,
  `timeout`, `killed`) straight into the conversation's broker inbox.
- `sidecars/peer-poller` (`hooks/agy/sidecar.mjs`) runs as an Antigravity
  sidecar (receiving `ANTIGRAVITY_LS_ADDRESS` and `ANTIGRAVITY_CSRF_TOKEN`),
  long-polls `/poll-control` for active conversations owned by the Language
  Server, records inbound asks for `message(action="reply")`, and pushes each
  framed message via `agy agentapi send-message`.

See [agy-plugin.md](../../../docs/agy-plugin.md) and
[agy-peers.md](../../../skills/verify-avenor/features/agy-peers.md) for setup,
sidecar enablement, and proof state.

## Codex peer layer (issue #486)

`hooks/codex.json` is the Codex command-hook counterpart: each interactive
session registers as its own broker run, the avenor `message` and `peers` tools
are bound to that run, and inbound peer messages are queued into the thread with
`codex queue`. It reuses the same broker routes and framing as the Claude layer,
but the host contract differs: Codex hooks are separate processes, so identity
lives in a mode-0600 record under `$AVENOR_HOME/peers/codex/<session id>/`, and
the MCP server reads that record from the property the `PreToolUse` hook adds.
A self-registered session with no `AVENOR_LABEL` or `AVENOR_SESSION_NAME` takes
the default label `codex-<repo>` from its working directory, so peers can tell
sessions apart. A broker on another machine puts this machine's short hostname
first. A six-character run-id tail follows the name outside a repository, when
a listed peer holds the label, and when the listing cannot be read. The Claude
plugin section below spells out the rule.
See [codex-peers.md](../../../skills/verify-avenor/features/codex-peers.md) for
the drive and its limits; spawned Codex children are deferred to step 5 of the
issue.

## Native peer layer (issue #391)

The `hooks/` directory is a mods layer that makes this Claude session itself a
broker peer — a session you started by hand, and a run avenor spawned — so
avenor runs become addressable like teammates:

- **Send:** `SendMessage({to: "avenor:<run id or label>"})` resolves the
  address against the broker's `GET /sessions` and delivers through
  `POST /send`. The hook answers `{isDelivered: true}` only after the broker
  queues the message; otherwise it answers `{isDelivered: false, reason}`
  (nothing is claimed on a failure, and a refused reply keeps its ask
  correlation, so a retry still rides the edge). A `/sessions` answer the
  broker flagged as a partial listing (`peers_error`) refuses the ref
  outright instead of matching a label against the subset it did return —
  the rule the Go and TS resolvers apply to the same field. Everything the
  layer does not own passes through untouched: non-`avenor:` addresses
  always, and even an `avenor:` address while the layer is disabled or
  unconfigured. A send that answers a peer's pending inbound ask
  (`expects_reply`) rides that ask's reply edge, unblocking the asker's own
  wait.
- **Tell:** a `message` `tell` is served by the same hook, so it is delivered
  by this session's registered peer rather than the MCP server's own
  supervisor. It pins the generation from the same `/sessions` read that
  resolved the target, and it is a plain send: it never consumes an ask edge
  the way `SendMessage` can. The result is the router's tell shape (`action`,
  `outcome`, `message_id`, `label`, `text`); an unknown, ambiguous or
  partial-listing target is refused with the router's error object before
  anything is sent.
- **Ask:** the avenor MCP surface's `message` tool already carries an `ask`
  action; with the peer layer on, a `tool.call` hook serves that action
  through this session's own broker credentials (an `expects_reply` send
  blocking on `/wait_reply`, the same shape the avenor surfaces' ask action
  takes, bounded by `timeout_ms`, 0–600000 ms). Resolution and the ask's
  generation pin come from one `/sessions` read, not two. A target that does
  not resolve to exactly one run is refused with the router's error object
  (`code`, `text`), the same refusal a tell returns, before anything is sent.
  A failed ask
  renders the shared ask sentences from `schemas/message.outcome.json`
  (`not-sent`, `timed-out`, `possibly-pending`, …) — the same text and the
  same withdraw guidance a pi or Go peer's ask returns — and classifies the
  failure from the broker's own facts (the row's `outcome`, the 504's
  `timeout: true`), never from the error's prose; the raw wire text only
  reaches the log line. A failed `/wait_reply` also retracts the ask
  (`POST /cancel_message`), as the pi and core ask paths do, so a reply that
  arrives late finds no edge instead of landing where nothing waits; the
  retraction is best-effort and never replaces the ask's own outcome.
  Every other action and every call made while the layer is off passes
  through to the MCP server. The mod does not register its own tool under
  `mcp__avenor__*`: the plugin also ships an MCP server named `avenor`, and
  the host refuses such a registration as a replacement for it.
- **Reply:** an ask this session *received* lives in the hook's own
  correlation table, not in an edge the MCP server can claim, so the hook
  also serves `reply`: `{action: "reply", reply_to: "<message id from the
  frame>", message}` is sent along the same reply-edge send `SendMessage`
  uses, and answers the router's reply result (`reply to "av1…" delivered`).
  A `reply_to` the hook does not hold — an ask it never received, or one it
  already answered — passes through to the MCP server, whose own
  `edge-absent` refusal is then the honest answer.
- **Receive:** the mod holds a long-poll subscription on the broker's
  `POST /poll-control` (agent rows only) for the session's life. An inbound
  ask is submitted as a prompt when the session is idle — it starts its own
  turn — and appended into the conversation as the user-role row the turn
  reads like a steer while a turn is running. The sender is the broker's
  own display name for the run, never a field of the message text. An ask's
  frame tells the model to answer with `SendMessage` to `avenor:<run id>`,
  which rides that ask's edge. A tell opens no edge, so its frame carries no
  reply instruction; the peer's run id and message id stay in the header for a
  reader that answers with a new message.

The `message` tool's `ask` target accepts a plain run ID, label, or `self`;
`avenor:<run id or label>` remains an alias. `SendMessage` still requires the
`avenor:` prefix. The hook handles both the direct MCP name
`mcp__avenor__message` and the plugin-scoped name
`mcp__plugin_avenor_avenor__message`, so asks and replies use this session's
identity with either plugin loading form.

Tested Claude Code version: **2.1.311**. There is no `engines` pin in the
manifest, so the mod gates itself at runtime with `$.session.version()`: on an
older release the layer logs one line (peer layer off) and disables itself
instead of erroring — every send (an `avenor:` address included) passes
through to the normal pipeline and no subscription runs.

## Bootstrap

Credentials ride the environment, using the same names the avenor launcher
already uses for its peers:

- `AVENOR_BROKER_URL` — http:// base of the `avenor stable` supervisor's
  broker (its own process; the port is ephemeral).
- `AVENOR_RUN_ID` — the run this session joins as.
- `AVENOR_BROKER_TOKEN` — the credential this session was handed for that
  run. A provisioned launch's is a one-shot attach credential (below); a
  hand-exported shell has none, so it self-registers instead.
- `AVENOR_SESSION_NAME` — optional display name, posted to the broker's
  `/rename` by a session that self-registers; the posted name is what
  `avenor:<label>` resolution and peer lists see. It falls back to
  `AVENOR_LABEL`, the launch identity every avenor launch exports, so a
  hand-exported shell can keep using either spelling. A provisioned run posts
  nothing: the supervisor already registered it under the label peers address,
  and the launch copy of this variable only records the identity as the child
  joined it.

A self-registered session with no `AVENOR_SESSION_NAME` or `AVENOR_LABEL`
registers under a label from the work it is in: `claude-<repo>`, where `<repo>`
is the base name of the git top-level of the session's project root (for a
linked worktree, the worktree's own directory). The branch is not part of the
label, so it never goes stale. A broker on another machine puts this machine's
short hostname first (`<hostname>-claude-<repo>`); a loopback broker, or one
reached by this machine's own name, adds none. A six-character run-id tail
(`claude-notes-a001f5`) is added where the name alone cannot be trusted to be
unique: outside a repository (the directory stands in for the repo), when a
listed peer already holds the label, and when the listing cannot be read. The
label goes through `/rename` marked as the harness's default rather than a
person's choice, so a broker that checks names makes it unique instead of
refusing it, and a person's `/rename` still replaces it; it is chosen once at
start, so two sessions that start at the same moment can still both read a free
label. The derivation is pinned by
`schemas/session-name-rule.json`.

A self-registered session answers its own `peers` calls. At start the layer
writes an owner-only record of the session's broker identity to
`<AVENOR_HOME or ~/.avenor>/peers/claude/<run id>/identity.json` and
removes it when the session ends (a `/clear` or a resume keeps it, because the
run goes on). The record is keyed by the broker run, and is written only for a
loopback or `https` broker URL, the only ones the server accepts. A `tool.call` hook adds the record's path to each `peers` and `spawn` call
as `claude_peer_file`, replacing any path the model supplied. The Codex hook
refuses a call that carries any host's peer binding argument. The MCP server
then runs the shared router as that run, through the broker the run registered
on. `peers last target=self` reads the session's own run, a `peers rename`
without a `session_id` renames the session, and the list marks the session
`(self)`. Provisioned runs write no record and keep the supervisor's answers.
`message` is unchanged: the layer's own hook still serves `tell`, `ask` and
`reply`, and `withdraw` and `resume` still go to the supervisor. The server
accepts `claude_peer_file` on `peers` and `spawn` (so spawned children push
lifecycle transitions into this session's broker inbox).

A self-registered session's name follows Claude Code's `/rename`. After the built-in
command runs, the layer reads the title it recorded (the last `custom-title`
record in the session transcript, so a bare `/rename`'s generated name counts)
and posts it to the broker's `/session_name`, which ranks a human-chosen name
above the model, launch and environment labels. A resumed session posts the
title it already has when it starts. The broker's name rule decides what it
accepts: a refused title is logged, and peers keep the previous name. A provisioned run publishes no title: its transcript opens with
the launch label, which no person chose, and the supervisor's label stays the
name peers address.

The layer picks one of two identities at `session.start`, and which one it is
turns on the credential:

- **Child run (provisioned).** `AVENOR_RUN_ID` and `AVENOR_BROKER_TOKEN`
  together are an identity someone else already holds. This is what a spawned
  Claude child gets: the avenor supervisor provisions a broker run for every
  child it starts and hands the run id, its one-shot attach credential, its
  label and the broker URL to the child through the launch environment. The
  credential is minted in process by the broker that provisions the launch; no
  route mints one, and `/register` answers only the run credential. The
  layer trades that credential at `POST /attach` for the run's own, and then
  behaves as the run — no `/register` call, and no name write, so the label
  the supervisor gave the run survives. The child appears in peer
  lists as the same run `avenor control list` shows, under the label it was
  spawned with, and its broker record belongs to the supervisor, which retires
  it when the run ends.

  The credential is single-use, and that is what keeps one run to one inbound
  consumer. A session spawned from a provisioned session's own shell inherits
  its environment, so it presents the credential its parent already spent: the
  broker answers `409 attach-consumed` and the layer disables itself with that
  reason (the log line names it) instead of putting a second poller on the same
  queue. A resume or a retry is a fresh launch and gets a fresh credential, so
  the new session attaches normally while the old grant is dead.
- **Top-level session (self-registered).** Without a credential (an
  `AVENOR_RUN_ID` alone only pins the id) the session registers itself through
  the broker's open `/register` route and the minted token travels only to
  this process. That is the session you started by hand: export the variables
  in the shell that launches `claude`, or set them under `env` in
  `~/.claude/settings.json`. A record that route created belongs to whoever
  registered it, so the supervisor never adopts it for a launch it provisions:
  a run id registered before the launch reaches the broker leaves that child
  with no peer identity rather than with a credential its registrant holds.

A hosted child never inherits a launching session's copy of those names:
avenor's terminal launcher strips `AVENOR_BROKER_URL`, `AVENOR_RUN_ID` and
`AVENOR_BROKER_TOKEN` (a tmux pane would otherwise pick up whatever the tmux
server held) and exports only what it provisions. `AVENOR_SESSION_NAME` goes
further: it is never provisioned at all, so it is stripped like the launch
identity it was duplicating, and the label arrives once, as `AVENOR_LABEL`. So
a child is a peer exactly when avenor made it one; a session started by hand
in a shell that exported them is a peer on its own terms.

What a launch provisions reaches a tmux pane through a file, not through the
`new-session` command: that command string is argv, readable by any local
process through `ps` or `/proc/<pid>/cmdline`, so the pane sources a mode-0600
file in a mode-0700 directory this launch owns (`unset …; . <file>; exec
claude`) and the launcher removes it when the session's terminal is torn down.
The PTY launcher passes the same entries as the child's environment, where
they already belong.

Without `AVENOR_BROKER_URL` the layer stays off with one explanatory log line,
and so does a registration or attach the broker refuses — the reason reaches
the session's log either way.
Same-UID local tool, per the repo's threat model: the broker's local routes
trust the loopback user, and the mod keeps its token in memory only. Nothing
about the layer is hardened beyond that model.

## Spawning runs (the MCP surface)

The MCP tools (`avenor` server in `.mcp.json`) are the unchanged surface:
`spawn`, `status`, `result`, `message`, `peers` and friends. A spawned run on
this machine is addressable by its broker label via `avenor:<label>` as soon
as `GET /sessions` lists it — and a spawned Claude run lists itself, because
the plugin it loads joins the run the supervisor provisioned for it.

## Limitations

- Provisioning is the default `claude` backend's: a spawned child joins as
  its run and takes inbound asks, but the supervisor still owns the run's
  record and retires it when the run ends.
- The reply correlation is a heuristic: a plain send to a peer with a
  pending inbound ask answers the most recent one. An explicit `reply`
  action names the ask instead, so concurrent asks from one peer can each be
  answered; the table keeps the newest 128 unanswered asks.
- The pass-through `turn.start`/`turn.complete` counters log one benign
  "hook skipped: returned the wrong shape (no result)" notice per turn; the
  turn events themselves proceed untouched.
- A hot `/reload-plugins` does not re-run `session.start` (verified live:
  nothing re-registers, no fresh log line), and the armed layer keeps serving
  the session unchanged across the reload — an inbound ask and an outbound
  send both worked immediately after a live reload. Restart the session to
  run new module code.
- A self-registered Claude run does not request a lease or retirement. Its
  broker record can remain listed after the session ends; the opt-in lease
  used by top-level Pi peers does not change that lifetime.
