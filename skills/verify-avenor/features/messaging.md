# Messaging — the message tool and the peers tool

The merged surface that replaced the separate send/ask/reply/cancel/follow-up
tools. One tool routes six actions, one tool lists/renames/reads sessions, and
every surface returns the same snake_case result object
(`schemas/message_route.result.json`).

## Sub-features

`avenor_message` (MCP surfaces register the same tool as `message`):

- `tell` — deliver text, no reply edge. Result: `sent` with `message_id`.
- `target: "parent"` — from a spawned child, send
  `avenor_message({action:"tell", target:"parent", message:"..."})` without
  listing peers. Verify the parent receives one copy. Rename the parent and
  repeat with `ask`. Verify the reply and that a peer on another node with
  the same label receives nothing. Spawn a grandchild and verify its tell
  reaches only the child. Adding `node` must return `invalid_request`.
  A top-level caller gets `no_parent`; a child whose parent ended gets
  `target_unavailable`. Neither call sends a message.
- `target: "operator"` — from a spawned child of a linked supervisor, `ask` with
  a short `timeout_ms`. Attach at the hub with the operator token and verify one
  copy. Reply, and verify the child's inbox receives it from `operator`. On a
  hub without an operator token, expect `target_unavailable`. Adding `node`
  returns `invalid_request`.
- `ask` — deliver text and wait for one reply. `timeout_ms` is a whole number of
  milliseconds, `0`–`600000`; absent or zero uses the shared 600 s cap. The wait
  is bounded, but the ask keeps its edge until it is answered, withdrawn, or its
  acceptance deadline passes (twenty minutes), so an answer that arrives after
  the wait is delivered to the asker as an ordinary inbound message. Results:
  `replied` (with `reply`), `sent`, `timed-out`, `withdrawn`, `edge-absent`,
  `possibly-pending`, `lost`, `not-sent`, `auth-rejected`.
  Leave one ask queued and drain another without answering. Verify `timed-out`
  reports `picked_up: false` and `true` respectively, plus the current
  `target_status`. Across branches, verify `picked_up` is absent. With
  `return_if_busy: true`, an active inbox and a running target, expect `sent`
  after about one second, then exactly one inbox message when the target
  answers. A faster answer returns `replied`. With an idle target or no inbox
  consumer, verify the normal timeout still applies. Stop the consumer or let
  the target go idle during the first second. An answer at two seconds should
  return `replied` within a longer wait, not arrive as an inbox message.
- `reply` — answer an inbound message: `reply_to` is the message id, `message`
  is the answer. An ask this surface received is answered through its claim. A
  tell has no claim: the broker routes the reply back to the tell's sender, so a
  reply to a tell returns `sent`. The reply carries its own route key
  (`<id>.reply`) and the id it answers, so the recipient can answer the answer;
  an `ask` result with outcome `replied` carries that route key as `reply_id`. A
  message id with no route answers `edge-absent`.
- `withdraw` — retire a pending ask by `message_id`. A timed-out ask keeps its
  edge, so it is still pending and a withdrawal retracts it; only an ask that
  already ended (replied, withdrawn, expired) keeps its own outcome, reporting
  `ask "<id>" timed out; nothing was withdrawn`.
- `resume` — continue a finished run with a new public run id and distinct
  `sentinel_file`/`on_event` paths. Without an explicit label, warm continuation
  keeps a harness name; otherwise the prior label gains `-followup`.
  Cold continuation always uses the follow-up label unless `label` overrides it.
- `control_reply` — retained in the contract for the retired claude-channel
  sidecar; every surface reports `unsupported_action`.

`avenor_peers` (MCP: `peers`):

- `list` (the default) — one record per visible session: `run_id`, `label`,
  `kind`, `status`, `backend`, `model`, `dir`, and — when the peer published
  one — `working_on` plus `working_on_updated_at` (unix seconds). A record with
  a blurb renders a `working on:` line with the blurb's age under its own
  line. Blurbs are peer-published text, so every render wraps them as
  untrusted channel content — `<channel source="agent-agent"
  from_run_id="…">…</channel>`, XML-escaped — and a block that shows at least
  one blurb appends the canonical untrusted-content directive once, the same
  treatment a peer message gets on delivery.
- `rename` — `name` (and optional `session_id`): the caller renames itself, the
  owner renames the supervisor. Result: `renamed {run_id, label,
  previous_label}`; the persisted label shows in the next `list` and a
  `session.renamed` line appears on the **control stream**, not in the target's
  event log.
- `last` — read one peer's recorded last agent message (`target`: run id, label
  or `self`). Result: `last {run_id, runtime_id, label, final_output,
  stop_reason, final_output_truncated}` plus rendered text.
- `update` — `working_on` (optional, ≤512 code points, no control or
  formatting characters): publish, replace, or — omitted or empty — clear the
  caller's own blurb. Result: `updated {run_id, working_on}` with outcome
  `updated`, or outcome `cleared` for an empty blurb. The write is self-only:
  the owner publishes the supervisor session's blurb, a broker run its own.
- `search` — `query` plus optional `repo` and `harness` filters (at least one
  required). Matches the live roster the `list` action reads — a retired peer
  is never a match — case-insensitively: `query` against label and blurb,
  `repo` against the working directory, `harness` against the backend. The
  result keeps `matched_on` (run id → the fields that matched), and the
  rendered block names why each peer matched. Structured:
  `search {query, repo, harness, matches}`.

## How to get to it (user POV)

A host agent session owns the supervisor and its broker: a `pi` session carrying
the `@dougbots/avenor-pi` extension (host mode) or an MCP host attached to
`avenor mcp`. It spawns children; children talk to it and to each other. A child
gets the same two tools over its inherited broker (the extension in sub-agent
mode, or the Go `avenor channel-tools` MCP server that the `opencode-acp`
backend injects).

## Driving it with the avenor binary

Three drives matter. Work inside one scratch dir under the checkout's `.cache`
(never `/tmp`) and one evidence dir that outlives cleanup. The discovery drive
below proves `update` and `search` without any model call: one agent publishes
its blurb, the other finds it by topic, and a retired peer stops being a live
match.

```sh
# Publish/discover drive (no model calls; everything through the real binary).
SCRATCH=$REPO/.cache/verify/v1/peers-discovery
EVIDENCE=$REPO/.cache/verify/evidence/peers-$(date +%Y%m%d-%H%M%S)
mkdir -p "$SCRATCH" "$EVIDENCE"
export AVENOR_HOME=$SCRATCH
(AVENOR_HOME=$SCRATCH setsid "$AVENOR_BIN" stable \
  --control-socket "$SCRATCH/control.sock" --broker-addr 127.0.0.1:0 \
  --idle-timeout 0 > "$EVIDENCE/stable.log" 2>&1 & echo $! > "$EVIDENCE/stable.pid")
# The supervisor publishes the broker URL beside the socket.
BROKER=$(cat "$SCRATCH/control.sock.broker.url")

# Agent A registers as a peer and publishes its own blurb — the same
# POST /working_on write a child surface drives.
curl -s $BROKER/register    -d '{"run_id":"verify-peer-1","token":"tok-verify","peer":true}'
curl -s $BROKER/working_on  -d '{"run_id":"verify-peer-1","token":"tok-verify","working_on":"Wiring the dsh package parity follow-up"}'

# Agent B is the supervisor session over MCP stdio (JSON-RPC; initialize first).
"$AVENOR_BIN" mcp --transport stdio --supervisor-socket "$SCRATCH/control.sock"
#   tools/call peers {"action":"update","working_on":"Verifying peer discovery by topic"}
#     → text: run "supervisor" now reports working on "…"; structured updated {run_id, working_on}
#   tools/call peers {"action":"list"} → the list block shows each blurb with
#     its age, and a peer with no blurb renders as before
#   tools/call peers {"action":"search","query":"dsh package"} → matches agent A
#     by its blurb: matched the query "…" in working on: <channel …>…</channel>,
#     with the untrusted-content directive once per block; matched_on names it
#   tools/call peers {"action":"search"} → invalid_request naming the criteria
#   curl -s $BROKER/retire -d '{"run_id":"verify-peer-1","token":"tok-verify"}'
#   tools/call peers {"action":"search","query":"dsh package"} → No peers match
#     (a retired peer is never a live match)
#   tools/call peers {"action":"update"} → run "supervisor" cleared its
#     working-on blurb; the next search for the cleared text matches nothing

# Cleanup: control shutdown graceful, then kill the recorded PID only, and
# remove the scratch dir. Keep the evidence dir.
```

```sh
REPO=$PWD
SCRATCH=$REPO/.cache/verify/v8/messaging      # keep this short: see Gotchas
EVIDENCE=$REPO/.cache/verify/evidence/$(date +%Y%m%d-%H%M%S)
mkdir -p "$SCRATCH/work" "$SCRATCH/avenor-home" "$EVIDENCE"
export AVENOR_HOME=$SCRATCH/avenor-home
export AVENOR_BIN=$REPO/.cache/avenor-bin
go build -o "$AVENOR_BIN" ./cmd/avenor
mise run js-pi-build
```

Spawned `pi` children load the installed `@dougbots/avenor-pi`, so a drive must
point them at this checkout's build. Children are launched as plain `pi`, so put
a shim first on `PATH` (the supervisor and its children inherit it); the host
itself is launched with the extension named explicitly:

```sh
mkdir -p "$REPO/.cache/verify/bin"
cat > "$REPO/.cache/verify/bin/pi" <<EOF
#!/bin/sh
exec $(command -v pi) --no-extensions --extension "$REPO/packages/pi/dist/index.js" "\$@"
EOF
chmod +x "$REPO/.cache/verify/bin/pi"
export PATH=$REPO/.cache/verify/bin:$PATH
```

Launch the host as a long-lived RPC session (no `AVENOR_BROKER_*` in its
environment, so it is a host, not a child). RPC is what makes every tool call a
structured record:

```sh
cd "$SCRATCH/work"
pi --mode rpc --no-session --no-extensions \
  -e "$REPO/packages/pi/dist/index.js" \
  --no-skills --no-context-files --model deepseek/deepseek-flash \
  > "$EVIDENCE/host-rpc.ndjson" 2> "$EVIDENCE/host-rpc.stderr"
```

`avenor_spawn` takes `model` too; pass `model "deepseek/deepseek-flash"` to keep
spawned pi children on the same model as the host (without it a pi child uses
the default model from the user's pi settings).

Drive it with a strict-JSONL client (split stdout on `\n` only) that sends one
`prompt` and waits for `agent_settled` before the next. Prompt sequence that
proves the host legs:

1. `Call avenor_spawn with dir "$SCRATCH/work", prompt "Reply with the single word OK and nothing else.", label "host-child-c", backend "pi", wait false.` then `Call avenor_result with run_id "host-child-c" wait true.` — the spawn result carries `run_id`, `label`, `effective_backend`; the result carries `runtime_id`, `session_id`, `stop_reason`, `output`.
2. Spawn a second child that stays busy: `prompt "Use the bash tool to run: sleep 900. Then reply with the single word OK.", label "sleeper-pi", backend "pi", wait false.` — take its `runtime_id` from `avenor_status run_id "sleeper-pi" view "full"`.
3. **A child's ask to the host.** Spawn a child with `prompt` = `Perform these steps in order. 1) Call avenor_message with action "ask", target "supervisor", message "ping", timeout_ms 120000. 2) Write the tool result to "$SCRATCH/child-ask.json". 3) Reply with the single word OK.`, then prompt the host: `A child will send you an inbound ask. When it appears, reply to it with the single word pong using the tool and arguments the ask instructs.` The host's inbound steer carries the ask's `reply_to`; once it answers, the child's ask returns `replied` with `reply: "pong"` (read it from the child's `events.log` `result.details` — the child's own JSON copy is whatever text its model chose to write). `not-sent` here means the child posted a versioned message id without the broker's generation.
4. Promptly after step 1, while the Pi runtime is still parked (the default parked timeout is 30 minutes), call `avenor_message` with action `resume`, target `host-child-c`, message `Reply with the single word AGAIN and nothing else.` Record the returned `outcome: resumed`, new public `run_id`, `-followup` label, and new `sentinel_file`/`on_event`. Call `avenor_result` for that new run and confirm its output is `AGAIN`. Compare its `runtime_id` and `session_id` with step 1: both stay the same, although the public run id and per-turn artifact paths differ. Read both sentinels and event files to prove the original turn remains intact and the new turn completed separately. Do not shut down the supervisor between turns.
5. After the resumed turn ends, call `avenor_message` with action `tell`, targeting the resumed public run id, message `ping` — a tool error says the run is done and advises using action `resume` to continue it. (A tool error carries no `details` on this surface; the sentence is the observable.)
6. `Call avenor_peers with action "rename", name "host-renamed-supervisor"` then `Call avenor_peers` — the rename returns `renamed {run_id: "supervisor", label, previous_label}`, where `previous_label` is the supervisor's work-derived label (a non-empty label that is not the run id `supervisor`), and the next list shows the new label with `kind: "supervisor"`.
7. `Call avenor_workflow with action "cancel", workflow_id "wf-does-not-exist", actor "verify", reason "verify"` — the tool is registered on the host surface and answers a tool error whose text is `rpc error [-32000]: workflow not found: wf-does-not-exist`.

Start a control-stream tail before the rename (`./avenor control --socket
"$AVENOR_HOME"/sockets/*.sock tail > "$EVIDENCE/control-tail.ndjson"`); the
`session.renamed` line lives only there.

The same host session drives an `opencode-acp` child over the Go child surface
(`avenor channel-tools`, injected as MCP). Spawn it with `backend
"opencode-acp"` and a prompt that runs: `peers`, `peers rename`, `tell
supervisor`, `ask` the busy sleeper with `timeout_ms` 1500, `withdraw` that
`message_id`, `resume target "self"`, `control_reply`, `peers last supervisor`,
then write its results to `$SCRATCH/child-d.json`. The withdraw in step 5
retracts the timed-out ask: the wait ended but the edge stayed open, so the
withdrawal reports `withdrawn` and unqueues it. Only an ask that already ended
reports its own outcome with `ask "<id>" timed out; nothing was withdrawn`
(`withdraw reports a timed-out ask` in `schemas/message_route.conformance.json`
pins that rendering).

**The acceptance mesh.** Three agents in the one host session: the host plus
`mesh-a` and `mesh-b` (both `backend "pi"`, spawned with `wait false`). Each
child's prompt starts with a barrier ask to the host
(`ask supervisor "<label> ready"`, `timeout_ms 600000`) and a standing rule
that answers any inbound ask with `reply_to` as instructed. After the barrier the
child runs `peers`, `peers last supervisor`, `tell supervisor` and `tell` its
peer. It then makes its own asks to the host and its peer (`timeout_ms 180000`),
with a `bash sleep 45` window separating them so the peer is idle when the other
ask lands. The host prompt answers each ready ask with `go` and each later ask
with its own text. Then it does `peers`, an immediate `peers last mesh-a` (the
empty result, while mesh-a is still blocked in its barrier ask), tells to both
children, and asks to both children. Wait for both children with
`avenor_result`, then read `peers last` of each.

**Observable end state (the proof).** All of it is structured, never transcript
prose:

- `host-rpc.ndjson`: one `tool_execution_end` per `avenor_message`/`avenor_peers`
  call whose `result.details` is the snake_case object (`outcome`, `run_id`,
  `sentinel_file`, `on_event`, `renamed`, `last`, …). Tool denials are
  `isError: true` with `details: {}` and the shared sentence in
  `result.content[0].text`, so a denial is proven by that sentence.
- The child's own event log (`$AVENOR_HOME/runs/<public run id>/events.log`):
  `tool.call`/`tool.call_update` carrying `rawInput` and the tool result. A pi
  child records the structured result as `result.details` on the completed
  `tool.call_update`; the `opencode-acp` child records `rawOutput.output` (the
  render text) plus `rawInput`. The public run id is the spawn result's
  `run_id`, never the label.
- Original and resumed sentinels: `DONE`, matching `SESSION=`, and
  `STOP_REASON=`; their distinct paths and event files preserve each turn.
  Compare public run ids from the tool results, not sentinel `RUN=`, which names
  the supervisor run rather than the public child run. Compare `runtime_id` in
  the results to prove the parked runtime was reused.
- `control-tail.ndjson`: `session.renamed` with `runtime_id`, `label`,
  `previous_label` (the supervisor's work-derived label for a supervisor
  rename, the child's `rt_N` for a self rename).
- `$AVENOR_HOME/sockets/*.sock`: shut the supervisor down through the control
  plane (`avenor control --socket <sock> shutdown graceful`) and close the
  host's stdin.

### Placement for delegated Poo runs

Start a disposable supervisor with `--mcp-launch-wrapper-policy` pointing
to a [named wrapper policy](../../../docs/backends.md#named-wrappers). Use
two different IDs and descriptions. Have one wrapper write a marker in the
requested working directory before it runs `exec "$@"`. Spawn a wrapped
Poo parent with `--messaging=true --delegation` and inspect the first provider
request.

- `avenor_spawn` exposes both IDs under `placement.enum` and their
   descriptions, without either wrapper's executable path or arguments.
- Select the marker wrapper through `placement`. Check the child starts in the
   requested directory, the marker exists there and the parent receives a
   successful spawn result. Omit `placement` for a fresh directory. Confirm the
   handling supervisor uses its normal launch behavior: the child runs there
   without a marker.
- Pass an unknown ID through `avenor spawn --placement` with the
   live parent coordinates. Expect an error and no new child. Restart without
   a policy and verify a new delegated parent has no `placement` field.

### Failed poo children

Spawn a poo parent with `avenor control --socket "$SOCK" spawn --backend poo
--delegation` in a scratch directory. Have it spawn a child on a provider
that has exhausted its quota. After `avenor_status` reports `ended`, have
that parent call `avenor_await` with `background: true` first by label and
then by runtime ID. Check the generated tool results, not just the CLI:
each wait returns one JSON object with `phase: failed` and a `reason` that
matches the child's `session.end` stop reason (`quota_exhausted`).

Spawn a replacement on a working provider in the same directory. Search
with `avenor_peers` using `action: search` and the directory name as `repo`.
The failed child must not appear as running. The live replacement must be
visible, and awaiting it must return its final output.

### What `last` proves, and its three shapes

`last` is a **record read, not a transcript read and not a live poll**. The
record is written when a run's turn ends: `broker.Recorder.Feed` on the child's
`session.end`, and the host's own `turn_end` handler (`session_last_set`) on Pi
or per completed assistant `message.updated` in the OpenCode plugin.

- `header` + `final_output` when the record carries text: the rendered text is
  `**Last message from "<label>"** (run "<run_id>", stop reason: <reason>)`
  followed by the text. This is how a peer reads another agent's own words.
- `no_text` when the record exists with empty text: `run <id> finished (stop
  reason: <reason>) with no final text`.
- `empty` when no record exists yet: `run <id> has no completed turn yet`, with
  empty `final_output` and `stop_reason` in the structured object. A child that
  is blocked in its first `ask` is the deterministic way to see it.
- `stop_reason` comes from the backend's own terminal vocabulary (`end_turn`,
  `tool_use`, `aborted`, `error`, …), so a record's presence also proves the
  turn producer ran.

### The ask-serialisation rule

An `ask` blocks its caller, and an inbound ask reaches the target as a steer
(`pi.sendUserMessage(..., {deliverAs: 'steer'})`), which the model can only
answer between its own tool calls. Any multi-agent drive must therefore give each
asker a window in which the peer is idle: a barrier ask, or a `bash sleep` in
the responder's own turn, and a generous `timeout_ms`. Two agents that ask each
other at the same moment deadlock until a timeout; with the generation pinned the
broker instead refuses the second ask (`mutual-ask` → `not-sent`, also the
symptom of a child asking the host while the host's ask to it is still pending).
A `timed-out` or refused mesh ask means the ordering rule was broken, not that
the tool misbehaved.

### A mesh's expected evidence

For three agents (host + two children) each must see the other two: every
`peers list` names the other two (a child sees the supervisor as
`run_id: "supervisor"`, `kind: "supervisor"`), all six ordered pairs exchange a
`sent` tell and a `replied` ask whose `reply` names the responder, every agent
reads the other two with `last`, and no result reports `withdrawn` or
`timed-out` on its own.

## The bound generation

The broker admits a *versioned* message id only in the generation that minted it.
(Versioned ids are `newMsgID()`'s `av1.<stamp>.<hash>` shape; the ask store mints
one generation.) A child therefore pins the generation `/sessions` advertises,
once, and sends it on `/send`, `/wait_reply` and `/cancel_message`. A reply
carries none: the broker resolves a reply's edge against its own current
generation.

Both child clients obey this rule. The Go child reads it in `Prepare`
(`internal/childmessaging`), and the Pi extension delegates child messaging
through `avenor bridge` (`internal/bridge/session.go`), which calls the same
`Prepare` path on bind.

An id posted without a generation is refused `409 generation-mismatch`, which the
tool reports as `<id> was not sent to "<target>"; nothing is pending`. That is
the symptom to look for when a child's `ask` fails but its `tell` works: a tell
takes the fire-and-forget path, which never checks the generation.

## The published input schema

MCP surfaces publish `schemas/message.input.flat.json` and
`schemas/peers.input.flat.json`, compiled by `internal/messaging/cmd/genschema`
from the per-action unions in `schemas/message.input.json` and
`schemas/peers.input.json`. The flat form keeps every action's properties, each
property's JSON type and limits, and an `action` enum carrying the union's
default (`list` for `peers`) and one description that names every action and
what it does; it has no `oneOf`/`anyOf`, and its required set is the intersection
over the actions — `action` for `message`, nothing for `peers`, whose `list`
action takes no arguments. The union stays the contract source and the router
keeps sole ownership of admission, so a flat-schema call that breaks a per-action
rule is refused with the same `invalid_request` and repair text as before.

This is what makes `timeout_ms` and an object `payload` usable through the
`opencode-acp` child: OpenCode 1.15.5 sends an integer or an object as a JSON
string when the published schema is a union, and keeps the type when it is flat.
The Pi extension (TypeBox) and the OpenCode plugin (`tool.schema`) already
declare flat parameter objects and never publish the union, so they were
unaffected.

## Known limits today

Read these against the binary before promising the drive above works end to end.

- **Pi resume requires the parked process.** A finished Pi turn can resume
  warm while its runtime remains parked in the same supervisor. Once reaped
  (default parked timeout: 30 minutes) or after supervisor shutdown, its
  `--no-session` session cannot be resumed across processes; an expired run is
  reported as not resumable. Do not treat that cold-resume refusal as proof
  that warm resume failed. Timeout and killed runs are not resumable.
  An unread Pi inbox does not block warm resume; its messages remain queued
  for the consumer. Providers that automatically inject broker messages still
  refuse warm admission while messages are queued or being delivered.
- **A `tell` to the host arrives as an ask-shaped steer.** The host's ask poll
  drains the supervisor's control queue, which also carries fire-and-forget
  messages; such a message has no `message_id`, so the delivered steer instructs
  `reply_to: ""` and an answering model gets `reply ... edge-absent`.
- **A `tell` (or a `reply`) to a child is also surfaced as an ask.** The child's
  `/poll-control` poll reads every `agent_message` from its control queue, and a
  tell carries its own `message_id`, so the child's steer names a real
  `reply_to`; a model following the standing reply rule answers it, and because
  that reply is again delivered to its target's control queue the two agents can
  trade replies (`<id>.reply.reply…`, all `edge-absent` after the first). It is a
  poll-shape issue, not a generation one: the mesh still completes, but a
  child's final text is whatever the last reply attempt left.

## Gotchas

- **Keep `$AVENOR_HOME` short.** The supervisor binds
  `$AVENOR_HOME/sockets/avenor-mcp-<pid>.sock`; a path over roughly 107 bytes
  fails to bind and the extension reports `avenor exited with code 1 during
  startup` (a `.sock.dead` tombstone with `reason=start_failed` is the tell).
  `.cache/verify/v8/<drive>/avenor-home` is short enough; a deeper name is not.
- **Never install the extension into `~/.pi`.** Pass it with `-e` for the host and
  through the `pi` shim for children.
- **`opencode` needs a config it accepts.** The installed
  `~/.config/opencode/opencode.json` is rejected by opencode 1.15.5
  (`Unrecognized key: subagent_depth`, then missing `modalities.output`), and
  `opencode acp` exits before the ACP handshake. Point `XDG_CONFIG_HOME` at a
  scratch config (model + provider only, no plugins) for the child; the avenor
  backend merges its own MCP server into that.
- A child's ask of a *finished* run is queued with no reader and the asker waits
  out `timeout_ms`; `target-unavailable` means the run is not registered, not
  that the broker is down.
- A rename replaces the label (it is an alias, not an extra name): after a
  child renames itself, `target "<old label>"` answers
  `no run matches "<old label>"`; address it by its new label or its run id.
- The spawn argument is `dir` on every surface; a `tell`/`ask` target is a run id, a
  label, `self`, or `supervisor` — a public run id is a host-surface concept, not
  a broker address.
