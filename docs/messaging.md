# Messaging Transport

## Peer groups

`GET /groups` lists groups. `GET /groups/{name}/posts` reads the roster, pin and posts after `after_seq`. Send mutations with `POST /groups/{name}/join`, `/groups/{name}/leave`, `/groups/{name}/posts`, `/groups/{name}/summary` or `/groups/{name}/close`. Observers can read but cannot mutate.

For example, `GET /groups/orders-v2/posts?from=Alice&query=decision&before_seq=80&tail=true` returns the latest matches in chronological order. Both sequence bounds are exclusive. Zero disables the upper bound. `from` (256 UTF-8 bytes) matches a saved label without regard to case or an exact run or conversation ID, even after the author leaves. `query` (256 bytes) matches a substring of the body without regard to case (newlines and tabs allowed). Use `omit_posts=true` for the pin and roster alone.

A linked supervisor proxies hub operations through the parent link with the caller's credentials. It does not replay uncertain writes or fall back to local storage. `Conversation.Groups` projects active memberships for peer discovery. Branch-local names use `local:` on a linked supervisor and never travel upstream in run claims. See [peer groups](groups.md) for scope and delivery rules.

## Transport contract

Avenor's broker asks — one run sending another a question and waiting for the
reply — run on one shared transport contract. The local broker, the host client
and the in-process implementation all report the same outcomes, the same typed
errors and the same message-ID rules, so an ask behaves the same whichever
transport carries it.

## Packages

| Package | Role |
|---|---|
| `internal/messaging` | Leaf contract: request/result types, the `Transport` and `Seam` interfaces, the outcome vocabulary, the v1 wire error classes, the message-ID minter. Depends on the standard library only. |
| `internal/messaging/askstore` | Ask state: admission, edges, terminal fences, pruning and generation rotation, over an optional delivery backend. |
| `internal/messaging/askclient` | The single Go ask client. Owns send→wait→withdraw ordering and renders results for the tool surfaces. |
| `internal/messaging/inprocess` | Runs the transport in the same process, over the store. |
| `internal/messaging/localhttp` | Drives the local broker router over its authenticated HTTP endpoints. |
| `internal/messaging/hosthttp` | The v1 host client, used against the protocol fixture. |
| `internal/messaging/internal/httpbase` | Shared HTTP request/envelope helpers for the two HTTP transports. |
| `internal/messaging/internal/hostfixture` | Test-only v1 server backed by a real ask store. |
| `internal/messaging/messagetest` | Shared suites: transport contract, store contract, failure matrix. |

`internal/messaging` never imports a sibling, so the dependency direction stays
`askstore`/`askclient`/`inprocess`/`localhttp`/`hosthttp` → `messaging`. A
transport that needs the store takes it as a parameter, and nothing outside
`_test.go` files imports `hostfixture`.

## Addressing runs

A broker message is addressed to a **broker run ID**, the key the broker
registered for the participant. It is not the public spawn run ID and not the
display label.

| Participant | Broker run ID | Registration |
|---|---|---|
| Supervisor | `supervisor` | Eagerly at supervisor start, before any child exists. |
| Spawned child | its runtime ID (`rt_N`) | Before the child's backend starts, so it can poll and reply. |

`/register` and `/attach` return `node` when the broker knows the run's verified
node or its local origin. Codex and Antigravity show it at startup. An unknown
node is omitted.

Activity on `/heartbeat` can include `repo`, the repository name derived from
Git's common directory. `Conversation` and `PeerRecord` carry it alongside
`dir`, so `peers search(repo="avenor")` finds linked worktrees even when the
path doesn't contain `avenor`. Search also matches `dir` for older peers.

The supervisor's default display label is `<repo>[@branch]`. It uses the git
root's base name and omits the branch on `main`, `master` or detached HEAD.
The supervisor sanitizes the label, truncates it to 64 runes and adds `-2`…`-9`
if another run already holds it. If the repo name is unusable, it tries the
directory's base name, then the literal label `session`; the reserved
references (the empty reference, `self`, `parent`, `supervisor`, `operator`) are never used as
labels. The supervisor's resolved label follows one precedence: the
harness's session name, then an explicit label, then the work-derived
default, then the run id.

A spawned `pi` child asks through its inherited broker credentials. That path
sends `to_run_id` after resolving a label through the broker's visible peers,
the same ladder the host's message tool ask uses, but it never resolves a
public spawn ID first. A child asking its supervisor therefore has
to use `supervisor`. Asking `rt_N` addresses that child, not the supervisor. A
child asking a sibling uses the sibling's `rt_N`.

A direct child — one the supervisor runs through `runChild` — keeps its broker
run registered for the supervisor's lifetime: a spawn that ends on its own
removes nothing. An ask addressed to that child after it has ended is therefore
still admitted and queued against its run, where nothing reads it, so the asker
waits out its own timeout instead of being told the target is gone. Other
children do remove their runs. A loop or team teardown deletes its children's
runs, and a provider that owns a session-scoped run deletes it when its session
ends. For those runs `target-unavailable` can mean the run ended; for a run
nothing removed, it means the run was never registered on that broker.

Each OpenCode conversation binds through the owner control connection's
`message_bind`: the supervisor maps one (host, native session) pair to exactly
one broker run and returns that run's messaging credentials. The conversation's
messaging tools and its one inbound consumer authenticate as that run and
nothing else. A spawn the conversation starts names its own bound run as
`parent_run_id`, so a child's messages ride the same inbox the conversation's
feed consumes; a conversation whose bind cannot land advertises no parent route
at all, and neither does a spawn explicitly pointed at another supervisor —
that broker holds no record of the bound run, so its child starts without one.
The supervisor reclaims a bound run the broker reports dead and mints a
replacement on the next bind.

A DeepSeek Harness session binds as host `dsh` and gets its own minted run, so
each session's children ride a different inbox; the harness passes that run id
as `parent_run_id` for the spawns it starts.

The pi extension supplies it too, as `supervisor` — the run id, not the
display label — for host-mode spawns that reach this process's singleton
supervisor: omit `supervisor_id` or supply the singleton's own socket. The
supervisor registers that run eagerly, so the note
reaches the child without the spawner writing the address into the brief.

Spawns to a non-local supervisor omit the field because the host polls only its
singleton's ask queue. A pi session that is itself a child also omits it: its
spawns start a separate supervisor whose broker has no reader for this session.
These children need an address supplied in the brief; the extension does not
forward their asks to the parent.

## Poo feed surface

`SurfaceFeed` is the broker surface used by `avenor feed broker` and `avenor message`. For an enabled poo child, Avenor starts the broker feed as `avenor-inbox`; poo presents incoming messages to the model as `<feed name="avenor-inbox" …>` inputs. The feed drains the broker queue at most once and records incoming asks before delivering them. An ask's input names its message ID and instructs the model to answer by calling `avenor_message`:

```json
{"action":"reply","reply_to":"MESSAGE_ID","message":"answer"}
```

When the session offers no `avenor_message` tool, the note gives the same arguments through `call_cli` as `{"command":"avenor_message","args":{...}}`.

The `avenor_message` registry entry invokes `avenor message` as the child, with the entry's `message` argument delivered through stdin (`--message-stdin`) so the text stays out of the command's arguments. See [poo messaging](backends.md#messaging) for the switch, launch checks and credential visibility.

A host session Avenor did not launch has no broker credentials in its environment. Its feed instead binds the conversation on the supervisor that serves it — the one the operator configured with `--socket`/`AVENOR_SOCKET`, or the per-conversation socket derived from `--bind-host`/`--bind-session` (or their environment variables), which the feed starts and stops itself. The registered `spawn`, `status`, `result` and `message` entries read that binding per call instead of carrying a credential, and never start a supervisor. Only the feed binds. See [bound conversations](cli.md#bound-conversations).

A poo child given the `delegation` spawn option does not read a conversation binding: its own registry bakes `--socket` and `--parent-run-id` into the `spawn`, `status` and `result` entries, so its nested children name that child as their parent and report to its `avenor-inbox`. The parent run must be live on the supervisor; a retired run is refused at launch.

## OpenCode conversations

A bound OpenCode conversation runs the same pieces a poo child does, as the
conversation's own broker run:

- **Inbox** — the plugin starts one `avenor feed broker` per bound conversation,
  authenticated by the run's credentials in the child's environment (never
  argv). The feed's lock keeps a second consumer out, its parent-loss detection
  ends it with the host, and its ask records land in the same claim directory
  the reply path reads, so the feed and the reply share one claim store with no
  second copy.
- **Delivery** — each feed record becomes a prompt into the conversation, one
  record at a time in arrival order: the reader pauses the feed while a prompt
  is open, so a slow turn never reorders the inbox and a replaced or failed
  consumer delivers nothing further. A record a dying feed already wrote is
  still read and delivered; only the process's own close releases the inbox,
  so its replacement never starts into the dead consumer's lock. The
  plugin's frame marks the text as another session's words, never operator
  instructions, and maps the feed's `avenor_message` answer instruction onto the
  native `avenor_message` tool: when a record's trailing note says to answer,
  the conversation answers with `action: "reply"` and the record's message id.
  The feed's own refusal wording passes through untouched.
- **Reply** — `avenor_message` with `action: "reply"` runs `avenor message` as
  the conversation, so the Go claim store authorizes exactly the asks the feed
  delivered here; a second reply reports `edge-absent`. The plugin passes reply
  text through stdin, not command arguments. Tell, ask and withdraw use the
  shared broker adapter; resume stays owner-only.
- **Identity** — the conversation's native title publishes as its harness name
  (`/session_name`), and each settled turn publishes through the peer
  `/last_message` route in per-conversation order, so peers' name and last
  reads see the conversation they name. A conversation with no native title
  takes `opencode-<repo>` from its directory instead. A later rename outranks it.

A top-level OpenCode session can also register a direct hub peer from the node
client config (see [Enrolling a node](#enrolling-a-node)). It keeps its local
bound conversation for delegation. Unless the process carries provisioned child
credentials, the plugin reads `client.json` and registers an `opencode-*` hub
peer with `node_token`. It writes the peer record under `<AVENOR_HOME or
~/.avenor>/peers/opencode/<session>/identity.json` and drains that hub inbox
alongside the local conversation feed. `avenor_message` and `avenor_peers`
combine the local conversation provider with the hub peer provider; execution
and lifecycle tools stay on the local supervisor binding. If the local bind
fails, messaging, peer listing, and CLI replies still work through the hub
peer.

## MCP conversation launch

A trusted host that owns a native conversation launches Avenor's MCP server for
that one conversation:

```sh
avenor mcp --transport stdio \
  --bind-host <host> --bind-session <native-session-id> [--bind-output-fd <fd>]
```

`--bind-host` and `--bind-session` travel together, only on the stdio transport.
`--bind-output-fd` is optional alongside them: pass it when the launching host
also wants the credentials on an inherited pipe (for example, to start
`avenor feed broker`), or omit it when the host consumes messages through the
MCP server's own `avenor://inbox` resource. When supplied, the descriptor must
be a private pipe the host inherited, open for writing — never stdin, stdout or
stderr, which carry the protocol and its diagnostics, and never a file.

Before it serves a tool call, the launch binds the conversation on the supervisor
it owns, resolves the shared ask-claim directory (`<StateHome>/feed-asks/<BrokerKey>`),
and — if `--bind-output-fd` was supplied — writes the bind result (`broker_url`,
`run_id`, `run_token`, `generation`, `created`) as one JSON line on that pipe,
then closes it. The descriptor is close-on-exec before anything can be
autostarted, so no process the launch starts keeps the write end and the host
always reaches EOF. The credentials are kept in memory for the server's own
inbox and reply routing and never leave the process except on that optional
pipe: never in a log, argv, file, MCP tool/resource payload or child
environment. A launch that cannot bind (or hand off when a pipe was given) exits
non-zero without serving, and a host that stops reading the pipe fails the
launch inside the handoff window instead of stalling it. There is no unbound
fallback and no retry: a host that comes back relaunches, and a repeat bind of a
live conversation returns the same identity with `created: false`.

When a client subscribes to `avenor://inbox` (via `resources/subscribe` on MCP
`2025-11-25` or `subscriptions/listen` on `2026-07-28`), the MCP server acquires
the same per-(broker, run) advisory lock `avenor feed broker` takes
(`<StateHome>/feed-locks/<BrokerKey>.lock` via `durablefile.TryLock`), polls the
bound run's broker inbox, writes ask-claim records to the same
`<StateHome>/feed-asks/<BrokerKey>` directory, and wakes the subscriber with
`notifications/resources/updated`. Because both consumers share the lock (within
the same state home / lock directory), the MCP inbox and `avenor feed broker`
never double-read the same run's inbox. Unsubscribing, EOF, or closing the
server stops the poller and releases the lock.

Every spawn the server forwards to that supervisor names the bound run as
`parent_run_id`, so a child's messages reach the inbox the conversation consumes.
`message` (all actions except `resume`) and `peers` speak as the bound run and
claim asks from `<StateHome>/feed-asks/<BrokerKey>`, so `message` with
`action: "reply"` works whichever path (`avenor://inbox` or `avenor feed broker`
using the default asks directory) delivered the ask. `avenor mcp` has no
`--asks-dir` override; asks recorded by a feed launched with a custom
`--asks-dir` must be answered through `avenor message --action reply --asks-dir`
instead. A spawn or message aimed at another supervisor uses no bound
identity — that supervisor holds no record of the conversation — and is never
asked to bind it. The supervisor is the one authority on the mapping: a parent
run it no longer holds live (removed, expired, retired, or minted before a
restart) is refused with `reconnect the host conversation to bind it again` and
is never adopted into a fresh record, so a child never reports to a parent
nothing reads.

## Child CLI messages

A child with broker credentials can use `avenor message --action tell`,
`ask`, `reply` or `withdraw` to route messages as its own run. The command uses the same
router as other messaging surfaces; see [avenor message](cli.md#avenor-message).
Use `--message-stdin` instead of `--message` to keep message text out of command
arguments. The command reads up to 1 MiB of valid UTF-8 from stdin and refuses
a read error or non-UTF-8 input without sending; `--message` text must be
valid UTF-8 too, and invalid UTF-8 exits 1 without sending. The broker also
applies a limit to the encoded payload.

A reply to an ask needs the claim record the feed wrote. Use `--asks-dir` if
the feed uses a non-default directory. A second reply, or a reply to an ask
without a record, reports `edge-absent`. The broker resolves a reply to a tell
without a claim record. A `timed-out` ask exits 0 and remains open to a later
reply; use `--action withdraw --message-id MESSAGE_ID` to close it.

On timeout, `picked_up: false` means the question is still queued. `true`
means a consumer drained it, not that the recipient read it. The broker omits
this field across branches. `target_status` reports the target's status after
the wait, when known. Older brokers can omit both fields.

Set `return_if_busy: true` on an ask to keep working while the target is
running. If the target is running and your inbox has a consumer at the
one-second check, the broker returns `sent` and delivers the reply to your
inbox. You can still withdraw the ask. A faster answer returns `replied`.
An active delivery loop or a continuing long poll counts as a consumer;
a one-off receive or `nowait` poll does not. The broker waits normally for
a target on another branch, a timeout of one second or less, or a missing
consumer. DSH always waits normally because it delivers inbox messages only
from tracked delegations. Pi's supervisor-host inbox also waits normally:
its individual receives do not establish a continuing consumer.

Each run gets its own directory under `feed-asks`. The default root is pruned
when a feed starts: records older than thirty days go, and a run directory left
empty goes with them. That window is a tradeoff rather than a wait bound. A
timed-out ask stays answerable until it is withdrawn, so a reply to one older
than the window reports `edge-absent` instead of landing. Losing an answered
ask's record changes nothing visible, because a second reply reports
`edge-absent` either way. Each record answers for its own age, so a run
directory a feed keeps writing to still has its expired records swept. The
directory itself is removed only when it is empty and untouched inside the
window. A feed creating its first record therefore cannot lose the directory to
a sibling's prune. Only the default root is pruned; a directory named by
`--asks-dir` is the caller's to clean.

## Transport contract

```go
type Transport interface {
	Send(ctx context.Context, req SendRequest) (SendResult, error)
	Wait(ctx context.Context, req WaitRequest) (WaitResult, error)
	Reply(ctx context.Context, req ReplyRequest) (SendResult, error)
	Withdraw(ctx context.Context, req WithdrawRequest) (WithdrawResult, error)
	Receive(ctx context.Context, req ReceiveRequest) (ReceiveResult, error)
	Peers(ctx context.Context, req PeersRequest) (PeersResult, error)
	Preflight(ctx context.Context) (PreflightResult, error)
	Close() error
}
```

Every request names the caller's own identity (`RunID` and `Sender`) and, where
it matters, the generation it expects. No transport reads ambient credentials or
infers a sender. `Close` marks the transport closed, ends every in-flight call
and joins its goroutines; a wait interrupted that way reports
`possibly-pending` with its message ID retained, and a second `Close` returns
nil. A wait that ends — timed out, interrupted, or disconnected — never closes
the ask: its edge stays open until it is answered, withdrawn, or its acceptance
deadline passes.

Limits: a wait is capped at ten minutes, a message ID's encoded acceptance
deadline may not exceed twenty minutes beyond the receiver's clock (one more
wait window after the asker's own wait ends), a transport cleanup budget is five
seconds, and a receive that names no limit drains 32 messages.

## Outcomes

`Outcome` values travel in the transport responses and in a failed ask's
`data.outcome`, so the strings never change meaning.

| Outcome | Meaning |
|---|---|
| `sent` | The receiver accepted the message. For an ask, an edge exists; for a reply, the answer was delivered. |
| `replied` | A reply was delivered to the waiting sender. |
| `timed-out` | The bounded wait expired before a reply. The ask stays open for a later one. |
| `withdrawn` | The sender completed a withdrawal. |
| `edge-absent` | No edge or waiter matched the request. |
| `auth-rejected` | The supplied credentials were refused. |
| `not-sent` | The ask provably never reached admittance. |
| `possibly-pending` | Transmission could not be confirmed. Retain the message ID and never re-send. |
| `lost` | The ask is provably gone and cannot appear later. |

A failed ask reaches tool surfaces as a JSON-RPC error whose `data` carries
`code` (the typed tool code), `outcome`, `message_id` and `wire_code`, omitting
the last three where the failure does not know them; `resume` and the
`session_*` verbs report the authority's decision and send `code` alone. What a
caller does next follows from `outcome`: `not-sent` may be re-sent, while
`possibly-pending` means retain the message ID and never re-send it — a wait
whose cleanup withdrawal confirmed a terminal fence is not `possibly-pending`.
Withdrawal is `message_withdraw` (or the message tool's `withdraw` action),
which accepts the retained ID.

Two rules follow from the table and are enforced everywhere:

- **No replay.** An ask that may have been transmitted is never re-sent, and a
  rejection never reclassifies it as `not-sent`. Only a send that provably never
  reached the receiver is `not-sent`.
- **A withdrawal fences first.** Withdrawal installs a terminal fence before it
  reports absence, so a send that is still in flight cannot land afterwards. A
  missing edge or a bare HTTP 404 is never proof of terminal absence.

## Tool input schemas

`schemas/message.input.json` and `schemas/peers.input.json` are the contract
source: one `oneOf` variant per action, each a complete object, and the router's
admission table is compiled from them. MCP surfaces do not publish that union.
They publish `schemas/message.input.flat.json` and
`schemas/peers.input.flat.json`, which `internal/messaging/cmd/genschema`
compiles from the same union: one `type: object` with the action enum, the
union's action default and its per-action descriptions as one summary, every
action's properties with their declared types and limits, no `oneOf`/`anyOf`,
and only a required key that every action requires — `action` for `message`,
nothing for `peers`, whose `list` action takes no arguments.

The split exists because a real MCP client loses argument types from a union:
OpenCode 1.15.5 sends `timeout_ms` and a `payload` object as JSON strings when
the published schema is `oneOf`, and keeps them typed when it is flat. Admission
is unchanged — the router still refuses a field outside the chosen action's set,
a missing field, a wrong type and an out-of-range value with the contract's own
sentence. The flat schema is client guidance; the union stays the contract.

A published schema carries no `pattern` either, for the same reason: every
client validates a tool schema with its own regex dialect, and OpenAI's has no
Unicode property classes. Publishing the `peers` rename pattern
(`^[^\p{Cc}\p{Cf}\p{Zl}\p{Zp}]+$`) made every pi turn on an `openai-codex`
model fail with `Invalid schema for function` before the model ran (avenor#578).
The union and the admission table keep the pattern, and the rename authority
enforces the same rune rule, so dropping it from publication refuses nothing
that was admitted before.

## Wire errors

Every transport error names one of these classes. The code is what the wire
carries, the status is what an HTTP peer answers with, and the outcome is what a
caller reports.

| Code | HTTP status | Outcome |
|---|---|---|
| `auth-rejected` | 401 | `auth-rejected` |
| `invalid-request` | 400 | `not-sent` |
| `generation-mismatch` | 409 | `not-sent` |
| `unsupported-protocol` | 400 | `not-sent` |
| `malformed-message-id` | 400 | `not-sent` |
| `message-id-expired` | 400 | `not-sent` |
| `message-id-horizon` | 400 | `not-sent` |
| `duplicate-message-id` | 409 | `not-sent` |
| `mutual-ask` | 400 | `not-sent` |
| `fence-capacity` | 503 | `not-sent` |
| `sender-mismatch` | 403 | `auth-rejected` |
| `not-ask-sender` | 403 | `edge-absent` |
| `not-ask-target` | 403 | `edge-absent` |
| `target-unavailable` | 503 | `not-sent` |
| `transport-closed` | 400 | `not-sent` |
| `unsupported-operation` | 400 | `not-sent` |

Host endpoints authenticate with the `X-Avenor-Capability` and
`X-Avenor-Secret` headers. Local endpoints authenticate with the caller's own
run ID and token, exactly as the rest of the local router does: in the JSON
body of a POST, and in the `X-Avenor-Run-Id` and `X-Avenor-Run-Token` headers
of a GET. The router never reads credentials from the URL.

The table is the v1 host contract. The local broker router answers
`target-unavailable` with 404 rather than 503, for both an ask naming an
unregistered run and an undeliverable message; a local caller reads the code and
never the status digit.

## Local adapter

The local adapter drives the broker's own router:

| Path | Purpose |
|---|---|
| `/sessions` | Authenticated preflight and peer listing: the broker's generation, its `messaging_protocol` marker, and the peers the installed messenger can see. A listing the messenger could not finish is reported as `peers_error` beside the partial `sessions` array, and the adapter rejects it instead of treating the partial list as complete. The policy is shared across surfaces: a provider that resolves a target or reads a run state from the listing — the Go child and MCP providers and the TypeScript host and child providers alike — refuses incomplete listings except for a proven local `parent` route. The peers tool serves the partial list beside the detail. |
| `/send` | Admit one message or ask. A reply (`reply_to` set) may omit `to_run_id`: the broker routes the reply to the sender of the tell or ask the id names, and reports `edge-absent` when no route exists. A reply that names a target but finds no live edge is delivered to that target and reports `sent`, because the answer is already queued for it. A reply that cannot be routed to a local sender relays the way a tell does, so a reply to a cross-branch tell reaches the sender's branch. The reply carries its own route key (`<id>.reply`) and the id it answers, so the recipient can answer the answer; an `ask` result with outcome `replied` exposes that route key as `reply_id`. A message with neither `to_run_id` nor `reply_to` is refused `400 invalid-request`. |
| `/wait_reply` | Wait for a reply. A 504 reports `timed-out` and, when known, `picked_up` and `target_status`. With `return_if_busy: true`, a 200 can also report `sent`. |
| `/cancel_message` | Withdraw an ask. |
| `/poll-control` | Drain queued control and agent messages. |
| `/attach` | Spend one launch's attach credential: `run_id` and `token`, answered once with the run's own `{run_id, token}`. The broker mints these per launch (`MintAttach`) and the provider puts one in a provisioned child's environment, so the first session that presents it is the run's inbound consumer; a second presentation of the same credential is refused `409` with code `attach-consumed`, which is what keeps one run to one poller. The route is unauthenticated in the `/register` sense — the credential is the authentication and it is worthless once spent — and it never accepts the run's own token in place of a launch grant. A grant exists only for a record the broker's own supervisor minted, so a record another writer registered never has one to spend. |
| `/rename` | Change a display name. The body's `run_id` must be the authenticated caller, and `session_id` is forwarded to the supervisor's one rename authority, so the supervisor decides whether the caller may rename that target. A name another run on this broker already wears is refused as `invalid-name`, with a message naming the holder; a run a child broker owns counts, and a run whose peer lease expired does not. A body with `default: true` marks a name the harness chose and not a person: when another run wears it, the broker follows it with a dash and the last six letters and digits of the run id (and a counter before the tail if that name is worn too) instead of refusing it, choosing and writing the name under one lock. A run keeps the name it already wears. Only a rename is checked: a label given when a run registers (a spawn's `--label`) or claimed from a child broker is not, and neither is `/session_name`, so those can still share a name with another run. Answers `{run_id, label, previous_label}`. |
| `/session_name` | Record the harness's own user-defined session name for the authenticated caller's run, or clear it with an empty `name`. The name must satisfy the same 1–64 rune rule as `/rename`; an empty `name` clears. Answers `{run_id, label}` with the resolved label. |
| `/parent/register` | Adopt one child broker's claim on the runs it owns: `child_id`, `endpoint`, `generation` and `runs`, under the broker's link credential rather than a caller's run token. A claim replaces the child's previous run set and retires the runs it stopped naming. Answers `{generation, messaging_protocol}`, plus `run_keys` mapping a run's canonical ID to the run ID this broker addresses it by. |
| `/parent/deregister` | Retire one child broker's claim (`child_id`) and the run records it owned, so a closed branch stops being a routing target. It requires the same link credential and answers `{deregistered, runs}`. |
| `/relay` | Publish an ancestor's ask or tell into the queue of the run that owns it. It authenticates as the target run, refuses a generation other than the broker's pinned one, and records the reply route before exposing the message: an ask records its route in the parent link (a relayed ask owns no second edge — the ancestor's store holds the one the cross-branch ask has), and a tell records its route in this broker's ask store, which is what lets the target's reply climb back to the sender's branch. |
| `/last_message` | Read one run's recorded last agent turn: `{run_id, label, has_record, final_output, stop_reason, final_output_truncated, at}`. It is the one read endpoint whose target need not be the caller — any authenticated run may read any known run — and an unknown target is `target-unavailable`. A broker with a parent answers a run it does not hold from the parent's `/last_message`, authenticated with the credential of one of its own runs, so a branch reads a run the parent holds the way it tells one. A run a registered child owns is read from that child, authenticated as that run; the answer carries the key the caller used, and a read never retires the claim. A caller that is itself a registered child's run is refused with `target-unavailable`, because a sibling does not see another branch's runs. A broker that cannot be reached, or does not answer within 5 seconds, is a failed read, not an unknown target. |

Before the first send on a connection it calls `/sessions` and requires
`messaging_protocol: 1`. A broker that predates the marker, or answers a
messaging request without the result envelope, is reported as
`unsupported-local-protocol` with the guidance to restart the supervisor; the
ask is classified `not-sent` and nothing is retried.

The adapter pins the generation it preflighted onto every request. A rejected
generation follows one rule:

1. Never re-send the ask, and never reclassify an already-transmitted ask as
   `not-sent`.
2. Re-preflight only to learn whether the broker was replaced. A different
   generation proves the pinned instance is gone, so no edge from it can exist:
   the outcome is `lost`. An unchanged generation leaves the ask
   `possibly-pending`.
3. The refreshed generation is what the *next* ask pins.

## Running a hub

For a durable hub that nodes enroll against, use the broker profile workflow.
`avenor broker init` writes the hub profile and this machine's node client
config. `avenor broker run` starts this same supervisor with the broker,
enrollment routes, and observer credential wired. The manual `avenor stable`
form below shows the underlying supervisor configuration; it does not serve
enrollment routes. See [Broker profiles and node client config](#broker-profiles-and-node-client-config)
and [Enrolling a node](#enrolling-a-node).

A hub is a supervisor whose broker binds a fixed, reachable address instead of
the default ephemeral loopback port:

```sh
avenor stable --control-socket /run/avenor/hub.sock --broker-addr 192.0.2.10:8787 &
```

`--broker-addr` names one concrete interface address and port. A wildcard bind
(`0.0.0.0`, `::`) is refused: the bound address is what children and parent
branches are told to reach, and a wildcard names no reachable destination. On
the hub, set `AVENOR_PARENT_BROKER_TOKEN` to the link credential; its parent
routes are served only while that token is configured. A shell that exports
`AVENOR_PARENT_BROKER_URL` for its branches must leave that variable unset when
it starts the hub, or the hub tries to join the URL too.

Once the supervisor owns its control socket it publishes the broker's actual
URL, ephemeral port included, beside it:

```sh
cat /run/avenor/hub.sock.broker.url
# http://192.0.2.10:8787
```

The record is one line, mode `0600`. A supervisor that loses the control socket
to a live competitor publishes nothing, so it cannot overwrite or remove that
supervisor's record, and a supervisor removes its own record on shutdown or
when a later startup step fails. An abrupt kill can leave a stale record;
its presence is not proof of a live broker. Check the control socket or the
broker's `/health` endpoint before using it.

### Publishing a different address

When a TLS terminator or NAT publishes the broker under another host, port or
scheme, name that address with `--broker-advertise-url` (or
`AVENOR_BROKER_ADVERTISE_URL`; a non-empty flag wins):

```sh
avenor stable --control-socket /run/avenor/hub.sock \
  --broker-addr 127.0.0.1:8787 \
  --broker-advertise-url https://hub.example.com &
cat /run/avenor/hub.sock.broker.url
# https://hub.example.com
```

That URL replaces the bound address in two places, and only those two: the
`<socket>.broker.url` record and the endpoint the broker registers with its
parent, which is where a parent posts its relays. Children and in-process
transports on this host keep the bound address, so a local child never has to
round-trip through the terminator. A branch that a hub must reach through a
terminator publishes its address the same way.

The value must be an absolute `http://` or `https://` root URL naming a host,
with no credentials, query or fragment; one trailing slash is accepted. A path
prefix or query would break every broker route, so a value carrying one is
refused. An `https` URL is dialed with the host's system trust store, so the
terminator's certificate must be one the dialing peer trusts. A value that
fails validation stops startup instead of falling back to the bound address,
because the operator replaced that address on purpose. A value also requires
the concrete `--broker-addr` bind from the example: over the default ephemeral
bind the published URL would hide the actually bound port, so that pair stops
startup too.

The broker is cleartext HTTP with per-run bearer credentials. A trusted
network therefore means every client that can reach the broker port is
trusted: the credentials are not an admission gate for arbitrary network
clients. `POST /register` mints a token for any run id it has not seen without
asking for a parent token, so a client that reaches the port can register
itself and then use its own credential. Its answer is that credential and the
run id, never a launch attach grant: the broker mints one in process, for the
launch it is about to start, because a register call would rotate the grant
already sitting in a running child's environment.

A registered record is also not adoptable. Each record the broker creates
carries the identity of the supervisor that minted it — the control socket path
plus the host, which is the same value a restart of that supervisor comes back
under — and `EnsureRun`, the provisioning seam, adopts only a record carrying
its own identity. A record `POST /register` created carries none, because its
author chose the credential: adopting it would hand that author the identity of
a run the supervisor is about to provision, since the token would travel to the
child's launch and the plugin would then trade an attach grant for it. So a
process that squats a run id before the supervisor provisions that child owns
nothing it can use: `EnsureRun` refuses the record (`ErrRunNotOwned`),
`MintAttach` mints no grant for it, and the launch proceeds with no broker
identity at all rather than with someone else's, reporting the refusal on the
supervisor's stderr. A resume or a relaunch of a run the supervisor itself
minted is unaffected. There is no TLS listener, so
a hub
exposed beyond that network needs a channel that supplies both confidentiality
and admission control; `--broker-advertise-url` names that channel's public
address and changes nothing about what the broker itself accepts.

### Broker profiles and node client config

A hub deployment has two mode-0600 files:

- A **hub profile** on the hub host holds the bind address, control socket,
  link state file, and the admin, observer and operator credentials. `avenor broker init`
  writes it to `$AVENOR_BROKER_CONFIG`, else
  `$XDG_CONFIG_HOME/avenor/broker.json` (default
  `~/.config/avenor/broker.json`), and `avenor broker run` starts the supervisor
  from it.
- A **node client config** on every participating node holds that node's broker
  URL and node credential. It lets plugins, feeds, and autostarted supervisors
  join the hub without broker environment variables or command-line flags.
  `avenor broker init` writes one on the hub host by default; `avenor broker
  enroll` writes or updates one on other nodes. Its path is `--client-config`,
  else `$AVENOR_CLIENT_CONFIG`, else `$XDG_CONFIG_HOME/avenor/client.json`
  (default `~/.config/avenor/client.json`).

Initialize and start a hub with one command pair:

```sh
avenor broker init --addr 127.0.0.1:8787 \
  --advertise-url https://hub.example.com
avenor broker run
```

`--addr` is the local broker bind address. `--advertise-url` is the URL remote
nodes use to reach the hub, typically a TLS terminator in front of the loopback
bind. Include it whenever other machines enroll: enrollment returns this URL to
the client. Use an `https://` advertise URL for remote nodes. Top-level peer
records accept plaintext `http://` only for loopback addresses. A node reaching
a non-loopback `http://` hub cannot register a top-level hub peer. `avenor
broker token --kind observer|operator|admin|node` prints a credential without putting it
in argv. `avenor broker run` is the service `ExecStart`; it starts the hub
supervisor with the broker, enrollment routes, and observer and operator credentials wired.

Client config shape:

```json
{
  "schema": "avenor.client.v1",
  "broker_url": "http://127.0.0.1:8787",
  "node_token": "<node credential>",
  "label": "grace"
}
```

The hub host's local config uses the hub's local URL (`http://` plus its
`--addr`) and a freshly issued node credential. Use `--no-local-client` to skip
writing it. On the hub host, `avenor broker enroll --local` rewrites the local
node client config against the local hub profile without pairing. It reuses a
still-valid credential. Run it when the local config is missing, after
`broker init --no-local-client`, or after changing the bind address.

When a client accepts multiple configuration sources, an explicit flag wins
over its environment variables, and environment variables win over the node
client config. A process carrying a provisioned child identity (`AVENOR_RUN_ID`
+ `AVENOR_BROKER_TOKEN`, or `AVENOR_RUNTIME_ID`) never falls back to the node
config.

The following components pick up the config automatically after enrollment:

- **Local supervisors.** `avenor stable` and supervisors autostarted by a
  harness use the client config as their default parent link to the hub. This
  applies when no parent flags or `AVENOR_PARENT_BROKER_*` variables are set
  (see [Linking a branch](#linking-a-branch) for reachability requirements). A
  supervisor whose own `--broker-addr` or advertised URL matches the client
  config skips the fallback. A hub started from its hub profile therefore does
  not parent-link to itself.
- **Top-level harness peer layers.** These components read `broker_url` and
  `node_token` from the node client config:
  - The Pi extension and the OpenCode plugin.
  - The Claude Code, Codex, and Antigravity plugin hooks.
  - A poo feed launched with `--top-level`.

  Where a harness also accepts explicit broker environment variables, those
  take precedence. These components send `node_token` on `/register`. A hub
  configured through `broker init` requires it there; a standalone broker keeps
  open `/register`. Harnesses launched as provisioned children keep the run
  credentials their supervisor gave them.

### Enrolling a node

Enrollment replaces copying one shared `avenor parent-token` to all hosts. The
hub must be created with `avenor broker init` and running from that profile with
`avenor broker run`, so the enrollment routes are served. The hub host is
enrolled by `broker init`'s local client config. If `--no-local-client` was
used, run `avenor broker enroll --local` on the hub host. Pairing is for other
nodes.

On the client node, request pairing against the hub's advertised HTTPS URL:

```sh
avenor broker enroll --url https://hub.example.com
```

`--label` sets the node label (default: the hostname), and `--timeout` bounds
the wait for acceptance (default: 5 minutes). The command sends the request,
prints the pairing code, and waits; leave it running. On the hub, list pending
requests and accept the code (pass the same `--config` if the hub profile is not
at its default path):

```sh
avenor broker pending
avenor broker accept ABCD-EFGH
```

`pending` shows each pending code with its label and host. Feed one code per line
to `--batch` to accept several nodes in one pass. It keeps reading until EOF
(`Ctrl+D`) or interrupt (`Ctrl+C`), and prints ✓ or ✗ per line:

```sh
printf 'ABCD-EFGH\nWXYZ-2345\n' | avenor broker accept --batch
```

Acceptance issues one node credential, persists it in the hub's link state
file, and returns it through the waiting enrollment poll. The client saves
`broker_url` and `node_token` into its node client config. Subsequent hub
updates and restarts keep accepted credentials, so nodes do not need
re-enrollment. Pending requests live in memory, expire after ten minutes, and
are cleared by a hub restart; re-run `avenor broker enroll` if the hub restarts
before accepting. The manual `avenor parent-token` setup and
`AVENOR_PARENT_BROKER_TOKEN` environment variable remain supported.

`POST /broker/enroll/request` is unauthenticated (bounded pending queue and TTL)
and returns `{request_id, code, poll_token, expires_at}`. `POST
/broker/enroll/status` with the request id and poll token reports `pending` or
`accepted` with `{broker_url, node_token}`. The hub-only routes `POST
/broker/enroll/accept` and `GET /broker/enroll/pending` require `Authorization:
Bearer <admin_token>`.

### Read-only observer

A hub profile also generates an observer credential; print it on the hub with
`avenor broker token --kind observer`. It authenticates
`GET /sessions` and `GET /last_message` with `Authorization: Bearer
<observer_token>`, and nothing else. The broker does not create a run record
for it: the observer never appears in the peer listing, holds no peer lease,
counts toward capacity, or becomes a message target. Its listing uses an empty
caller identity, so it sees all local runs and adopted branch runs the same way
the hub's supervisor does, and last-turn reads relay to the branch that owns the
target. A UI or overview process can poll those two routes on the side without
being part of brokering; writes still require the owning run's credential.

### Operator

A hub profile also generates an operator credential; print it with `avenor
broker token --kind operator` (an older profile without one keeps working with
operator writes disabled; regenerate it with `avenor broker init --force`,
which rewrites the profile from the flags given and rotates the admin and
observer credentials). It
authenticates reads like the observer and adds group writes: `POST
/groups/{name}/posts`, `summary`, and `close` with `Authorization: Bearer
<operator_token>`. The operator holds no lease and is never
added to a group roster. `GET /sessions` omits it from `conversations` and, like
`supervisor`, lists it in the raw `sessions` rows. `join` and `leave` stay
run-only and answer the operator with `403 caller-required`. An optional
`X-Avenor-Operator-Label` header (1–64 runes, default `operator`) names it on
posts and summary updates, and `notify_members: true` on an operator post wakes
every live member. On a linked branch, an operator write whose scope resolves
to `hub` (explicit `hub`, or an empty scope for a group not reserved locally)
answers `400 invalid-scope`; send it to the hub. A `scope: "local"` write (or
an empty scope for a locally reserved group) still applies to branch-local
groups.

The same credential lets a client send and receive messages as the operator.
`POST /operator/attach` with the operator bearer token returns `run_id`
(`operator`), `token` and `generation`. Use them on `/send`, `/wait_reply`,
`/cancel_message` and `/poll-control` as any run does. A second attach returns
the same credential until the broker restarts.

- A message sent this way carries `from_run_id: "operator"`. Only the broker
  mints that run. It refuses the ID on `/register` and in branch claims, and no
  other run can show `operator` as its label.
- A run [messages the operator](#message-the-operator) as `operator`. Without an
  operator token on the broker, the send fails with `target-unavailable`.
- Messages wait in the inbox while no client polls it. The inbox holds 200
  messages. A send to a full inbox fails with `fence-capacity`. A broker restart
  clears the inbox.
- One client polls the inbox at a time. A concurrent poll gets
  `409 duplicate-consumer`.
- The hub owns the inbox. A linked branch answers an attach with
  `unsupported-operation`.

### Conversation discovery

`GET /sessions` returns both the raw `sessions` and a `conversations` array.
Each array uses the same caller visibility rules. Count the conversations, not
the routes. An unbound supervisor is infrastructure and has no conversation.
A native conversation groups routes by enrolled node, backend and native
session ID. A delegated child keeps its own branch-scoped identity, even if
it shares those fields. `parent_conversation_id` names the visible spawning
conversation, never a broker link. An empty value means no visible parent.
Each conversation includes `model` when a run reports it.

To follow a delegation tree beyond the hub's direct branches, read
`parent_conversation_id` on each conversation. Linked branches forward
summary-only entries for deeper descendants to their parent broker. The hub
and its observers see `status`, `pending_permission`, `working_on`, `dir`,
`backend` and `model` without receiving the descendants' credentials. These
summaries have `tell_target: null` and `last_message_target: null`. They
cannot receive messages or relay last turns, and sibling branches cannot
see them.

Group conversations by `node_id`, the opaque enrollment identity. Use the
optional `node` field in `avenor peers` and `GET /sessions` to show where a
peer runs. The hub verifies the credential and uses the enrollment label or,
if blank, the short hostname. For local runs without a label, the broker
uses its own short hostname.

Default harness labels use `<agent>-<repo>`, for example `pi-avenor`.
The machine name belongs in `node`, not in the label. A harness adds a
six-character run-ID tail when it has no repo, cannot read a complete listing,
or finds a collision on the same node. A peer whose node is unknown still
counts as a possible collision.

Use `node` with `avenor_peers` to filter `list` or `search`, or to narrow the
`target` for `last`. A node alone is enough to search. `avenor_message`
accepts `node` for `tell`, `ask` and `resume`. The node name must match in
full, ignoring case. The filter applies even to IDs.

If several peers share a label and you omit `node`, the sole match on your
own node wins. A matching `node_id` takes precedence over the node name when
both IDs are known. With zero or several local matches, `ambiguous_name`
lists all candidates and their known node names. To reach another node's
peer with the same label, pass `node` or its conversation or run ID.

### Message your parent

From a spawned child, call
`avenor_message({action:"tell", target:"parent", message:"..."})`
or `avenor message --action tell --target parent --message "..."`.
Use `ask` instead of `tell` when you need a reply. Omit `node`. The broker
records who spawned each run, so a grandchild reaches its immediate parent
even after a rename. You don't need to list peers. The broker run ID in
the spawn prompt is for inspection, not delivery.

Only `tell` and `ask` treat `parent` as an alias. For those actions, use
the conversation ID to reach a peer named `parent`. `peers last` still
treats `parent` as a label. A run with no parent gets `no_parent`. A cold
resume starts a new run without a parent edge.
If the parent ended or has no visible route, the tool returns
`target_unavailable`. A child still has `has_parent: true` when the broker
omits the parent from its listing. If the tool
resolved the parent but couldn't send the message, it reports `not-sent`.

Each run follows its own entry in `spawn_parents`, not the conversation’s
shared `parent_conversation_id`. During a hub outage,
delivery continues if the parent has a live inbox on the same broker. That
covers a supervised child and a host session's local binding, which the host
reads alongside its hub inbox. Otherwise the tool reports an incomplete
listing.

Use `conversation_id` as an opaque key. Use `tell_target` to send once and
`last_message_target` to read the latest turn. A null target means unavailable;
never retry against a member of `run_ids`. Those IDs identify the raw records
behind a conversation. A branch claim alone does not establish a live native
inbox at the hub. `activity_at` dates the status and permission snapshot;
`last_seen` dates presence. Both timestamps use Unix seconds.

Legacy clients can keep reading `sessions`. If `conversations` is absent,
a newer client can fall back to `sessions`. An empty array is authoritative.
A branch listing sends the `Avenor-Branch-Listing: 1` header, and the parent
answers with a `last_message_times` map of run ID to Unix seconds beside
`conversations`.

### Message the operator

To reach the person who runs the agents, call
`avenor_message({action:"tell", target:"operator", message:"..."})`
or `avenor message --action tell --target operator --message "..."`.
Use `ask` when you need an answer. If the wait times out, the answer arrives
later in your inbox with the sender `operator`. Omit `node`. The message goes
to the hub when your broker is linked to one.

If the broker has no [operator token](#operator), its hub is unreachable or the
inbox or message store is full, the tool returns `target_unavailable` with the reason.
A sent message waits until the operator's client reads it.

## Linking a branch

A child branch joins a parent's broker with one shared credential. Mint it
first:

```
avenor parent-token
```

On the parent supervisor, set `AVENOR_PARENT_BROKER_TOKEN` to that value. Its parent
routes are served only when a token is configured; an empty token leaves them
unserved. On each child branch supervisor, name the parent broker either with
`--broker-parent-url` or with `AVENOR_PARENT_BROKER_URL`; an explicit flag wins
over the env var, so an interactive supervisor autostart joins the hub the
environment names without command-line changes. Set the same token in
`AVENOR_PARENT_BROKER_TOKEN`.
The token is a bearer credential for the parent's parent routes, so it travels
by environment variable rather than a command-line flag, whose contents are
world-readable via `/proc/<pid>/cmdline`. `--broker-parent-token` is accepted
as an explicit override when the environment cannot carry the value, but the
env var is preferred. Starting a supervisor with an effective parent URL but no
token (neither the env var nor the flag) exits with an error.

A branch's broker must also be reachable *from* the hub, because the hub relays
an ask into the branch's own endpoint. On one host the default ephemeral
loopback bind is enough. Across hosts, manually launch the hub and each branch
with `--broker-addr` on a concrete interface, plus `--broker-advertise-url`
where a terminator or NAT puts the branch behind another address. Branches must
reach the hub, and the hub must reach each branch. Autostart cannot configure
these addresses and keeps the ephemeral loopback bind; a nested supervisor does
not inherit the advertised address. The parent link is not a tunnel: both
directions of the deployment must be addressable.

The hub can discover and address registered branches' runs, and read their last
turn by relaying the read to the branch that owns the run. Descendant callers
cannot list or read sibling branches' runs; joining a hub does not grant sibling
visibility.

The child registers the runs it owns at startup and retracts the claim on
shutdown. The parent issues each descendant run its own credential at
registration, and relays authenticate per run: the link token only bootstraps
the relationship.

## Host v1 contract

`internal/messaging/hosthttp` speaks a versioned host protocol:

| Path | Purpose |
|---|---|
| `/v1/preflight` | Protocol version and expected epoch. |
| `/v1/send` | Admit one message. |
| `/v1/wait` | Wait for a reply. |
| `/v1/reply` | Answer an ask. |
| `/v1/withdraw` | Withdraw an ask. |
| `/v1/receive` | Drain inbound messages. |
| `/v1/peers` | List visible peers. |

The host client takes an endpoint descriptor (`BaseURL`, `CapabilityID`,
`CapabilitySecret`, `ExpectedEpoch`, `Timeout`); it never registers, spawns,
prompts, or looks up ambient credentials. A cleartext endpoint must be loopback,
so real capability material never travels to an unbound address. A response
without a trustable envelope is `possibly-pending`, never `not-sent`.

The v1 host contract in this repository is exercised against the test fixture
only. It is not a deployable authenticated host protocol.

## Branch registration lifecycle

A branch broker registers with its parent under a durable identity (`child_id`,
derived from its control socket path and host) and re-claims its runs on every
restart. The parent's `/parent/deregister` route retires one child's claims and
the run records it owned. The body is the registration view the branch holds of
what its parent last accepted — the `child_id`, the `endpoint` and `generation`
it registered, and the runs it claimed — and the retirement applies only while
that registration still matches the view: a same-identity replacement that
re-registered while the deregistration was in flight keeps its claims and
records, and the route answers `409 generation-mismatch`. An unknown
`child_id` is `404 target-unavailable`.

There is no forced deregistration. An earlier draft let an operator post
`{"child_id": "<old child>", "force": true}` to skip the generation check and
retire every claim a dead `child_id` held; that path is gone, and the route
accepts only the registration view, so it never retires against a stale one.
The gap it used to cover — a branch whose durable identity itself changed
across a restart, whose old claims belong to a `child_id` whose generation no
view can pin — is the register-replacement window, deliberately deferred;
until it exists, such orphans are left standing.
