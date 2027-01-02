# CLI Reference

The `avenor` command-line tool runs agents, supervises them over time, inspects their output, and answers their questions. This page catalogs every subcommand, its flags, and how they fit together.

## Overview

Avenor operates in three modes:

1. **Single run** — `avenor run`. Start an agent, wait for it to finish.
2. **Long-lived supervisor** — `avenor stable`. A process that lives for hours or days, spawning child agents on demand via the control plane.
3. **Orchestration** — Combine `stable` + `control spawn/prompt/cancel` + `watch` to coordinate multi-phase workflows, permission handling, and real-time visibility.

All modes produce NDJSON event streams on disk, which you query with `watch`. Permissions are answered via `answer` or the control plane. A bare `avenor` invocation prints the command list and exits 0.

## avenor run

Starts a single agent and blocks until it finishes or times out.

```
avenor run [flags]
```

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--agent` | (none) | Agent persona; used to resolve configured model from opencode config if `--model` is not set |
| `--prompt` | (none) | Inline prompt text; mutually exclusive with `--prompt-file` |
| `--prompt-file` | (none) | Path to prompt file; mutually exclusive with `--prompt` |
| `--loop-file` | (none) | Path to multi-phase loop config (JSON, YAML, or TOML); enables looping mode (incompatible with `--resume`) |
| `--team-file` | (none) | Path to a parallel-team config; enables team mode. See [team.md](team.md#team-config-file) |
| `--roster-file` | (none) | Path to a roster map (JSON, YAML, or TOML) for roster mode, or the root workflow fallback |
| `--roster-entry` | (none) | Entry key within `--roster-file` for roster mode; invalid with a workflow file |
| `--label` | (none) | Free-form label for log correlation; appears in events and sentinel |
| `--dir` | `.` | Working directory for the agent |
| `--resume` | (none) | Resume an existing session by ID; incompatible with `--loop-file`. Messaging is off for this path, so a poo session created with messaging on may fail to resume if its recorded tools are unavailable |
| `--server-url` | (none) | Long-lived ACP server endpoint; required for `--backend opencode-http` |
| `--backend` | `opencode-acp` | Runtime backend: `opencode-acp`, `agy`, `gemini-acp`, `cursor-acp`, `dsh`, `fx`, `codex-app-server`, `opencode-http`, `pi`, `poo`, `claude` |
| `--model` | (none) | Backend-specific model ID; if not set, resolved from opencode config via `--agent` |
| `--thinking` | (none) | Backend-native reasoning level; validated against the effective backend |
| `--claude-mcp-wait` | `0` (off) | Hold the first prompt of a `claude` run until this long after launch (Go duration, at most `60s`), so MCP servers Claude Code connects in the background are available to the first turn. Direct runs only; rejected with other backends, with `--loop-file`/`--team-file`, and when not shorter than `--progress-timeout`. See [backends.md](backends.md#claude) |
| `--on-event` | (none) | Path to write NDJSON event stream; events are discarded if unset. A final symlink is refused, so the event log cannot be redirected into another artifact's file |
| `--sentinel-file` | (none) | Path to write a completion sentinel (exit code, session ID, stop reason); also derives permission handler unless `--permission-handler` is set |
| `--result-file` | (none) | Path to write the run's final assistant message as plain text. Direct runs only (not with `--loop-file`/`--team-file`). Written atomically before the sentinel; the sentinel then carries a `RESULT=<path>` line |
| `--pid-file` | (none) | Path to write the run's own pid at startup, removed when it exits. Track a backgrounded run by this pid instead of a launcher's `$!` |
| `--permission-handler` | (derived) | Permission resolver: `file:<path>` for file-based answers, or omitted for socket/auto-approve only. If `--sentinel-file` is set and `--permission-handler` is not, defaults to `file:<sentinel-base>` |
| `--auto-approve` | `false` | Automatically approve ordinary permission requests. Questions that require user input still wait for an answer |
| `--persist-sessions` | `false` | Persist the backend session (pi: a session directory instead of `--no-session`, enabling post-hoc transcripts and cross-process resume). Omitted inherits `AVENOR_PI_SESSIONS` |
| `--control-socket` | (none) | Unix socket path for control plane; enables remote commands while session is running |
| `--http-debug` | (none) | HTTP debug adapter bind address (e.g., `127.0.0.1:8080`); enables `/debug/status` and `/debug/events` endpoints |
| `--timeout` | `0` (disabled) | Overall session timeout (Go duration: `30s`, `5m`, etc.); fires after duration regardless of progress |
| `--progress-timeout` | `0` (disabled) | Session progress timeout; fires if no event received for this duration |
| `--max-retries` | `0` | Maximum retry attempts on transient failure (exit code 1, or a rate-limited turn); emits `avenor.retry` and `avenor.error` events (see [events.md](events.md)) |
| `--run-id` | (generated) | Correlation ID for this run; auto-generated if not set |
| `--permission-claim-timeout` | `0` (disabled) | Optional deadline for a connected control client to answer a permission request. With 0, fallback occurs only after all control clients disconnect |

Flag validation errors exit 2. These include unknown flags, malformed values,
and non-empty `--prompt` and `--prompt-file` together. Errors raised after flag
parsing exit 1, including a missing prompt, an invalid roster or workflow file,
or `--loop-file` with `--team-file`.


### Examples

Run a single agent with a prompt file:

```sh
avenor run --prompt-file my-prompt.txt --label "data-prep" \
  --on-event /tmp/events.jsonl --sentinel-file /tmp/run.sentinel
```

Run with auto-retry on transient failure (up to 3 attempts):

```sh
avenor run --prompt "find bugs" --max-retries 3 \
  --backend opencode-http --server-url http://localhost:8080 \
  --on-event /tmp/events.jsonl
```

### Result and pid files

A caller that runs `avenor run` unattended usually needs two things the event
log makes awkward: the run's final answer and its pid.

`--result-file <path>` writes the final assistant message as plain text — the
same text the terminal `session.end` carries as `final_output` (the backend's
own final output when it supplies one, otherwise the text of the run's last
turn). The file is written atomically before the sentinel, so a reader that
waits for the sentinel never sees a partial answer, and the sentinel then ends
with `RESULT=<path>`. A run that ends with no final message writes no file and
no `RESULT=` line.

The file is written only when the run's last turn settled on the backend's
terminal event. A turn that settled with a failure still has a final message, so
a failed run writes the text it settled with; a cancelled run, a timed-out run,
and a run whose attempt or resume failed before the backend settled write no
file and no `RESULT=` line, because the reply collected so far is a prefix of an
answer, not the run's final message. SIGINT and SIGTERM both end the run at exit
code 130 with a `KILLED` sentinel carrying `STOP_REASON=cancelled`. An answer
left by an earlier run at the same path is removed just before the first prompt,
once the provider and session are up, so a run that fails before then leaves
that answer alone.

`--pid-file <path>` writes the run's own pid once the setup that mode can fail
has passed, and removes the file when the run exits, including on SIGINT and
SIGTERM. Every run mode publishes it: a direct run publishes before its first
attempt, and a `--loop-file`/`--team-file` run publishes after its workflow
config loads and validates, so a rejected config still leaves no pid file
behind. A run rejected before the pid is written, such as one whose prompt file
is unreadable or whose workflow config is invalid, never publishes a pid and
leaves another run's pid file untouched.
The signal trap is installed before the pid file is published, so a first signal
landing during setup still has a cleanup path and does not leave the pid file
behind; a second signal restores the default disposition and can end the process
before that cleanup runs, leaving the file behind. A SIGKILL or a crash skips
cleanup and leaves a stale pid file behind, and the kernel recycles pids, so
`kill -0 $(cat run.pid)` alone can report an unrelated process as live. Check
the process identity before signalling — `ps -o command= -p <pid>` works on both
Linux and macOS. A sentinel alone cannot prove that a process is still running
or that an invocation completed: validation, a crash, or a write failure can
leave it absent. Launch wrappers cannot
supply a trustworthy pid: `setsid` forks when the caller leads a process group,
so a recorded `$!` can name a shell that already exited while the run continues.
Letting the run publish its pid avoids that. The pid file is only removed by the
run that wrote it.

`--result-file`, `--pid-file`, `--sentinel-file` and `--on-event` must name
distinct paths — compared as absolute paths with existing parent directories
resolved, and by file identity when the paths already exist — and none may claim
the permission request or response file derived from the sentinel while the file
handler is active, and the result and pid paths must be single-line. An invocation
rejected by flag validation writes no artifacts and leaves earlier files untouched.
For example, non-empty `--prompt` and `--prompt-file` together exit 2 without a
sentinel. A rejection after flags parse attempts to write a sentinel, but a write error is
only reported on stderr and does not change the exit code. A crash or forced
termination can also leave no sentinel. Use fresh paths for every invocation;
old sentinel, event, result, or pid files can otherwise be mistaken for this run.

For a direct child process, wait for its exit as well as checking its sentinel.
The following example uses GNU `timeout` to bound the entire command, including
setup. It does not use a launcher that forks away from the shell's child:

```sh
RUN_DIR=$(mktemp -d "${TMPDIR:-/tmp}/avenor-run.XXXXXX")
timeout --kill-after=10s 120s avenor run --prompt "Summarize this directory" \
  --label "data-prep" --on-event "$RUN_DIR/events.jsonl" \
  --sentinel-file "$RUN_DIR/done.env" --result-file "$RUN_DIR/result.txt" \
  --pid-file "$RUN_DIR/run.pid" &
CHILD=$!
if wait "$CHILD"; then code=0; else code=$?; fi
printf 'process exit: %s\n' "$code"
if [ -f "$RUN_DIR/done.env" ]; then
  cat "$RUN_DIR/done.env"
  if grep -Fxq "RESULT=$RUN_DIR/result.txt" "$RUN_DIR/done.env"; then
    cat "$RUN_DIR/result.txt"
  fi
else
  printf '%s\n' 'No sentinel: the command failed before publication or was interrupted.' >&2
fi
```

When another supervisor launches the run, use that supervisor's completion
status and timeout rather than assuming `$!` names the run. Read a result only
when the current sentinel names it in `RESULT=`; a settled failure can carry a
result too, so inspect the outcome before treating it as success.

See [loop.md](loop.md) for multi-phase loop config.

### Roster mode

A roster is a map from a name to a complete backend/agent/model loadout. `roster_file` names the map; `roster_entry` names one key inside it. Every entry must contain `backend` and at least one of `agent` or `model`. An entry may also carry `thinking`. Roster files can be authored in JSON, YAML, or TOML — the format is detected from the file extension:

```json
{
  "planner": {
    "backend": "opencode-acp",
    "model": "provider/model"
  },
  "executor": {
    "backend": "agy",
    "agent": "windsurf-swe"
  },
  "reviewer": {
    "backend": "codex-app-server",
    "model": "provider/reviewer",
    "thinking": "high"
  }
}
```

`thinking` is a **default, not part of the identity**: an explicit `--thinking` wins over the entry's value, so a roster only supplies the level when the caller did not. An unknown level is rejected when the roster loads, with the offending entry named. Whether a level is usable at all still depends on the backend, and that check happens when the run starts. In loop and team configs, a per-phase roster entry supplies the same default for that phase: the run-level `--thinking` still wins when set, and the merged level is validated against the phase's resolved backend before the phase starts.

An entry may also carry `persist_sessions`, its runs' persisted-session choice, and — on a `poo` entry — `delegation: true`, which asks for the nested delegation tools a supervisor spawn hands out. Both are defaults a spawn may override in either direction. `avenor run` starts no supervisor, so it refuses a delegating entry by name; so do loop, team, workflow-node, and permission-decider selections. Spawn such an entry through `avenor control spawn`, `avenor spawn`, or an MCP spawn instead. `delegation: true` on any other backend is rejected when the roster loads.

Roster mode selects an entry with both flags and does not accept direct identity overrides:

```sh
avenor run --prompt "Analyze the repository" \
  --roster-file /repo/roster.json --roster-entry planner
```

Direct mode is intentionally permissive: `--agent`, `--model`, and `--backend` are independently optional. Any combination of the three may be supplied, including none at all. Omitted identity values use the selected runtime's defaults. The last command uses the explicit backend with no agent or model:

```sh
avenor run --prompt "Use the runtime defaults"
avenor run --prompt "Use this agent" --agent reviewer
avenor run --prompt "Use this model" --model provider/model
avenor run --prompt "Use backend defaults" --backend opencode-acp
```

`--roster-file` and `--roster-entry` must be supplied together for roster mode. Roster mode cannot also supply `--agent`, `--model`, or `--backend`; the roster entry supplies all three identity fields. A roster file is strict: `system` and unknown entry fields are rejected in all formats. An entry's `thinking` is only a default, and a run-level `--thinking` still wins. Either way the level is checked against the effective backend, selected by direct mode or by the workflow phase.

For a workflow, `--roster-file` is only a root fallback and `--roster-entry` is invalid. The workflow config selects entries per direct phase:

```sh
mkdir -p /tmp/avenor-roster-demo
cat >/tmp/avenor-roster-demo/roster.json <<'JSON'
{
  "plan": {"backend": "opencode-acp", "model": "provider/planner"},
  "test": {"backend": "agy", "model": "provider/tester"}
}
JSON
cat >/tmp/avenor-roster-demo/loop.json <<'JSON'
{
  "roster_file": "roster.json",
  "pre": [{
    "name": "plan",
    "roster_entry": "plan",
    "prompt": "Produce the implementation plan."
  }],
  "loop": [{
    "name": "test",
    "roster_entry": "test",
    "prompt": "Run the tests and report the result.",
    "on_incomplete": {"nudge": "Finish the test report.", "max_nudges": 1}
  }]
}
JSON
avenor run --dir /tmp/avenor-roster-demo --loop-file /tmp/avenor-roster-demo/loop.json
```

A phase roster entry overrides the run-level backend, agent, and model for that phase. Phases without an entry retain the existing run-level selection rules. `roster_entry` is valid only for a direct prompt or prompt-file phase, not for a phase dispatching `loop_file` or `team_file`.

For CLI workflows, a declared `roster_file` is resolved relative to its loop/team config. If the root config has no declaration, the command-level `--roster-file` fallback is resolved relative to `--dir`; nested CLI loads do not reuse that fallback. A child with no declaration inherits the already loaded parent entries, recursively; a child declaration replaces them. Stable-mode nesting keeps its existing behavior and does not gain this CLI-only inheritance rule. For a roster-mode request, pass a path that is valid from the invoking process (an absolute path avoids ambiguity).

A phase with `resume_from_previous: true` must match four values stored for the session: effective backend, agent, model, and agent profile. If its roster entry changes any value, Avenor fails the phase before creating a provider. Matching only the backend is insufficient.

## avenor verify

Validate config files without starting a run. Loads and checks loop, team, and roster configs for structural correctness — format decoding, unknown-field rejection, mutual exclusions, prompt presence, roster entry references, and prompt\_file resolution. Recursively validates nested `loop_file`/`team_file` references that are only loaded on demand during a real run.

```
avenor verify [flags]
```

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--dir` | `.` | Working directory (relative config paths are resolved from here) |
| `--loop-file` | (none) | Path to loop config to validate |
| `--team-file` | (none) | Path to team config to validate |
| `--roster-file` | (none) | Path to roster config to validate (standalone, or as fallback for loop/team) |
| `--roster-entry` | (none) | Roster entry name to look up (requires `--roster-file`) |

At least one of `--loop-file`, `--team-file`, or `--roster-file` is required.

### Examples

Validate a loop config and its nested references:

```sh
avenor verify --loop-file loop.json
# ok: loop loop.json (3 phases, max_iterations=5)
# ok: loop inner.json (2 phases, max_iterations=2)
```

Validate a team config with a roster fallback and check a specific entry:

```sh
avenor verify --team-file team.json --roster-file roster.json --roster-entry reviewer
# ok: roster roster.json (3 entries)
# ok: roster roster.json: entry "reviewer" found
# ok: team team.json (4 phases)
```

Catch an invalid config before a run:

```sh
avenor verify --loop-file loop.yaml
# error: loop loop.yaml: decode config loop.yaml: unknown field "bogus"
```

Works with JSON, YAML, and TOML configs. Exit code 0 with `ok:` messages on success; exit code 1 with `error:` messages on failure.

## avenor stable

Start a long-lived supervisor process that accepts control commands on a Unix socket. The supervisor manages a pool of child runtimes, spawning them on demand and reusing them across commands.

```
avenor stable --control-socket /tmp/avenor.sock
```

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--control-socket` | (required) | Unix socket path for control plane commands |
| `--http-debug` | (none) | HTTP debug adapter bind address (e.g., `127.0.0.1:8080`) |
| `--max-runtimes` | `16` | Maximum concurrent child runtimes for this supervisor (parked finished runtimes do not count) |
| `--max-tree-budget` | `64` | Maximum concurrent executing runtimes across the whole supervisor tree including nested supervisors |
| `--idle-timeout` | `0` (disabled) | Exit after this duration with no live child runtimes (parked runtimes count as live); control connections do not delay it |
| `--parked-timeout` | `30m` | Reap a finished runtime parked for follow-up after this duration (0 = park until shutdown) |
| `--lease-sweep-interval` | `10s` | Expire workflow leases whose heartbeat stopped at this cadence (0 = disable; leases expire only on restart recovery) |
| `--shutdown-timeout` | `10s` | Graceful shutdown timeout before killing children |
| `--permission-claim-timeout` | `0` (disabled) | Optional permission claim deadline; with 0, fallback occurs only after all control clients disconnect |
| `--mcp-launch-wrapper-policy` | `$AVENOR_MCP_LAUNCH_WRAPPER_POLICY`, then `$HOME/.avenor/launch-wrapper-policy.json` | JSON allowlist of `launch_wrapper` argv entries permitted for MCP-driven spawns. The flag wins; a path named by the flag or the environment must exist. The well-known file is optional, and with no source the policy is disabled. A malformed file is an error (see [backends.md](backends.md#mcp-surfaces-operator-allowlist)) |
| `--broker-addr` | (none) | Address the broker binds, published beside the control socket as `<socket>.broker.url`. Empty binds an ephemeral loopback port. A durable hub names a concrete interface address and fixed port, such as `127.0.0.1:8787` or `192.0.2.10:8787`; a wildcard bind (`0.0.0.0`, `::`) is refused because children on this host are told to reach the bound address, which a wildcard does not name |
| `--broker-advertise-url` | `$AVENOR_BROKER_ADVERTISE_URL` | `http://` or `https://` URL other hosts reach this broker on, used for the `<socket>.broker.url` record and for registration with the parent broker. Empty advertises the bound address; a non-empty flag overrides the environment. Set it when a TLS terminator or NAT publishes the broker under another host, port or scheme; children and in-process transports on this host keep the bound address. The value must be an absolute `http://`/`https://` root URL naming a host, with no credentials, query or fragment (one trailing slash is accepted), or startup exits 1. A value also requires a concrete `--broker-addr`; paired with the empty (ephemeral) bind, startup exits 1 because the published URL would hide the actually bound port |
| `--broker-parent-url` | `$AVENOR_PARENT_BROKER_URL` | `http://` address of the parent broker to join; a non-empty flag overrides the environment. The credential comes from the `AVENOR_PARENT_BROKER_TOKEN` environment variable (required whenever the effective URL is non-empty); a credential without a URL runs this broker as the tree's parent broker |
| `--broker-parent-token` | (none) | Explicit parent-link credential overriding `AVENOR_PARENT_BROKER_TOKEN`; prefer the env var, since argv is world-readable via `/proc/<pid>/cmdline` |
| `--broker-observer-token` | `$AVENOR_BROKER_OBSERVER_TOKEN` | Read-only observer credential authorizing `GET /sessions` and `GET /last_message` without a run identity; prefer the environment or a broker profile |
| `--broker-operator-token` | `$AVENOR_BROKER_OPERATOR_TOKEN` | Operator credential authorizing group reads, `posts`, `summary` and `close`, and [messages sent as the operator](messaging.md#operator); prefer the environment or a broker profile |

### Example

Start a long-lived supervisor:

```sh
avenor stable --control-socket /tmp/avenor.sock --max-runtimes 4 \
  --idle-timeout 2h &
```

Run a hub with a durable broker address, then point branches at it through the
environment:

```sh
TOKEN=$(avenor parent-token)

# Hub: fixed broker address, link credential in the environment.
AVENOR_PARENT_BROKER_TOKEN=$TOKEN \
  avenor stable --control-socket /tmp/hub.sock --broker-addr 127.0.0.1:8787 &
HUB_PID=$!
# The record appears once the hub owns its control socket; wait for it, then read
# the URL it actually bound (here, the fixed address).
waited=0
while [ ! -e /tmp/hub.sock.broker.url ]; do
  waited=$((waited + 1))
  if [ "$waited" -gt 100 ]; then
    echo "hub broker URL record never appeared: /tmp/hub.sock.broker.url" >&2
    kill "$HUB_PID" 2>/dev/null || true
    wait "$HUB_PID" 2>/dev/null || true
    exit 1
  fi
  sleep 0.1
done
cat /tmp/hub.sock.broker.url             # http://127.0.0.1:8787

# Branch: no --broker-parent-url needed; the environment names the hub.
AVENOR_PARENT_BROKER_TOKEN=$TOKEN \
  AVENOR_PARENT_BROKER_URL=http://127.0.0.1:8787 \
  avenor stable --control-socket /tmp/branch.sock &
```

Then spawn runtimes via `avenor control spawn`. See [stable.md](stable.md),
[messaging.md](messaging.md#running-a-hub) and
[control-protocol.md](control-protocol.md) for full details.

## avenor schema

`avenor schema` prints the declared command surface as JSON. Flag defaults use
their value types: integers are numbers and durations are Go duration strings,
such as `30s`. Command `input_rules` describe relationships between supplied
flags. The CLI checks those rules and required flags before running a handler;
missing required flags report `missing required flag --<name>`.
The rules do not cover every validation: handlers also check configuration,
environment variables, and some flag relationships.

## avenor group

Use the same broker attachment as `avenor message`. See [peer groups](groups.md) for examples.

| `--action` | Options |
| --- | --- |
| `list` (default) | `--cursor`, `--include-closed`, `--limit` |
| `join` | `--role`, initial `--summary` |
| `leave` | No additional options |
| `post` | `--message`, repeatable `--notify`, `--node`, `--notify-members` |
| `read` | `--after-seq`, `--before-seq`, `--from`, `--query`, `--tail`, `--omit-posts`, `--limit` |
| `update` | `--summary`, `--expected-version` |
| `close` | `--reason` |

Specify `--group` except for `list`. Use `--scope hub` or `--scope local` (`all` for lists only). Page limits range from 1 to 100. Replace inline text with `--stdin` or `--body-file PATH` (UTF-8). `--message-stdin` selects a post body and `--summary-stdin` selects a join or update summary. Choose one source.

Find the latest matching posts before sequence 80, or check only the pin and roster:

```sh
avenor group --action read --group orders-v2 --from Alice --query decision --before-seq 80 --tail
avenor group --action read --group orders-v2 --omit-posts
```

## avenor message

Send broker messages as the current child run, not as the supervisor:

```sh
avenor message --action tell --target supervisor --message "Status update"
avenor message --action ask --target supervisor --message "Question?" --timeout-ms 30000
avenor message --action reply --reply-to MESSAGE_ID --message "Answer"
avenor message --action withdraw --message-id MESSAGE_ID
printf 'line one\nline two\n' | avenor message --action tell --target supervisor --message-stdin
```

`--target` accepts a conversation ID, broker run ID or label. For `tell` and
`ask`, use `--node grace` to restrict the target to that node (case-insensitive).
If several peers share a label, omitting `--node` selects the sole match on
your node. To reach another node's peer, pass `--node` or its ID. If there
is no unique local match, the command lists the candidates.

An ask reply needs the claim
record written by the feed; `--asks-dir` selects its directory when the feed
uses a non-default location. A second reply to the same ask, or a reply to an
ask with no record, reports `edge-absent`. The broker resolves a reply to a tell
without a claim record. Use `withdraw` with `--message-id` to close an open ask.

`--message-stdin` reads the message text from stdin to EOF, preserving newlines.
This keeps the text out of command arguments, which can be visible to other
processes. The flag is mutually exclusive with `--message`, including an empty
`--message=`. Supplying both exits 2 without sending. When the flag is absent or
false, the command does not read stdin. The stdin flag removes text from argv,
not from tool calls, transcripts, or other surfaces. A read error, input past 1 MiB of raw
input, or input that is not valid UTF-8 exits 1 without sending. `--message`
text must be valid UTF-8 too; invalid UTF-8 exits 1 without sending, instead
of being silently replaced with the Unicode replacement character during
encoding. The broker separately caps the entire JSON-encoded request at 1 MiB,
so encoding and metadata can make the effective text limit smaller.

Each command uses `AVENOR_BROKER_URL`, `AVENOR_BROKER_TOKEN` and
`AVENOR_RUN_ID`, or the respective `--broker-url`, `--token` and `--run-id`
flags. Prefer the environment for the token: command arguments can be visible
to other processes. `--timeout-ms` takes 0 to 600000, and the router refuses
any other value with `invalid_request`. Zero or omission uses the shared default
of 600 seconds.

With `ask`, add `--return-if-busy` if you can keep working without the answer.
After one second, `ask` can return `sent` if the target is running
and your inbox has a consumer at that point. The reply then arrives as a message.
A faster answer returns `replied`. A one-off read does not count as a live
inbox. The command waits normally for a target on another branch, a timeout
of one second or less, or an inactive inbox. On timeout, check `picked_up`
and `target_status` when present before you send the question again.

A host session that names its attachment coordinates instead (`--socket`,
`--bind-host`, `--bind-session`) resolves the broker URL, run ID and token from
the conversation's live binding for that call, so no credential reaches the
command's arguments or environment. A session with only `--bind-host` and
`--bind-session` reaches the supervisor derived for that conversation. See
[bound conversations](#bound-conversations).

Results are JSON with `action`, `outcome`, `text` and, where applicable,
`message_id` and `reply`. Router outcomes exit 0, including `timed-out`: the
ask remains open for a later reply. Refusals and transport errors exit 1;
missing action or credentials exit 2. Router refusals include `code` and `text` on stdout. See [messaging.md](messaging.md)
for the transport and addressing rules.

## Bound conversations

A configured host session — a plain `poo` session with a feed and registered
commands, for example — reaches one supervisor through its native host name and
native session ID, and optionally a control socket. They arrive as flags or as
their environment defaults:

| flag | environment | meaning |
|---|---|---|
| `--socket` | `AVENOR_SOCKET` | control socket of an explicitly configured supervisor |
| `--bind-host` | `AVENOR_BIND_HOST` | native host the conversation belongs to, such as `poo` |
| `--bind-session` | `AVENOR_BIND_SESSION` | native session ID of the conversation |

With the host and session and no socket, the session needs no supervisor
configuration: Avenor derives one socket per native conversation under its
sockets root — `$AVENOR_HOME/sockets`, or `~/.avenor/sockets` when `AVENOR_HOME`
is unset. The socket's name is an implementation detail of that derivation: the
feed and every command of the session resolve the same one, and no flag,
environment value or tool argument carries it.

`avenor feed broker --bind-host poo --bind-session ID` derives the path, starts
the supervisor if nothing serves it, binds the conversation once, and serves the
inbox. Every other command derives the same path and only attaches: if the
session's feed has not started its supervisor yet, `spawn`, `status`, `result`,
`await`, `message` and `peers` exit 1 with the derived path named and start nothing. A
supervisor started that way belongs to the feed:
the feed stops it when it stops serving, and the supervisor shuts down before its
own children outlive the session. A feed that is killed outright cannot run that
stop; on Linux the kernel tells the supervisor its launcher is gone, so it shuts
itself down instead of outliving the session.

With `--socket` (or `AVENOR_SOCKET`) the call uses that supervisor and nothing
else: a socket that is not there is an error, and no command ever starts one.

Each derived supervisor runs its own broker, so two sessions on derived sockets
do not share an inbox hub. A session that must reach another one's runs needs
them to reach one broker: an explicit configured socket, or a parent broker link
in the feed's environment.

The feed is the only consumer that binds. Every other command reads that binding
without minting one, so the inbox and the commands always address the same run. A
conversation the feed has not bound yet fails closed with `must bind it first`; a
binding whose run the broker reports expired or retired fails with `bind it
again`.

A command that names a host without a session (or the reverse), or that passes
both the coordinates and an explicit `--broker-url`, `--token` or `--run-id`,
exits 2 without calling the supervisor. Credentials inherited from the
environment do not conflict: a session that already holds them still reaches its
conversation through the binding. The coordinates are configuration — a manifest
fixes them in its argv and its env map, and no model-facing argument chooses
them.

## avenor feed

Run a feed beside a host session. Two feeds serve one conversation:

```sh
avenor feed broker --bind-host poo --bind-session ID
avenor feed status --bind-host poo --bind-session ID
```

`feed broker` derives the conversation's supervisor, starts it when nothing
serves it, binds the conversation once, and writes each inbox message as one
JSON line. It is the only feed that starts a supervisor. See
[Bound conversations](#bound-conversations) for the derivation and the bind
rules.

`feed status` streams the conversation's bound run set as a poo view feed. Each
line is one JSON object:

```json
{"data": {"runs": {"running": 2, "blocked": 1, "unavailable": 0}, "nested_total": 3, "unread": 0, "errors": 0}}
```

It writes one line when it starts and another whenever a lifecycle event
(`session.start`, `session.end`, `agent.status`, `permission.request`,
`permission.response`) changes the summary; a lagged notification also forces
a refresh. It only attaches: if the inbox feed has not started the supervisor
yet, the first attempt fails and the host's restart backoff retries it.
`runs.running` counts active runs, `runs.blocked`
counts runs with a pending permission, and `runs.unavailable` counts runs whose
status cannot be named. `nested_total` counts active descendants across nested
pi supervisors. `unread` is always 0: the supervisor has no read state for a
CLI consumer. `errors` counts failed refreshes since the last successful one. A
feed whose event stream ends exits 1 so the host restarts it.

When bind coordinates derive the conversation's own supervisor socket, the line
also carries `children`: the counted runs (blocked, running/waiting and
unavailable, excluding turn-complete runs) sorted naturally by `runtime_id`,
each with `runtime_id`, `label`, `agent`, `backend`, `model`, `status`, `phase`
and `pending_permission`. A shared supervisor — reached through an explicit
`--socket` or `$AVENOR_SOCKET` — omits `children` so it cannot expose another
conversation's runs. If the encoded line would exceed 60 KiB, trailing children
are dropped and `truncated` is set to `true`; the totals stay unchanged.

Both feeds take the bind-coordinate flags (`--socket`, `--bind-host`,
`--bind-session`) and their environment defaults. `feed status` needs no
conversation binding.

## avenor spawn

Spawn a child run on the conversation's bound supervisor:

```sh
avenor spawn --prompt "find the flaky test" --dir /work/checkout
printf 'long task text\n' | avenor spawn --prompt-stdin --dir /work/checkout
```

The child's broker parent is the conversation's bound run, so its questions
reach the inbox the feed serves. The launch re-checks that the parent is still
this supervisor's live binding: a binding retired between the read and the
launch is refused rather than adopted. The child runs the backend the
conversation runs: a poo conversation spawns `poo` children, a pi conversation
`pi` ones, and an OpenCode conversation `opencode-acp` ones. `--backend`
overrides that inference. `--agent` names the agent profile the supervisor
resolves. `--model` and `--thinking` override the backend model and reasoning
level that profile or the conversation would otherwise use. `--prompt` and
`--prompt-stdin` are mutually exclusive.

Select a placement with `--placement paddock-review`. The supervisor handling
the spawn looks up the ID in its [launch wrapper policy](backends.md#named-wrappers).
Omit the flag to use that supervisor's normal launch behavior. In either case,
`--dir` selects an existing checkout on the supervisor host.

A nested run uses the run-scoped form instead of a conversation binding:

```sh
avenor spawn --socket /run/avenor/conversation.sock --parent-run-id rt_01J9ZTFROM \
  --backend poo --delegation --prompt "review this diff" --dir /work/checkout
```

`--parent-run-id` names a live run on `--socket` and is mutually exclusive with
`--bind-host` and `--bind-session`; it requires a socket (or
`$AVENOR_SOCKET`) and never reads `$AVENOR_PARENT_RUN_ID`. The supervisor
checks that the parent is a live runtime before adopting it, so a retired run's
id is refused. `--delegation` gives the spawned poo child its own
`avenor_spawn`, `avenor_status`, `avenor_await`, `avenor_result`, `avenor_prompt`,
`avenor_cancel` and `avenor_answer_permission` entries; the entries that address the supervisor are
fixed to its socket and the child's own run id, and the answer entry derives the
response file from the child's sentinel. It requires messaging. `--delegation=false` refuses delegation a selected roster entry
declares. `--agent` and `--label` are shared with the conversation form.

Results are the supervisor's spawn result as JSON, including `runtime_id`,
`session_id`, `on_event` and `sentinel_file`. Pass `runtime_id` to `status`
and `result`.

## avenor status

Read one spawned run's status, optionally waiting its turn out first:

```sh
avenor status --runtime rt_01J9ZTFROM
avenor status --runtime rt_01J9ZTFROM --wait turn_complete --timeout-ms 120000
```

`--wait` takes `turn_complete`, which waits through the supervisor's own
bounded turn wait before the status is read. `--timeout-ms` defaults to 600000
and must be at least 1 when given. A nested child names its attachment with
`--socket` and `--parent-run-id` instead of the conversation coordinates; the
runtime is then queried directly, with no conversation binding to look up.
The result is the supervisor's status snapshot as JSON: `status`, `phase`,
`pending_permission`, `sentinel_file`, `final_output` and the launch identity.

## avenor cancel

Run `avenor cancel --runtime rt_1 --cancel-token <token>` to cancel a child you
spawned, with the `cancel_token` from `avenor spawn` (read it from stdin with
`--cancel-token-stdin`). The supervisor verifies the token before cancelling:
only the run whose spawn result carried it can cancel the child, so a sibling
holding the parent run id they share cannot. A successful response reports
`cancel_requested: true`. Use `avenor status` to check when the child stops.

## avenor result

Read one spawned run's complete final reply:

```sh
avenor result --runtime rt_01J9ZTFROM
```

A nested child uses `--socket` and `--parent-run-id` here too, the same
run-scoped form as `status`. The result is `{"final_output": "…"}`. It is not a wait: call `status --wait
turn_complete` first when the turn may still be running.

## avenor prompt

Send a prompt to a child this conversation or run spawned:

```sh
avenor prompt --runtime rt_01J9ZTFROM --prompt "continue with part 2" --prompt-token-stdin < "$PROMPT_TOKEN"
printf 'change course\n' | avenor prompt --runtime rt_01J9ZTFROM --prompt-stdin --steer --prompt-token "$PROMPT_TOKEN"
avenor prompt --runtime rt_01J9ZTFROM --prompt "stop and refocus" --interrupt --prompt-token "$PROMPT_TOKEN"
```

`--steer` delivers into the child's active turn before its next model call
(starting the next turn when idle); `--follow-up` queues the prompt for the
next turn and is the default; `--interrupt` stops the current turn and runs
this prompt next. `--mode=steer|follow-up|interrupt` is the manifest form, and
is mutually exclusive with the three flags. `--prompt` and `--prompt-stdin`
are mutually exclusive, as are `--prompt-token` and `--prompt-token-stdin`. The
token is the `prompt_token` from `avenor spawn` (the same secret as
`answer_token` and `cancel_token`); read it from stdin with
`--prompt-token-stdin` to keep it off argv. A nested child uses `--socket` and
`--parent-run-id`; a bound conversation uses `--bind-host` and
`--bind-session`. The supervisor accepts the prompt only with the token for a
child this run spawned, so a run cannot prompt itself or a sibling.

## avenor manifest

Print the canonical feed and CLI-registry manifests as JSON, the same templates
a run-scoped poo child receives:

```sh
avenor manifest feed --bind-host poo
avenor manifest cli-registry --bind-host poo --delegation
avenor manifest feed --bind-host poo --parent-broker-env
```

Each entry names its supervisor one way. `--bind-host` emits
`AVENOR_BIND_HOST` and `AVENOR_BIND_SESSION` (poo's `session:id` reference, which
resolves to the session running the entry), so the manifest serves any
conversation on that host. `--broker-env` instead emits
`AVENOR_BROKER_URL`, `AVENOR_RUN_ID` and `AVENOR_BROKER_TOKEN` as `env:`
references. The two are mutually exclusive and one is required. `--socket`
adds `--socket=<path>` to every emitted command, fixing the supervisor instead
of deriving one. `--executable` overrides the `avenor` command the entries
invoke.

`--delegation` needs bind coordinates. With `--broker-env` the delegation
entries have no supervisor to address — the broker environment reaches the feed
broker, not the spawn, status, await, result, prompt, cancel and answer verbs —
so `manifest cli-registry --broker-env --delegation` is refused.

`manifest feed` accepts `--top-level` alongside `--bind-host`, which emits
`avenor feed broker --top-level` and forwards `AVENOR_CLIENT_CONFIG` as an
optional environment reference. The feed keeps its local bound supervisor for
delegation and child lifecycle traffic while also registering the session as a
top-level peer on the hub from the node client config; `avenor message` and
`avenor peers` then route between the local supervisor and the hub peer record.
`manifest feed` also accepts the legacy `--parent-broker-env`, which adds
`AVENOR_PARENT_BROKER_URL` and `AVENOR_PARENT_BROKER_TOKEN` for a top-level
session joining an outer broker as a branch. These optional environment
references require poo v0.17.0 or later. Export both before starting the host
session to publish its inbox to the parent; without them the feed stays local.
The session and peers registered directly on the parent can discover one
another. The parent broker keeps sibling branches private from each other.
`manifest feed` also accepts `--lock-dir`/`--asks-dir` to replace the
feed's defaults. It is accepted with a `--broker-env` attachment, but the
parent-broker references are inert there — nothing in that feed reads them. It
is meant for a `--bind-host` attachment, where the feed's supervisor inherits
them. `manifest cli-registry`
emits `avenor_message` and `avenor_peers`. The `--delegation` flag adds
`avenor_spawn`, `avenor_status`, `avenor_await`, `avenor_result`, `avenor_prompt`,
`avenor_cancel` and `avenor_answer_permission`. The spawn entry
carries the `model` and `thinking` overrides, the prompt entry selects
`steer`, `follow-up`, or `interrupt` with `mode` and reads the child's
`prompt_token` on stdin, and the answer entry reaches the supervisor through
its bind coordinates, reading the child's `answer_token` on stdin.

Load the feed manifest alongside the CLI registry. A session with the tools
but not the feed still spawns children with a parent route, and their lifecycle
transitions (a pending permission, done, failed) then queue in an inbox nothing
drains. With the feed loaded, the same transitions wake the session as they
happen, so ending the turn and reading the inbox beats an `avenor_await`: a
foreground await blocks the turn for its whole budget while a permission notice
waits behind it.

## avenor peers

Use `avenor peers` to list the peers visible to the same inbox identity used
by `avenor message`. For example:

```sh
avenor peers --bind-host poo --bind-session "$session_id"
avenor peers --action search --query "release"
avenor peers --node grace
avenor peers --action last --target pi-avenor --node grace
```

Supply bind coordinates for an existing conversation, or use the run's
`AVENOR_BROKER_URL`, `AVENOR_RUN_ID` and `AVENOR_BROKER_TOKEN`. The command
does not start a supervisor or register a new inbox. The other actions are
`rename --name`, `update --working-on` (omit the blurb to clear it), and
`last --target` for a peer's latest recorded turn, when available.

`--node` filters `list` and `search` by node name, ignoring case. You can
search by node alone. For `last`, it narrows `--target` just as it does for
[`avenor message`](#avenor-message), including the same-node preference
when you omit it.

`list` and `search` show conversations when the broker supports them. A
top-level Poo session appears once, with its hub inbox as `tell_target`.
`rename` without `--session-id` renames the hub peer only. To
rename the local inbox instead, pass its run ID as `--session-id`.

## avenor control

Send commands to a running supervisor or standalone run with a control socket. The supervisor must be listening on `--control-socket`.

```
avenor control --socket /tmp/avenor.sock <command> [args...]
```

### Global flags

| Flag | Required | Description |
|------|----------|-------------|
| `--socket` | no | Control socket path (default `AVENOR_SOCKET`); with neither, `--bind-host` and `--bind-session` derive the conversation's supervisor socket |
| `--bind-host` | no | Native host of the configured conversation (default `AVENOR_BIND_HOST`) |
| `--bind-session` | no | Native session ID of the configured conversation (default `AVENOR_BIND_SESSION`) |

### Commands

#### status [runtime-id]

Fetch the status snapshot of a runtime, or the supervisor if no runtime-id given. Outputs JSON.

```sh
avenor control --socket /tmp/avenor.sock status
avenor control --socket /tmp/avenor.sock status rt-12345
```

#### list

List all running child runtimes. Outputs JSON array.

```sh
avenor control --socket /tmp/avenor.sock list
```

#### tail

Subscribe to and tail all events from all runtimes. Outputs NDJSON.

```sh
avenor control --socket /tmp/avenor.sock tail
```

The stream ends when the control server shuts down, including when the server refuses the subscription because shutdown has already begun. A connection that drops before the subscription is answered exits 1.

#### spawn [flags]

Spawn a new runtime under the supervisor with the given parameters. Outputs JSON result with assigned runtime-id.

Spawn flags (all optional):

| Flag | Description |
|------|-------------|
| `--prompt` | Inline prompt text (mutually exclusive with `--prompt-file`) |
| `--prompt-file` | Path to prompt file (mutually exclusive with `--prompt`) |
| `--dir` | Working directory |
| `--agent` | Agent persona |
| `--label` | Free-form label for log correlation |
| `--model` | Backend-specific model ID |
| `--backend` | Runtime backend: `opencode-acp`, `agy`, `gemini-acp`, `cursor-acp`, `dsh`, `fx`, `codex-app-server`, `opencode-http`, `pi`, `poo`, `claude` |
| `--server-url` | Long-lived ACP server endpoint |
| `--on-event` | Path to write NDJSON events |
| `--sentinel-file` | Path to write completion sentinel |
| `--permission-handler` | Permission resolver (e.g., `file:<path>`) |
| `--auto-approve` | Automatically approve all permission requests |
| `--no-park` | End the run when its turn succeeds instead of parking it for follow-up prompts. Releases the backend immediately; a prompt queued before the run ended still runs as its next turn, and once it has ended it cannot be prompted, so a follow-up has to resume it in a new runtime, which keeps the opt-out (see [stable.md](stable.md#spawning-child-runtimes)) |
| `--persist-sessions` | Persist the backend session (see [backends.md](backends.md#persisted-sessions-and-resume)) |
| `--messaging` | Request poo messaging on or off. Omitted defaults on for an ordinary spawn and off for workflow nodes, loop or team phases, and permission-decider runs. True is refused for loop and team spawns. A poo launch with it on receives the `avenor-inbox` feed and the `avenor_message` entry. |
| `--delegation` | Give a poo child its own `avenor_spawn`, `avenor_status`, `avenor_await`, `avenor_result`, `avenor_prompt`, `avenor_cancel` and `avenor_answer_permission` entries on this supervisor. The prompt, cancel, and answer entries take the child's token from stdin and reach only a run this one spawned; the supervisor verifies each token. Off by default, or the value the selected roster entry declares; `--delegation=false` overrides a delegating entry. Requires messaging and a supervisor control socket. |
| `--timeout` | Overall session timeout (Go duration: `30s`, `5m`, etc.) |
| `--max-retries` | Maximum retry attempts on transient failure |
| `--launch-wrapper` | Opaque argv prefix placed in front of the backend process command; repeatable, each use adds one element (e.g. `--launch-wrapper nice --launch-wrapper -n --launch-wrapper 5`). Avenor does not interpret the wrapper — see [backends.md](backends.md#launch-wrapper) |

```sh
avenor control --socket /tmp/avenor.sock spawn \
  --prompt "find bugs" --label "phase-1" --on-event /tmp/events.jsonl
```

#### cancel [runtime-id]

Cancel a running runtime. If no runtime-id given, cancels the only child or errors.

```sh
avenor control --socket /tmp/avenor.sock cancel rt-12345
```

#### prompt `<text>` [runtime-id] [--steer | --follow-up | --interrupt]

Send a prompt to the runtime. If no runtime-id given, targets the only child.
The delivery mode flags are mutually exclusive; `--follow-up` is the default.
`--mode=steer|follow-up|interrupt` is accepted as the machine form.

- `--steer` delivers into the active turn before the backend's next model call
  (starting the next turn when the runtime is idle). Supported by `pi` and
  `poo`; another backend refuses and asks for follow-up or interrupt.
- `--follow-up` queues the prompt for the next turn after the current one ends.
- `--interrupt` stops the current turn and runs this prompt next, discarding
  earlier queued prompts.

```sh
avenor control --socket /tmp/avenor.sock prompt "continue with part 2" rt-12345
avenor control --socket /tmp/avenor.sock prompt "change course" rt-12345 --steer
avenor control --socket /tmp/avenor.sock prompt "stop and refocus" rt-12345 --interrupt
```

#### answer-child-permission

Answer a pending request of a run this one spawned. The proof is the `answer_token` the spawn
result reported. That token reaches the spawner alone, so a delegated agent answers its children and
cannot answer itself or a sibling. No owner record is involved.

```sh
avenor control --socket /tmp/avenor.sock answer-child-permission \
  --answer-token-stdin --runtime rt_01J9ZTFROM \
  --option allow --message "approved: the diff is read-only" < "$SPAWN_ANSWER_TOKEN"
```

`--answer-token-stdin` keeps the credential out of argv, which every process of the same user can
read. `--request-id` is needed only when the child publishes no request file. A run whose token the
caller does not hold is refused.

#### answer-permission `<request-id>` `<option-id>` [runtime-id]

Answer a pending permission request by request-id and option-id. If no runtime-id given, targets the only child.

```sh
avenor control --socket /tmp/avenor.sock answer-permission \
  req-abc123 opt-allow
```

See [permission-handler.md](permission-handler.md) for how to integrate with your permission UI.

#### shutdown [mode]

Shut down the supervisor. Mode is `graceful` (default, waits for children) or `immediate`.

```sh
avenor control --socket /tmp/avenor.sock shutdown graceful
```

## avenor await

Wait on a run until it reaches attention or done. Resolves a run by run ID, runtime ID, or label over a control socket, or by scanning `~/.avenor/sockets` when `--socket` is omitted.

`avenor await` attaches to either a supervisor socket or a one-shot run started
with `--control-socket`. A one-shot server exposes its single run: `list` reports
it under the run id, and `status`, `history`, `subscribe`, and `result` accept
that id, so `--until done` follows it to the terminal snapshot.

```
avenor await [flags] <run-id|runtime-id|label>
```

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--socket` | `AVENOR_SOCKET` | Control socket path; the bind coordinates derive it for a configured conversation, and with neither, `avenor await` scans `~/.avenor/sockets` |
| `--bind-host` | `AVENOR_BIND_HOST` | Native host of the configured conversation; with `--bind-session`, derives the conversation's supervisor socket |
| `--bind-session` | `AVENOR_BIND_SESSION` | Native session ID of the configured conversation; with `--bind-host`, derives the conversation's supervisor socket |
| `--until` | `attention` | Wait target: `attention` (stop at `pending_permission`) or `done` (continue to terminal state) |
| `--timeout` | `0` (disabled) | Wall-clock backstop duration; exits `124` when reached |
| `--print-output` | `false` | Include the final output when the wait reaches a completed state |
| `--format` | `plain` | `plain`, `json` (NDJSON), or `result` (one JSON object) |

A conversation that names both bind coordinates — flags or their environment
defaults — dials the supervisor the conversation's feed serves, so a registered
command waits on its own children without a socket in argv. Naming one
coordinate without the other exits 2 before any dial. When that supervisor is
not running yet, `await` exits 1 with the derived path named and its owner
hinted, the same retryable refusal its sibling commands answer with; the
coordinates derive the socket path only, so `await` never reads the
conversation's binding, and its dial stays credential-free.

### Exit codes

| Code | Meaning |
|---|---|
| `0` | Reached `done` |
| `1` | The conversation's supervisor is not running (retryable — the inbox feed starts it) |
| `2` | Usage, not found, dead socket, or lost connection |
| `10` | Reached `failed` |
| `11` | Reached phase timeout |
| `12` | Reached `killed` |
| `20` | Reached `attention` (`pending_permission`) |
| `124` | Wall-clock timeout |

### Output

Plain format emits line-buffered transition records:

- `ATTENTION permission <runtime_id> <summary>`
- `TURN-DONE <runtime_id>`
- `END <failed|timeout|killed> <runtime_id> [reason]` (completion emits `TURN-DONE`)

In plain format, `--print-output` prints the final payload after `---`.
With `--format json`, transitions are emitted as NDJSON, and `--print-output`
adds a separate `final_output` record.

With `--format result`, only the transition that ends the wait is emitted.
The JSON object includes `runtime_id`, the event, and, for a failed, timed-out,
or killed child, its phase and stop reason when known. `--print-output` adds
`final_output` to that same object. Generated `avenor_await` tools use this
format. The format does not change the exit codes.

### Example

```sh
avenor await --socket /tmp/avenor.sock run-123 --until done --print-output
```

## avenor watch

Read or tail NDJSON event logs, with optional digestion into human-readable format.

```
avenor watch [flags] <log>
```

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--follow` | `false` | Poll and tail the log instead of reading to EOF |
| `--format` | `plain` | Output format: `plain` (EVENT lines) or `json` (pass-through NDJSON) |
| `--classify` | `false` | Prefix each plain-format line with MILESTONE \| FINDING \| ACTIVITY; in json format, adds a top-level `classify` field |
| `--poll-interval` | `250ms` | Follow-mode sleep interval |
| `--since-cursor` | (none) | Cursor file path: seek to saved offset before reading; rewrite offset on exit |

### Examples

Read a log to completion and output human-readable digest:

```sh
avenor watch --format plain /tmp/events.jsonl
```

Tail a log as it grows, updating a cursor file so you can resume from the same point:

```sh
avenor watch --follow --format plain --since-cursor /tmp/cursor /tmp/events.jsonl
```

Tail with classification (milestones, findings, etc.):

```sh
avenor watch --follow --format plain --classify /tmp/events.jsonl
```

See [watch.md](watch.md) and [events.md](events.md) for full details.

## avenor answer

Write a permission response file to answer a pending permission request. Specific to the file-based permission handler (`--permission-handler file:<path>`); not applicable when using `--auto-approve` or a control socket.

```
avenor answer [flags] <perm-base>
```

The permission handler expects files at `<perm-base>.req` (request) and `<perm-base>.req.response` (response). Flags may appear before or after `<perm-base>`; the examples below show them before the path. Repeating a flag on the same side of the path keeps the last value. Giving the same flag on both sides is an error, so a later flag cannot silently override an earlier one across the path.

A run whose supervisor derived a file handler publishes that base's parent as `sentinel_file` in its status. `--sentinel-file` takes that path and derives the base. A caller reading a run's status therefore answers it without the path convention or a control-socket connection. The path form stays for callers that already hold the base; naming both is a usage error.

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--option` | (required) | Option ID to select (must match an optionId from the .req file) |
| `--message` | (none) | Free-text message to include in the response |
| `--outcome` | `selected` | Outcome: `selected` (approve) or `cancelled` (deny) |
| `--force` | `false` | Overwrite an existing response file; by default, command errors if response already exists |
| `--sentinel-file` | (none) | A run's sentinel file, whose perm base is derived instead of named. Takes the place of `<perm-base>` |

### Example

Read the request file, find an allowed option ID, and answer:

```sh
cat /tmp/run.perm.req | jq '.options[] | select(.kind == "allow") | .optionId'
# Output: opt-12345

avenor answer --option opt-12345 --message "approved by ops" /tmp/run.perm
```

See [permission-handler.md](permission-handler.md) for full integration guide.

## avenor mcp

Run an MCP (Model Context Protocol) server that orchestrates avenor runtimes. Used by Claude and other compatible clients to invoke agents remotely.

```
avenor mcp [flags]
```

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--transport` | `stdio` | Transport: `stdio` (default, single client) or `http` (multi-client) |
| `--control-socket` | (none) | Unix socket path for the supervisor (created if not present and `--no-autostart` is not set) |
| `--supervisor-socket` | (none) | Unix socket path for an existing supervisor; requires `--no-autostart` |
| `--no-autostart` | `false` | Disable automatic supervisor startup; requires `--supervisor-socket` |
| `--idle-timeout` | `30m` | Idle timeout before server exits |
| `--addr` | `127.0.0.1:3748` | Address to listen on for HTTP transport |
| `--auth-token` | (none) | Bearer token for HTTP transport; defaults to `MCP_AUTH_TOKEN` env var |
| `--mcp-launch-wrapper-policy` | `$AVENOR_MCP_LAUNCH_WRAPPER_POLICY`, then `$HOME/.avenor/launch-wrapper-policy.json` | Policy file forwarded to a supervisor this command autostarts; ignored when attaching to an existing supervisor (see [backends.md](backends.md#mcp-surfaces-operator-allowlist)) |
| `--bind-host` | (none) | Native host conversation this server is launched for; its bound broker run becomes the children's parent and serves `avenor://inbox`. Requires `--bind-session`, stdio only (see [messaging.md](messaging.md#mcp-conversation-launch)) |
| `--bind-session` | (none) | Native session id of the conversation `--bind-host` names |
| `--bind-output-fd` | (none) | Optional inherited pipe descriptor open for writing, other than `0`, `1` and `2`, that the conversation's credentials are handed over on as one JSON line; requires `--bind-host` and `--bind-session`; the launch marks it close-on-exec, bounds the write, and closes it |

### Examples

Run stdio MCP server (single client):

```sh
avenor mcp
```

Run HTTP MCP server on a custom port:

```sh
avenor mcp --transport http --addr 0.0.0.0:9000 --auth-token secret123
```

Connect to an existing supervisor:

```sh
avenor mcp --transport stdio --supervisor-socket /tmp/avenor.sock --no-autostart
```

Serve one native host conversation and consume its inbox through the MCP
`avenor://inbox` resource (no handoff pipe needed):

```sh
avenor mcp --transport stdio --supervisor-socket /tmp/avenor.sock --no-autostart \
  --bind-host poo --bind-session session-abc
```

Serve one native host conversation and also receive its messaging identity on an
inherited pipe (descriptor 3 here), for hosts that run `avenor feed broker`:

```sh
avenor mcp --transport stdio --supervisor-socket /tmp/avenor.sock --no-autostart \
  --bind-host poo --bind-session session-abc --bind-output-fd 3
```

See [mcp.md](mcp.md) for protocol details and client configuration.

## avenor workflow

Drive a [durable workflow](workflow.md) through a stable supervisor's control socket. All subcommands take `--socket` (before or after the subcommand). `claim`, `start`, and `heartbeat` are control-plane commands sent through the `workflow.command` control method, not CLI subcommands. See [trust model and control surfaces](/trust#controls) for which workflow controls exist on each surface and what the socket boundary does not confine.

```
avenor workflow <command> [args] [flags]
```

### Commands

| Command | Purpose |
|------|---------|
| `create --request-file FILE` | Register a versioned template. |
| `instantiate --template-id ID --template-version V --request-file FILE [--idempotency-key KEY]` | Create an instance of a template version. With a key, a retried same-key request returns the original workflow; reuse for a different request is a conflict. |
| `status <workflow-id>` | Current workflow snapshot summary. |
| `wait <workflow-id> [--timeout 30s]` | Block until terminal or timeout. |
| `inspect <workflow-id>` | Full instance detail. |
| `events <workflow-id> [--after-seq N] [--limit N]` | Event log. |
| `complete <workflow-id> <node-id> --activation-id ID --attempt-id ID --lease-id ID --request-file FILE` | Complete a machine/external handoff activation. |
| `gate <workflow-id> <node-id> <gate-id> --activation-id ID --operation OP --request-file FILE` | Record a gate decision (`satisfy`, `reject`, `waive`, `external_result`). |
| `skip <workflow-id> <node-id> --request-file FILE` | Waive every unsatisfied required gate on a parked activation. |
| `unblock <workflow-id> <node-id> --request-file FILE` | Return a blocked activation to ready. |
| `cancel <workflow-id> --reason TEXT [--actor ID]` | Cancel the whole instance: terminal `canceled`, in-flight attempts terminated. |

### Examples

Register a template and instantiate a work unit:

```sh
avenor workflow create --socket /tmp/avenor.sock \
  --request-file templates/software-factory/work.json

echo '{"metadata":{"issue":"115"}}' > /tmp/instance.json
avenor workflow instantiate --socket /tmp/avenor.sock \
  --template-id software-factory-work --template-version 1.0.0 \
  --request-file /tmp/instance.json --idempotency-key umpire-115
```

Observe the workflow:

```sh
avenor workflow status --socket /tmp/avenor.sock wf_...
avenor workflow inspect --socket /tmp/avenor.sock wf_...
avenor workflow events --socket /tmp/avenor.sock wf_... --after-seq 0 --limit 50
```

Complete a run node with evidence and a declared outcome:

```sh
avenor workflow complete --socket /tmp/avenor.sock \
  wf_... assessment \
  --activation-id act_... --attempt-id att_... --lease-id lease_... \
  --request-file /tmp/complete.json
```

Record an external gate result bound to an exact PR head:

```sh
avenor workflow gate --socket /tmp/avenor.sock \
  wf_... review ci \
  --activation-id act_... --operation external_result \
  --request-file /tmp/ci-result.json
```

See [workflow.md](workflow.md) for the full durable-workflow reference and the `templates/software-factory/README.md` guide for a complete example.

## avenor probe

Run a diagnostic probe against an OpenCode ACP backend to discover its capabilities and configuration.

```
avenor probe --out <transcript>
```

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--dir` | `.` | Working directory for the probe |
| `--out` | (required) | Path to write the probe transcript (NDJSON events) |
| `--prompt` | (default) | Override the default probe prompt; used only in Stage 1 discovery |
| `--timeout` | `5m` | Probe timeout |

### Example

Probe an OpenCode installation and save the transcript:

```sh
avenor probe --dir /path/to/project --out /tmp/probe.jsonl
```

Then read the transcript:

```sh
avenor watch /tmp/probe.jsonl
```

See [backends.md](backends.md) for more on backend discovery.

## avenor broker

Manage a hub broker profile, node client config, and enrollment:

```sh
avenor broker init --addr 127.0.0.1:8787 --advertise-url https://hub.example.com
avenor broker run
avenor broker enroll --local
avenor broker enroll --url https://hub.example.com
avenor broker pending
avenor broker accept ABCD-EFGH
avenor broker accept --batch
avenor broker token --kind observer
avenor broker token --kind operator
```

Subcommands read `--config` for the hub profile (default `$AVENOR_BROKER_CONFIG`,
else `$XDG_CONFIG_HOME/avenor/broker.json`, defaulting to
`~/.config/avenor/broker.json`) and `--client-config` for the node client config
(default `$AVENOR_CLIENT_CONFIG`, else `$XDG_CONFIG_HOME/avenor/client.json`,
defaulting to `~/.config/avenor/client.json`); both are mode 0600. `init` writes
a hub profile. By default, it also writes a local node client config with a fresh
node credential (`--no-local-client` skips it). It refuses to overwrite existing
files without `--force`. `run` starts the supervisor from the hub profile with
the broker, enrollment routes, node-token verification and observer and
operator credentials wired. The hub must run from that profile before a node pairs against it.
`enroll --local` writes or reuses the local client config against the local hub
profile (useful after `init --no-local-client` or a bind change). `enroll --url`
requests pairing, waits for acceptance (`--timeout`, default 5m), and saves the
hub URL and node credential; `--label` defaults to the hostname. Remote
enrollment should use the hub's advertised `https://` URL. `accept` accepts one
code, or with `--batch` reads codes one per line from stdin until EOF (`Ctrl+D`)
or interrupt (`Ctrl+C`). It prints ✓ or ✗ for each line. `pending` lists pending
requests. `token --kind observer|operator|admin|node` prints one credential (`node` reads
the node client config). See [Broker profiles](messaging.md#broker-profiles-and-node-client-config)
and [Enrolling a node](messaging.md#enrolling-a-node).

## avenor parent-token

Print a fresh 256-bit random parent-link credential as 64 lowercase hex characters. Use it to mint the shared credential that links a child branch supervisor's broker to its parent's broker. See [messaging.md](messaging.md#linking-a-branch) for how the token is carried and consumed.

```
avenor parent-token
```

### Flags

None.

### Example

Mint a token and hand it to both sides of a parent link:

```sh
avenor parent-token
# Output: 3f9c1a… (64 hex characters, one line)
```

Each invocation prints a different token; the value is never persisted by this command.

## Common Patterns

### Long-lived supervisor with on-demand agents

Start a supervisor in the background, then spawn agents as needed:

```sh
# Terminal 1: Start supervisor
avenor stable --control-socket /tmp/avenor.sock &
SUPERVISOR_PID=$!

# Terminal 2: Spawn a phase-1 agent
avenor control --socket /tmp/avenor.sock spawn \
  --prompt "analyze the codebase" \
  --label phase-1 \
  --on-event /tmp/phase1.jsonl

# Terminal 2: Tail its output in real-time
avenor watch --follow --format plain /tmp/phase1.jsonl

# When phase-1 finishes, spawn phase-2 on the same supervisor
avenor control --socket /tmp/avenor.sock spawn \
  --prompt "generate tests for the issues found" \
  --label phase-2 \
  --on-event /tmp/phase2.jsonl

# Shutdown supervisor when done
avenor control --socket /tmp/avenor.sock shutdown graceful
kill $SUPERVISOR_PID 2>/dev/null
```

### Permission handling via file

Run an agent with file-based permission handling:

```sh
# Start agent with a file-based permission handler
avenor run --prompt-file prompt.txt \
  --sentinel-file /tmp/run.sentinel \
  --permission-handler file:/tmp/run.perm \
  --on-event /tmp/events.jsonl &
RUN_PID=$!

# Monitor for permission requests
avenor watch --follow /tmp/events.jsonl | grep -i "permission.request" &

# When you see a request, answer it
avenor answer --option opt-allow /tmp/run.perm

# Wait for the child, then read the outcome
wait "$RUN_PID"
cat /tmp/run.sentinel
```

### Multi-phase workflow with control socket

Orchestrate a multi-phase workflow using control commands:

```sh
# Start first phase
avenor run --prompt "phase 1 prompt" \
  --control-socket /tmp/rt.sock \
  --on-event /tmp/events.jsonl &

# While it's running, monitor status
sleep 2
avenor control --socket /tmp/rt.sock status

# Interrupt the current turn and send the next prompt
avenor control --socket /tmp/rt.sock prompt "phase 2 prompt" --interrupt

# Tail events
avenor watch --follow /tmp/events.jsonl
```

### Event log inspection with cursor tracking

Process event logs incrementally, remembering position across runs:

```sh
# Initial read and cursor save
avenor watch --format plain --since-cursor /tmp/cursor /tmp/events.jsonl

# Later, resume from saved position
avenor watch --follow --format plain --since-cursor /tmp/cursor /tmp/events.jsonl
```

## Exit Codes

- `0` — Success (session ended with stop_reason "success" or no explicit reason)
- `1` — General error or session ended with stop_reason "error"; may trigger retry if `--max-retries` > 0
- `2` — Flag validation error (unknown flags, malformed values, `--prompt`/`--prompt-file` conflict), or a session that ended with stop_reason `refusal` or `tool_denied`
- `3` — Session ended with stop_reason `max_tokens`
- `4` — Session ended with stop_reason `max_turn_requests`
- `5` — Blocked (a phase aborted with an abort marker)
- `6` — Provider quota exhausted (`quota_exhausted`); fall back to another model or retry later
- `7` — Provider rate limit (`rate_limited`); retried when `--max-retries` > 0
- `8` — Provider rejected the credentials (`auth_rejected`); refresh credentials (for example `pi auth login`) before retrying
- `124` — Overall session timeout (`--timeout` reached)
- `130` — Cancelled (`SIGINT`, `SIGTERM`, or context cancellation)

A provider limit failure is reported as exit code 6, 7, or 8 instead of 1, so an
orchestrator can distinguish "out of quota, switch or retry later", "throttled,
wait", and "credentials refused, refresh them" from "the agent failed" without
reading the event log.

### Completion sentinel

With `--sentinel-file`, the file contains the status, session ID, and stop
reason, plus any applicable extra lines:

```
FAILED
SESSION=ses_abc123
STOP_REASON=rate_limited
EXIT_CODE=7
RETRY_AFTER=20
RUN=a3f9...
```

`RETRY_AFTER` (whole seconds) appears only when the provider stated how long to
wait. Without a hint, the line is omitted; it is never emitted empty.

See [loop.md](loop.md) for how exit codes interact with multi-phase loops.

## Environment Variables

- `AVENOR_OPENCODE_URL` — Default server URL if `--server-url` not set (only consulted for subprocess discovery)
- `AVENOR_PARENT_BROKER_URL` — Parent broker URL `avenor stable` joins when `--broker-parent-url` is empty or absent; a non-empty flag overrides it. An interactive supervisor autostart (the `pi` extension or `avenor mcp`) joins the hub this names without command-line changes
- `AVENOR_PARENT_BROKER_TOKEN` — Parent-link credential consumed by `avenor stable` on both sides of a parent link; required when the effective parent URL is non-empty, and a credential without a URL runs the broker as the tree's parent broker. Prefer this over `--broker-parent-token`
- `MCP_AUTH_TOKEN` — Bearer token for HTTP MCP server if `--auth-token` not set
- `OPENCODE_CONFIG_DIR` — Directory to search for opencode config; defaults to `~/.config/opencode/`

## Related Documentation

- [stable.md](stable.md) — Supervisor architecture and lifecycle
- [control-protocol.md](control-protocol.md) — Control plane protocol and command semantics
- [watch.md](watch.md) — Event log digestion and filtering
- [permission-handler.md](permission-handler.md) — Permission request/response flow
- [mcp.md](mcp.md) — MCP server configuration and protocol
- [backends.md](backends.md) — Supported runtime backends
- [loop.md](loop.md) — Multi-phase loop configuration
- [workflow.md](workflow.md) — Durable workflows: templates, gates, composition, recovery
- [events.md](events.md) — Event schema and types
