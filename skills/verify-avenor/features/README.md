# Feature map — avenor CLI

Each file describes one user-facing feature: what it is, how a user reaches it,
and how to drive it with the avenor binary itself (the harness). The proof
state named in each file is the acceptance bar for that feature.

| Feature | File | Surface |
|---|---|---|
| Single run | [single-run.md](single-run.md) | `avenor run` → events + sentinel |
| Host bridge | [bridge.md](bridge.md) | `avenor bridge` → JSON-RPC handshake, supervisor tools and shutdown |
| Supervisor + control plane | [stable-control.md](stable-control.md) | `avenor stable` + `avenor control` |
| Peer groups | [groups.md](groups.md) | `avenor group` through a linked broker and a hub restart |
| Broker profiles, enrollment, observer | [broker-profiles.md](broker-profiles.md) | `avenor broker init/run/enroll/accept/pending/token` + `/broker/enroll/*` + observer roster reads |
| Event stream reader | [watch.md](watch.md) | `avenor watch` |
| Permission answering | [permissions.md](permissions.md) | `avenor answer` + permission handler files |
| Broker messages | [broker-messaging.md](broker-messaging.md) | spawned child ↔ supervisor ask/reply over the broker; the child-ask leg does not pass with the installed extension — [messaging.md](messaging.md#the-bound-generation) step 3 is the recipe that does |
| Broker feed | [feed-broker.md](feed-broker.md) | `avenor feed broker` → poo feed NDJSON |
| Status feed | [feed-status.md](feed-status.md) | `avenor feed status` → one `{"data": ...}` line per run-set change |
| Messaging tools | [messaging.md](messaging.md) | `avenor_message` (six actions) + `avenor_peers` (list/rename/last) from a host session and its children |
| Child message CLI | [message-cli.md](message-cli.md) | `avenor message --action tell|ask|reply|withdraw` as a broker child |
| Owner message bind | [message-bind.md](message-bind.md) | owner-only `message_bind` over the stable control socket → credentials + typed refusals |
| Bound conversation CLI | [bound-cli.md](bound-cli.md) | `feed broker --bind-*` derives the session's supervisor, starts and owns it, binds once → `avenor spawn`/`status`/`result`/`message` read the live binding, no credential in argv or env |
| MCP conversation launch & inbox | [mcp-conversation-binding.md](mcp-conversation-binding.md) | `avenor mcp --bind-host/--bind-session` (optional `--bind-output-fd`) → optional pipe handoff, `avenor://inbox` subscriptions (`2025-11-25` & `2026-07-28`), shared feed lock, bound `message` replies |
| Pi completion notices | [pi-completions.md](pi-completions.md) | real `pi --mode rpc` host + `avenor` supervisor + `pi` children → footer `avenor` status and `avenor-completion` messages |
| Config validation | [verify-command.md](verify-command.md) | `avenor verify` |
| Launch identity | [provenance.md](provenance.md) | `avenor run --team-file` → MCP env + phase/team events |
| Workflow launch wrappers | [workflow-launch-wrappers.md](workflow-launch-wrappers.md) | `avenor stable` + `avenor workflow` → wrapper argv + marker completion |
| Workflow instantiate idempotency | [workflow-instantiate-idempotency.md](workflow-instantiate-idempotency.md) | `avenor stable` + `avenor workflow` → same-key retry convergence + conflict |
| Workflow completion command | [workflow-command-completion.md](workflow-command-completion.md) | `avenor stable` + `avenor workflow` → supervisor-side check argv, stdout evidence, pointer output |
| Workflow retry backoff | [retry-backoff.md](retry-backoff.md) | `avenor stable` + `avenor workflow` → held activation + timed second attempt |
| Workflow controller diagnostics | [workflow-controller-diagnostics.md](workflow-controller-diagnostics.md) | `avenor stable` + `avenor workflow` → unresolved_selection diagnostic + bounded re-dispatch |
| Escalation bridge | [escalation-bridge.md](escalation-bridge.md) | `avenor escalation-bridge` → webhook question + decision recording + exit 0/130 |
| Claude peer layer | [claude-peers.md](claude-peers.md) | plugin `hooks/` mods layer → `SendMessage({to:"avenor:*"})`, inbound prompt turn, blocking `ask` |
| Top-level Pi–Claude peers | [top-level-peers.md](top-level-peers.md) | independent sessions → central broker over outbound polling, combined local-child peers, identity lifecycle |
| Codex peer layer | [codex-peers.md](codex-peers.md) | plugin `hooks/codex.json` command hooks → identity-bound `message`/`peers`, `codex queue` idle delivery |
| OpenCode conversations | [opencode-conversations.md](opencode-conversations.md) | native OpenCode host per-conversation messaging (tell, ask, reply, withdraw, child-parent routing) |
| OpenCode transcript panel | [opencode-transcript-panel.md](opencode-transcript-panel.md) | `/avenor` shows live and recently completed run transcripts in the spawning conversation |
| Agy ACP backend | [agy-acp.md](agy-acp.md) | `avenor --backend agy` over `agy acp --stdio` → single run, `AVENOR_AGY_TRANSPORT` migration refusal, permission relay, cancel, cold cross-process resume, broker channel-tools |
