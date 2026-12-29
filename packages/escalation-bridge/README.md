# @dougbots/avenor-escalation-bridge

Thin TypeScript wrapper around Avenor's Go escalation bridge (`avenor
escalation-bridge`). It spawns the Go binary with the protocol implemented in
`internal/escalationbridge`, so the TypeScript and Go surfaces share one
implementation and one set of decision-file semantics.

The bridge watches a durable workflow for parked `awaiting_gate` activations,
carries each pending human gate to a transport webhook, and records the human's
answer through the ordinary gate command path. Avenor ships no notification
code; the bridge is the transport half, kept deliberately generic:

- **ask**: POSTs a JSON question payload to `--webhook-url` (a Slack bot, a
  pager script — anything that can receive a webhook)
- **answer**: polls `--decision-dir` for `decision-<activation>-<gate>.json`
  files written by the transport

The Go runtime, the Python reference in
[`templates/escalation-bridge/bridge.py`](../../templates/escalation-bridge/bridge.py),
and the decision-file protocol are documented in
[templates/escalation-bridge/README.md](../../templates/escalation-bridge/README.md)
and [docs/escalation.md](../../docs/escalation.md).

## CLI

Install or point at an `avenor` binary via `AVENOR_BIN`, `PATH`, or the
installer-managed location, then:

```sh
avenor-escalation-bridge --socket /tmp/avenor-stable.sock --workflow-id wf_... \
  --template templates/escalation-bridge/demo.json \
  --webhook-url http://127.0.0.1:8765/ask --decision-dir /tmp/escalation \
  [--wait 30s] [--gate-timeout 15m] [--poll 2s]
```

The wrapper forwards its argv to `avenor escalation-bridge`, inherits stdio,
forwards `SIGINT`/`SIGTERM` to the child, and waits for the child to exit before
exiting with its code (`130` on an interrupt). The bridge exits `0` once the
workflow reaches a terminal state; transient RPC/webhook failures back off and
retry inside the Go process.

## Library

The package exports only the process wrapper; protocol helpers live in Go:

```ts
import { runBridge, runBridgeCli, buildBridgeArgs } from '@dougbots/avenor-escalation-bridge'
import type { BridgeOptions } from '@dougbots/avenor-escalation-bridge'

const code = await runBridge({
  socketPath: '/tmp/avenor-stable.sock',
  workflowId: 'wf_...',
  webhookUrl: 'http://127.0.0.1:8765/ask',
  decisionDir: '/tmp/escalation',
  templatePath: 'templates/escalation-bridge/demo.json',
  // optional: wait / gateTimeout / poll (contract strings like '30s'),
  // or waitMs / gateTimeoutMs / pollMs (rounded up to whole seconds)
})
```

- `runBridge(options)` spawns `avenor escalation-bridge` for `options` and
  resolves with its exit code. It forwards `SIGINT`/`SIGTERM` to the child and
  removes its signal listeners when the child exits. Missing binaries and spawn
  failures reject with an actionable error naming `AVENOR_BIN` and installation.
- `buildBridgeArgs(options)` returns the argv passed to the `avenor` binary
  (`['escalation-bridge', '--socket', ...]`).
- `runBridgeCli(argv?)` forwards an existing argv to `avenor escalation-bridge`
  with stdio inherited and signal forwarding; the `avenor-escalation-bridge`
  bin runs it.

`BridgeOptions` accepts `binaryPath`, `signal` (an `AbortSignal` that sends
`SIGTERM` to the child), and `spawn` (a child-process seam for unit tests).

## Bound gates and trust model

Unlike Python's `urllib`-based reference, the Go bridge refuses 3xx webhook
redirects so the question payload is never forwarded to a redirect target.
Decision files, bound gates (`subject_binding` pinned subject handling), and
the trust model — decision directory created `0700`, refusal of
group-/other-writable pre-existing directories, self-asserted `actor`, and
full `latestOutputs` in the ask payload — match the protocol documented in
[templates/escalation-bridge/README.md](../../templates/escalation-bridge/README.md)
and [docs/escalation.md](../../docs/escalation.md).
