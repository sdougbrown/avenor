# Host bridge

Run `mise run bridge-integration-test` from the repo root. The task builds Go
and JS, then runs `BridgeClient` against `./avenor` with a temporary home.
Save the test output. The test needs no model or running supervisor.

To inspect the JSON-RPC exchange, run `./avenor bridge --host pi` with `HOME`
and `AVENOR_HOME` set to the same empty scratch directory. Send one line at a
time, waiting for each matching `id` before sending the next. Keep stdin open:
EOF cancels outstanding calls. Capture stdout separately from stderr.

```jsonl
{"jsonrpc":"2.0","id":1,"method":"bridge.init","params":{"protocol_version":1,"host":"pi"}}
{"jsonrpc":"2.0","id":2,"method":"tool.call","params":{"tool":"status","args":{}}}
{"jsonrpc":"2.0","id":3,"method":"bridge.shutdown","params":{}}
```

## Proof

1. The first result reports `protocol_version: 1`, `mode: "host"` and `host: "pi"`.
   No supervisor socket exists yet.
2. The status result has `is_error: false` and `structured` data. A socket now
   exists under `$HOME/.avenor/sockets`. Record the bridge and supervisor PIDs.
3. The final result is `{"ok":true}`. The bridge exits 0, both PIDs are gone
   and no socket remains. Remove the scratch directory.

To abandon a pending wait, send `{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":2}}`
with the pending request's ID. This cancels the wait, not the run. See
[supervisor control](stable-control.md) to check the run itself.
