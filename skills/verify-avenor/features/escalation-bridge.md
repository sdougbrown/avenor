# Escalation bridge — `avenor escalation-bridge`

## What it proves

`avenor escalation-bridge` watches a workflow for parked `awaiting_gate`
activations, POSTs each pending human gate question to a transport webhook,
polls the transport's decision file, and records the human decision through the
ordinary `workflow.command` gate path. The Go runtime enforces the protocol's
safety rules: strict positive `<integer><s|m|h>` durations, `0700` decision
directory creation with refusal of group-/other-writable pre-existing dirs,
webhook redirect refusal, partial-write tolerance before moving malformed
files under `rejected/`, bound-gate pinned subject submission and pre-submit
re-check, archive-only-after-acceptance under `recorded/`, and `SIGINT`/`SIGTERM`
cleanup exiting `130`.

This drive uses the shipped
[`templates/escalation-bridge/demo.json`](../../../templates/escalation-bridge/demo.json)
template (manual nodes only — no model backend required), a tiny local webhook
transport, and a JSON-RPC driver for the manual claim → start → complete cycle.
It proves the bridge asks with the exact pinned subject, records the decision
with the transport's evidence pointer, and exits `0` once the workflow reaches
its terminal outcome.

## Prerequisites

- Build the binary: `mise run go-build` (→ `./avenor`).
- Run from the repo root (so `templates/escalation-bridge/demo.json` resolves).
- Fresh scratch dir with isolated workflow roots and `0700` adapters dir.

## Fixture

```bash
set -eu; cd "$(git rev-parse --show-toplevel)"
SCRATCH=$(mktemp -d /tmp/avenor-verify.XXXXXX); SOCK="$SCRATCH/s.sock"
mkdir -m 0700 "$SCRATCH/adapters"
cat > "$SCRATCH/transport.py" <<'PY'
import http.server, json, os, pathlib, sys
decisions = pathlib.Path(sys.argv[1]); url_file = pathlib.Path(sys.argv[2])
question_file = pathlib.Path(sys.argv[3])
class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        question = json.loads(body)
        question_file.write_text(json.dumps(question, indent=2) + "\n")
        decision = {"decision": "satisfy", "actor": "verify@local",
                    "reason": "Approved in verification transport"}
        target = decisions / question["decision_file"]
        tmp = target.with_suffix(".tmp")
        tmp.write_text(json.dumps(decision)); os.replace(tmp, target)
        self.send_response(200); self.end_headers(); self.wfile.write(b"ok")
    def log_message(self, *args): pass
server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
url_file.write_text(f"http://127.0.0.1:{server.server_port}/ask")
server.serve_forever()
PY
cat > "$SCRATCH/drive.py" <<'PY'
import json, socket, sys, time
sock_path, wf = sys.argv[1], sys.argv[2]
sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM); sock.connect(sock_path)
f = sock.makefile("rw"); seq = 0
def rpc(method, params):
    global seq
    seq += 1
    f.write(json.dumps({"jsonrpc": "2.0", "id": seq, "method": method, "params": params}) + "\n"); f.flush()
    for line in f:
        resp = json.loads(line)
        if resp.get("id") == seq:
            if "error" in resp: raise RuntimeError(resp["error"])
            return resp.get("result")
def inspect():
    return rpc("workflow.inspect", {"workflow_id": wf})
def pending(node):
    for _ in range(200):
        d = inspect()
        for a in d.get("activations") or []:
            if a["node_id"] == node and a["status"] == "pending":
                return a["activation_id"]
        time.sleep(0.1)
    raise SystemExit(f"no pending activation for {node}")
def complete(node, outcome, outputs):
    act = pending(node)
    claim = rpc("workflow.command", {"workflow_id": wf, "command": {
        "op": "claim", "node_id": node, "activation_id": act, "actor": "verify"}})
    start = rpc("workflow.command", {"workflow_id": wf, "command": {
        "op": "start", "node_id": node, "activation_id": act,
        "lease_id": claim["lease_id"], "owner_token": claim["owner_token"]}})
    rpc("workflow.command", {"workflow_id": wf, "command": {
        "op": "complete", "node_id": node, "activation_id": act,
        "attempt_id": start["attempt_id"], "lease_id": claim["lease_id"],
        "owner_token": claim["owner_token"], "outcome": outcome, "outputs": outputs}})
complete("publish", "ready", [
    {"definition_id": "summary", "value": "verify change"},
    {"definition_id": "repository", "value": "org/repo"},
    {"definition_id": "pull_number", "value": 123},
    {"definition_id": "head_sha", "value": "abc123"},
])
complete("merge-auth", "authorized", [
    {"definition_id": "authorized_head", "value": "abc123"},
])
# Wait for the bridge to record the gate and reconcile to activate.
for _ in range(300):
    d = inspect()
    gates = d.get("gates") or []
    acts = d.get("activations") or []
    if any(g.get("gate_id") == "merge-authorization" and g.get("status") == "passed" for g in gates):
        if any(a["node_id"] == "reconcile" and a["status"] == "pending" for a in acts):
            break
    time.sleep(0.1)
else:
    raise SystemExit("gate decision was not recorded")
complete("reconcile", "merged", [])
PY
```

## Drive

```bash
./avenor stable --control-socket "$SOCK" \
  --workflow-root "$SCRATCH/workflows" \
  --workflow-adapter-dir "$SCRATCH/adapters" \
  --max-runtimes 1 --idle-timeout 5m --shutdown-timeout 10s \
  &> "$SCRATCH/stable.log" &
STABLE_PID=$!
for _i in $(seq 1 50); do
  ./avenor control --socket "$SOCK" list >/dev/null 2>&1 && break
  sleep 0.2
done
./avenor control --socket "$SOCK" list >/dev/null 2>&1 || { echo "FAIL: socket not ready"; exit 1; }

./avenor workflow create --socket "$SOCK" \
  --request-file templates/escalation-bridge/demo.json
echo '{}' > "$SCRATCH/instance.json"
WF=$(./avenor workflow instantiate --socket "$SOCK" \
  --template-id escalation-demo --template-version 1.0.0 \
  --request-file "$SCRATCH/instance.json" |
  python3 -c 'import json,sys;print(json.load(sys.stdin)["workflow_id"])')

python3 "$SCRATCH/transport.py" "$SCRATCH/decisions" "$SCRATCH/webhook.url" \
  "$SCRATCH/question.json" &> "$SCRATCH/transport.log" &
TRANSPORT_PID=$!
for _i in $(seq 1 50); do [ -s "$SCRATCH/webhook.url" ] && break; sleep 0.1; done
WEBHOOK=$(cat "$SCRATCH/webhook.url")

./avenor escalation-bridge --socket "$SOCK" --workflow-id "$WF" \
  --webhook-url "$WEBHOOK" --decision-dir "$SCRATCH/decisions" \
  --template templates/escalation-bridge/demo.json \
  --wait 1s --gate-timeout 1m --poll 1s \
  &> "$SCRATCH/bridge.log" &
BRIDGE_PID=$!

python3 "$SCRATCH/drive.py" "$SOCK" "$WF"
wait "$BRIDGE_PID"; BRIDGE_RC=$?
[ "$BRIDGE_RC" -eq 0 ] || { echo "FAIL: bridge exit $BRIDGE_RC"; exit 1; }
```

### Failure/edge variants

```bash
# Missing required args and strict duration parsing exit 2 with a diagnostic.
rc=0
./avenor escalation-bridge --socket "$SOCK" 2> "$SCRATCH/args.err" || rc=$?
echo "$rc" > "$SCRATCH/args.code"
rc=0
./avenor escalation-bridge --socket "$SOCK" --workflow-id "$WF" \
  --webhook-url "$WEBHOOK" --decision-dir "$SCRATCH/decisions" \
  --template templates/escalation-bridge/demo.json --wait 5 \
  2> "$SCRATCH/duration.err" || rc=$?
echo "$rc" > "$SCRATCH/duration.code"

# A group-writable pre-existing decision dir is refused before any dial.
mkdir -m 0775 "$SCRATCH/writable-decisions"
rc=0
./avenor escalation-bridge --socket "$SOCK" --workflow-id "$WF" \
  --webhook-url "$WEBHOOK" --decision-dir "$SCRATCH/writable-decisions" \
  --template templates/escalation-bridge/demo.json \
  &> "$SCRATCH/writable.log" || rc=$?
echo "$rc" > "$SCRATCH/writable.code"

# SIGINT while waiting on a nonexistent socket logs interrupted and exits 130.
./avenor escalation-bridge --socket "$SCRATCH/missing.sock" --workflow-id wf_x \
  --webhook-url "$WEBHOOK" --decision-dir "$SCRATCH/decisions-sigint" \
  --template templates/escalation-bridge/demo.json \
  &> "$SCRATCH/sigint.log" &
SIGINT_PID=$!
sleep 0.5
kill -INT "$SIGINT_PID"
rc=0
wait "$SIGINT_PID" 2>/dev/null || rc=$?
echo "$rc" > "$SCRATCH/sigint.code"
```

## Evidence (capture before cleanup)

```bash
EV=/tmp/avenor-verify-evidence/$(date +%Y%m%d-%H%M%S); mkdir -p "$EV"
./avenor workflow status --socket "$SOCK" "$WF" > "$EV/workflow-status.json"
./avenor workflow inspect --socket "$SOCK" "$WF" > "$EV/workflow-inspect.json"
cp "$SCRATCH/bridge.log" "$SCRATCH/question.json" "$SCRATCH/stable.log" \
   "$SCRATCH/transport.log" "$EV/"
cp "$SCRATCH"/{args.err,args.code,duration.err,duration.code,writable.log,writable.code,sigint.log,sigint.code} "$EV/" 2>/dev/null || true
python3 - "$EV" "$SCRATCH/decisions" <<'PY'
import json, pathlib, sys
ev = pathlib.Path(sys.argv[1]); decisions = pathlib.Path(sys.argv[2])
inspect = json.loads((ev / "workflow-inspect.json").read_text())
gates = [g for g in inspect.get("gates") or [] if g.get("gate_id") == "merge-authorization"]
assert len(gates) == 1 and gates[0]["status"] == "passed", gates
gate = gates[0]
assert gate["actor"] == "verify@local" and gate["source"] == "escalation-bridge", gate
assert gate["outcome"] == "authorized" and len(gate["response_hash"]) == 32, gate
assert gate["evidence_ids"] == ["ev_bridge_" + gate["response_hash"]], gate
assert gate["subject"] == {"type": "pull_request", "repository": "org/repo",
                          "pull_request": 123, "revision": "abc123"}, gate
recorded = list((decisions / "recorded").glob("*.json"))
assert len(recorded) == 1 and gate["response_hash"] in recorded[0].name, recorded
assert not list(decisions.glob("decision-*.json")), "unarchived decision left behind"
assert not list((decisions / "rejected").glob("*.json")), "unexpected rejected decision"
question = json.loads((ev / "question.json").read_text())
assert question["subject"] == gate["subject"], question
assert question["outputs"]["head_sha"] == "abc123", question
assert json.loads((ev / "workflow-status.json").read_text())["status"] == "completed"
assert (ev / "args.code").read_text().strip() == "2"
assert (ev / "duration.code").read_text().strip() == "2"
assert "invalid duration" in (ev / "duration.err").read_text()
assert "must not be group- or other-writable" in (ev / "writable.log").read_text()
assert (ev / "sigint.code").read_text().strip() == "130"
assert "bridge: interrupted" in (ev / "sigint.log").read_text()
print("ESCALATION BRIDGE OK")
PY
kill "$TRANSPORT_PID" 2>/dev/null || true
./avenor control --socket "$SOCK" shutdown graceful
kill "$STABLE_PID" 2>/dev/null || true
wait "$STABLE_PID" 2>/dev/null || true
rm -rf "$SCRATCH"   # never delete "$EV"
```

## Observable end state (the proof)

- `bridge.log` shows `bridge: watching <wf>`, `bridge: asking
  merge-authorization ...`, `bridge: recorded satisfy by verify@local ...`, and
  `bridge: workflow terminal (completed, outcome merged)`; the bridge process
  exited `0`.
- `workflow-status.json`: `"status": "completed"`, `"terminal_outcome":
  "merged"`.
- `workflow-inspect.json`: one passed `merge-authorization` gate instance with
  `outcome: "authorized"`, `actor: "verify@local"`,
  `source: "escalation-bridge"`, a 32-char lowercase hex `response_hash`,
  `evidence_ids: ["ev_bridge_<response_hash>"]`, and the exact pinned subject
  (`org/repo`, PR 123, revision `abc123`) — never a transport-supplied subject.
- `question.json`: the webhook question carried that same pinned `subject`, the
  `decision_file` name, and the workflow's `latestOutputs` (`head_sha` = `abc123`).
- `decisions/recorded/act_...-merge-authorization-<hash>.json` holds the
  answered decision, no `decision-*.json` remains at the decision-dir root, and
  `decisions/rejected/` is empty.
- Edge variants: missing args and `--wait 5` exit `2` (`invalid duration` in
  stderr); a pre-existing `0775` decision dir is refused with `must not be
  group- or other-writable`; `SIGINT` exits `130` and logs `bridge: interrupted`.

## Gotchas

- `--poll` has a one-second floor and durations accept only a positive integer
  plus `s`, `m`, or `h` — `5`, `0s`, `1.5s`, and `-5m` all exit `2`.
- The transport must write decision files atomically (temp file + rename) or be
  prepared for the bridge to wait until the same malformed content fails two
  consecutive polls before parking it under `rejected/`.
- The decision directory is created `0700` and pre-existing group-/other-writable
  dirs are refused: `actor` is self-asserted, so any local user who can write
  there could forge a decision.
- A webhook redirect is refused (no following 3xx) so the question payload is
  never forwarded to the redirect target; address the transport at its final URL.
- Cleanup kills only the recorded PIDs — never `pkill` — and removes `$SCRATCH`,
  never `$EV`.
