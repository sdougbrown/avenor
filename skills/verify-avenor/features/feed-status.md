# Status feed — `avenor feed status`

## Sub-features

- One `{"data": ...}` line on start and one whenever the bound run set changes.
- The value counts running, blocked and unavailable runs, plus nested pi
  descendants, and carries the failed-refresh count.
- The feed attaches only: it never starts a supervisor.
- A supervisor whose event stream ends makes the feed exit 1, so the host
  restarts it.

## How to get to it (user POV)

A poo session installs a state/view feed whose command is `avenor feed status`
with the conversation's bind coordinates in its environment. The feed prints
one JSON line per value; poo keeps the latest value under the feed's name and
the footer reads it. The inbox feed (`avenor feed broker`) owns the
conversation's supervisor; this feed merely attaches to it.

## Driving it with the avenor binary

Start a supervisor, then start the feed against the same explicit socket. Spawn
a child and watch the feed report it.

```sh
SCRATCH=$(mktemp -d /tmp/avenor-verify.XXXXXX)
SOCK="$SCRATCH/stable.sock"
./avenor stable --control-socket "$SOCK" &> "$SCRATCH/stable.log" &
STABLE_PID=$!
until ./avenor control --socket "$SOCK" list >/dev/null 2>&1; do sleep 0.2; done

./avenor feed status --socket "$SOCK" > "$SCRATCH/status.ndjson" 2> "$SCRATCH/status.log" &
FEED_PID=$!

./avenor control --socket "$SOCK" spawn \
  --backend pi --label verify-status \
  --dir "$SCRATCH" \
  --prompt "Reply with the single word OK and nothing else." >/dev/null

for _ in $(seq 1 50); do
  grep -qF '"running":1' "$SCRATCH/status.ndjson" && break
  sleep 0.2
done
grep -qF '"running":1' "$SCRATCH/status.ndjson"

MARK=$(wc -l < "$SCRATCH/status.ndjson")
for _ in $(seq 1 100); do
  tail -n +$((MARK + 1)) "$SCRATCH/status.ndjson" | grep -qF '"running":0' && break
  sleep 0.2
done
tail -n +$((MARK + 1)) "$SCRATCH/status.ndjson" | grep -qF '"running":0'

kill -TERM "$FEED_PID"
wait "$FEED_PID"   # 0: the feed stops cleanly on SIGTERM
./avenor control --socket "$SOCK" shutdown graceful
kill "$STABLE_PID" 2>/dev/null
```

Capture the feed command, the NDJSON output, and the supervisor log in the
evidence directory.

**Observable end state (the proof):** the first line has `"running":0`; a later
line has `"running":1` while the child is live; a final line returns it to
`"running":0`. Every line is `{"data": ...}` with `runs`, `nested_total`,
`unread` and `errors` fields. The feed exits 0 on SIGTERM.

## Gotchas

- The feed does not start a supervisor. Run it before `avenor stable` and it
  exits 1; that is the restart path a host feed uses, not a bug.
- A status feed and the inbox feed can share a socket. Do not point this drive
  at a session whose live state another consumer depends on.
- `unread` is always 0: the supervisor has no read state for a CLI consumer.
  `errors` counts failed refreshes since the last successful one.
