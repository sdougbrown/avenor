# Broker profiles, node enrollment, and observer

`avenor broker init --config HUB --client-config CLIENT` writes a mode-0600 hub
profile and a local node client config with a fresh node credential; `avenor
broker run --config HUB` starts its supervisor with the broker bind, enrollment
routes (`/broker/enroll/*`), node-token requirement on `/register`, and
read-only observer credential wired. `avenor broker enroll --client-config
CLIENT --url <hub>` blocks while printing a pairing code; on the hub, `avenor
broker pending --config HUB` shows the request and `avenor broker accept
--config HUB <code>` accepts it (or `accept --batch` reads codes one per line
from stdin, printing ✓/✗ until EOF or Ctrl+C). Accepting mints a node
credential, persists it in the hub link state file, and the waiting enroll saves
`broker_url` and `node_token` into the client config. `avenor broker enroll
--local --config HUB --client-config CLIENT` writes/reuses the local node
client config without pairing.

Top-level peer hooks and the pi extension resolve `broker_url` and `node_token`
from the node client config when `AVENOR_BROKER_URL` is absent, and send
`node_token` on `/register`; a provisioned child identity env never falls back
to the node config. Local `avenor stable` supervisors without explicit parent
flags/env use the client config as their parent link.

`avenor broker token --config HUB --kind observer` prints the observer bearer.
`GET <hub>/sessions` and `GET <hub>/last_message?target=...` with
`Authorization: Bearer <observer token>` return the roster and recorded last
turn without creating a run record; the observer never appears in `sessions`,
holds no lease, and cannot POST `/last_message` or `/rename`. The same token
without authentication is refused 401.

Proof state: with a real broker from `broker run`, a node enrolled through
pairing registers a top-level peer with its `node_token` (and is refused 401
without one); its supervisor run appears in the hub's observer `/sessions`
listing and last turns read through observer `/last_message`; the node
credential is persisted in the hub link state file; batch accept prints one
✓/✗ result per input line; pending expiry and admin-auth refusals hold; a write
with only the observer bearer is refused. Offline unit coverage lives in
`internal/brokeradmin`, `internal/runtime/broker/observer_test.go`,
`internal/stable/broker_enroll_test.go`, `cmd/avenor/broker_test.go`,
`marketplace/plugins/avenor/test/client-config.test.mjs`, and
`packages/pi/src/top-level-peer.test.ts`.
