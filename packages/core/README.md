# @dougbots/avenor-core

Thin shared TypeScript surface for Avenor's host packages.

The package carries the bridge client that talks to `avenor bridge`, binary
discovery and install-path helpers, the spawn schema metadata, and the small
pure DTO and formatting helpers the host packages share. Orchestration,
transport, workflow, and tool execution live in the Go engine.

## Bridge client

`BridgeClient` starts and speaks JSON-RPC to `avenor bridge` over stdio:

```ts
import { BridgeClient } from '@dougbots/avenor-core'

const client = new BridgeClient({ host: 'opencode' })
await client.start()
const status = await client.toolCall('status')
await client.close()
```

The protocol types (`BridgeInitParams`, `BridgeNotification`, run snapshots,
and related DTOs) live beside it.

## Binary discovery

`findAvenorBinary()` locates the binary through:

1. `AVENOR_BIN` environment variable
2. `avenor` on `PATH` (via `which avenor`)
3. `~/.botfiles/bin/avenor`

`getVersion`, `getInstallDir`, and `installerBinaryPath` resolve the installed
binary's version and directory.

## Spawn and shared helpers

- `spawnFieldNames`, `spawnFieldProperties`, `spawnFieldDescription`,
  `spawnFieldEnum`, `spawnSurfaceFields` publish fields from
  `schemas/spawn.input.json`.
- `validateSpawnSelection` checks the direct-versus-roster selector contract.
- `THINKING_LEVELS` is the canonical thinking-level tuple.
- Pure formatting and DTO helpers cover peer and group rendering, lifecycle
  notices, inbound broker frames, prompt-mode parsing, terminal-status checks,
  and event text extraction.
