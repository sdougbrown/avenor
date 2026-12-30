import { expect, test } from 'bun:test'
import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { BridgeClient } from '../src/index.js'
import { resolveFakeAvenorBinary } from './fixtures/fake-avenor-bin.js'

// Other suites in the same Bun process set AVENOR_BIN to the stable-only fixture.
const binary = process.env.AVENOR_BIN
test.skipIf(!binary || binary === resolveFakeAvenorBinary())('real bridge starts lazily, serves status and releases its supervisor', async () => {
  const home = mkdtempSync(join(tmpdir(), 'avenor-bridge-'))
  const sockets = () => readdirSync(home, { recursive: true, withFileTypes: true }).filter(f => f.isSocket())
  let child!: ChildProcessWithoutNullStreams
  const client = new BridgeClient({
    host: 'pi',
    spawn(binary, args) {
      child = spawn(binary, args, {
        env: { ...process.env, HOME: home, AVENOR_HOME: home, XDG_CONFIG_HOME: home, AVENOR_MCP_LAUNCH_WRAPPER_POLICY: '' },
      })
      return child
    },
  })
  try {
    expect(await client.start()).toEqual({ protocol_version: 1, mode: 'host', host: 'pi' })
    expect(sockets()).toHaveLength(0)
    const status = await client.toolCall('status')
    expect(status.is_error).toBe(false)
    expect(status.structured).toEqual({ runs: [], count: 0 })
    expect(sockets().length).toBeGreaterThan(0)
    const children = process.platform === 'linux'
      ? readdirSync(`/proc/${child.pid}/task`).flatMap(tid => {
          try { return readFileSync(`/proc/${child.pid}/task/${tid}/children`, 'utf8').trim().split(/\s+/).filter(Boolean).map(Number) }
          catch { return [] } // The thread may have exited during enumeration.
        })
      : []
    if (process.platform === 'linux') expect(children.length).toBeGreaterThan(0)
    await client.shutdown()
    expect(client.state).toBe('closed')
    expect(child.exitCode).toBe(0)
    expect(sockets()).toHaveLength(0)
    for (const pid of [child.pid!, ...children]) expect(() => process.kill(pid, 0)).toThrow()
  } finally {
    await client.close()
    rmSync(home, { recursive: true, force: true })
  }
})
