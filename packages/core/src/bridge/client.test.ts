import { expect, test } from 'bun:test'
import type { ChildProcessWithoutNullStreams } from 'node:child_process'
import { EventEmitter } from 'node:events'
import { PassThrough } from 'node:stream'
import { BridgeClient } from './client.js'
import { BridgeProtocolMismatchError } from './protocol.js'

const init = { host: 'pi', protocol_version: 1, mode: 'host' } as const
const line = (body: object) => JSON.stringify({ jsonrpc: '2.0', ...body }) + '\n'

function fixture(closeTimeoutMs?: number, mode?: 'host') {
  const child = Object.assign(new EventEmitter(), {
    stdin: new PassThrough(), stdout: new PassThrough(), stderr: new PassThrough(),
    killed: false,
    kill() { this.killed = true; child.emit('close', null, 'SIGKILL') },
  })
  const sent: { jsonrpc: string; id?: number; method: string; params: unknown }[] = []
  child.stdin.on('data', data => {
    expect(data.toString().endsWith('\n')).toBe(true)
    sent.push(JSON.parse(data.toString()))
  })
  const client = new BridgeClient({
    host: 'pi', binaryPath: 'stub', closeTimeoutMs, mode,
    spawn(binary, args) {
      expect([binary, ...args]).toEqual(['stub', 'bridge', '--host', 'pi'])
      return child as unknown as ChildProcessWithoutNullStreams
    },
  })
  const reply = (body: object) => child.stdout.write(line(body))
  const ready = async () => {
    const startup = client.start()
    reply({ id: sent[0].id, result: init })
    await startup
  }
  return { child, client, sent, reply, ready }
}

test('explicit host mode rejects a child init reply', async () => {
  const { client, sent, reply } = fixture(undefined, 'host')
  const started = client.start()
  reply({ id: sent[0].id, result: { ...init, mode: 'child' } })
  await expect(started).rejects.toThrow('Invalid bridge.init response')
})

test('shares startup and shutdown, correlates split and coalesced frames', async () => {
  const { client, child, reply, sent } = fixture()
  expect(client.state).toBe('new')
  const started = client.start()
  expect(client.start()).toBe(started)
  expect(client.state).toBe('starting')
  expect(sent[0]).toMatchObject({ method: 'bridge.init', params: { protocol_version: 1, host: 'pi' } })
  reply({ id: sent[0].id, result: init })
  expect(await started).toEqual(init)
  expect(client.state).toBe('ready')
  const a = client.toolCall('status')
  const b = client.call('other')
  const output = line({ id: sent[2].id, result: 'other' }) + line({ id: sent[1].id, result: { text: 'ok', is_error: false } })
  child.stdout.write(output.slice(0, 3))
  child.stdout.write(output.slice(3))
  expect((await a).text).toBe('ok')
  expect(await b).toBe('other')
  const closing = client.shutdown()
  expect(client.close()).toBe(closing)
  expect(client.state).toBe('closing')
  expect(sent[3].method).toBe('bridge.shutdown')
  reply({ id: sent[3].id, result: { ok: true } })
  child.emit('close', 0)
  await closing
  expect(client.state).toBe('closed')
  expect(child.killed).toBe(false)
})

test('protocol mismatch explains how to upgrade and reaps the child', async () => {
  const { client, child, sent, reply } = fixture()
  const started = client.start()
  reply({ id: sent[0].id, error: { code: -32001, message: 'unsupported protocol_version', data: { supported: 2 } } })
  await expect(started).rejects.toBeInstanceOf(BridgeProtocolMismatchError)
  await expect(started).rejects.toThrow('Upgrade')
  expect(client.state).toBe('failed')
  expect(child.killed).toBe(true)
})

test('abort before send writes nothing; in-flight abort sends one cancellation and ignores late replies', async () => {
  const { client, sent, reply, ready } = fixture()
  await ready()
  await expect(client.call('never', {}, { signal: AbortSignal.abort() })).rejects.toThrow()
  expect(sent).toHaveLength(1)
  const ac = new AbortController()
  const wait = client.toolCall('spawn', { wait: true }, { signal: ac.signal })
  ac.abort(new Error('abandoned'))
  await expect(wait).rejects.toThrow('abandoned')
  expect(sent).toHaveLength(3)
  expect(sent[2]).toEqual({ jsonrpc: '2.0', method: '$/cancelRequest', params: { id: sent[1].id } })
  reply({ id: sent[1].id, result: {} })
  expect(client.state).toBe('ready')
})

test('unexpected exit rejects every pending call with bounded stderr', async () => {
  const { client, child, ready } = fixture()
  await ready()
  const calls = Promise.allSettled([client.call('a'), client.call('b')])
  child.stderr.write('discard' + 'x'.repeat(8192) + 'detail')
  child.emit('close', 1)
  for (const result of await calls) {
    expect(result.status).toBe('rejected')
    if (result.status === 'rejected') {
      expect(result.reason.message).toContain('detail')
      expect(result.reason.message).not.toContain('discard')
    }
  }
  expect(client.state).toBe('failed')
  await expect(client.start()).rejects.toThrow('failed')
})

test('invalid frames and stdio errors fail pending calls and kill the child', async () => {
  for (const kind of ['json', 'shape', 'stream']) {
    const { client, child, ready } = fixture()
    await ready()
    const call = client.call('a')
    if (kind === 'stream') child.stdin.emit('error', new Error('broken pipe'))
    else child.stdout.write(kind === 'json' ? '{\n' : line({ id: 2 }))
    await expect(call).rejects.toThrow()
    expect(client.state).toBe('failed')
    expect(child.killed).toBe(true)
  }
})

test('coalesced watch frames reach an installed watch and process loss settles the survivor', async () => {
  const { client, child, sent, ready } = fixture()
  await ready()
  const seen: string[] = []
  client.onNotification(n => {
    if (n.method === 'run.closed') seen.push(`${n.params.watch_id}:${n.params.reason}`)
  })
  const watch = client.runWatch({ run_id: 'r' }).then(w => seen.push(w.watch_id))
  child.stdout.write(line({ id: sent[1].id, result: { watch_id: 'one', snapshot: {} } }) +
    line({ method: 'run.closed', params: { watch_id: 'one', reason: 'terminal' } }))
  await watch
  const other = client.runWatch({ run_id: 'r2' })
  child.stdout.write(line({ id: sent[2].id, result: { watch_id: 'two', snapshot: {} } }))
  await other
  child.emit('close', 1)
  await Promise.resolve()
  expect(seen).toEqual(['one', 'one:terminal', 'two:bridge_disconnected'])
})

test('close kills a child that never acknowledges shutdown', async () => {
  const { client, child, ready } = fixture(10)
  await ready()
  await client.close()
  expect(child.killed).toBe(true)
  expect(client.state).toBe('failed')
})
