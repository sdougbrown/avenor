import { describe, it, expect, afterEach } from 'bun:test'
import * as net from 'node:net'
import * as path from 'node:path'
import * as os from 'node:os'
import { PassThrough } from 'node:stream'
import { Client, ClosedSocketError, dial, isClosedSocketError, OwnerAuthError, RpcError, type Event } from './client.js'
import type {
  ExecutionIdentity,
  WorkflowCompleteParams,
  WorkflowGateParams,
  WorkflowHeartbeatParams,
} from './client.js'

function tempSocketPath(): string {
  const rand = Math.random().toString(36).substring(2, 10)
  return path.join(os.tmpdir(), `avenor-client-test-${rand}.sock`)
}

function startMockServer(
  socketPath: string,
  handler: (req: any, socket: net.Socket) => void,
): Promise<net.Server> {
  return new Promise((resolve) => {
    const server = net.createServer((sock) => {
      let buffer = ''
      sock.on('data', (chunk: Buffer) => {
        buffer += chunk.toString()
        const lines = buffer.split('\n')
        buffer = lines.pop() || ''
        for (const line of lines) {
          if (!line.trim()) continue
          try {
            const req = JSON.parse(line)
            handler(req, sock)
          } catch {
            // skip malformed lines
          }
        }
      })
    })
    server.listen(socketPath, () => resolve(server))
  })
}

describe('Client.status', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('returns correct snapshot', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        result: { phase: 'idle', runtimes: 0 },
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    try {
      const result = await client.status()
      expect(result).toEqual({ phase: 'idle', runtimes: 0 })
    } finally {
      client.close()
    }
  })

  it('passes runtime_id when provided', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.params).toEqual({ runtime_id: 'rt-123' })
      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        result: { phase: 'thinking' },
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    try {
      const result = await client.status('rt-123')
      expect(result).toEqual({ phase: 'thinking' })
    } finally {
      client.close()
    }
  })
})

// The lossless terminal-output endpoint still exists on the control server
// (tools/result.ts reads it via the per-run event log); the client reaches it
// through the generic RPC call.
describe('result endpoint via call', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('requests the lossless result endpoint with runtime_id and returns the full output', async () => {
    const socketPath = tempSocketPath()
    const complete = 'x'.repeat(8_000)
    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('result')
      expect(req.params).toEqual({ runtime_id: 'rt-123' })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { final_output: complete } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      expect(await client.call('result', { runtime_id: 'rt-123' })).toEqual({ final_output: complete })
    } finally {
      client.close()
    }
  })
})

describe('Client.events', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('yields test event after subscribe', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      if (req.method === 'subscribe') {
        const rpcRes = {
          jsonrpc: '2.0',
          id: req.id,
          result: { subscribed: true },
        }
        sock.write(JSON.stringify(rpcRes) + '\n')

        const notification = {
          jsonrpc: '2.0',
          method: 'event',
          params: { event: 'agent.status', phase: 'thinking' },
        }
        sock.write(JSON.stringify(notification) + '\n')
      }
    })

    const client = await dial(socketPath)
    try {
      const events: Event[] = []
      const iter = client.events()

      const ev = await iter.next()
      if (!ev.done) {
        events.push(ev.value)
      }

      client.close()

      expect(events).toHaveLength(1)
      expect(events[0].event).toBe('agent.status')
      expect(events[0].phase).toBe('thinking')
    } finally {
      client.close()
    }
  })

  it('passes typed subscribe options when provided', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      if (req.method !== 'subscribe') return
      expect(req.params).toEqual({
        runtime_id: 'rt-2',
        replay: true,
        limit: 8,
        after_seq: 4,
      })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { subscribed: true } }) + '\n')
      sock.write(
        JSON.stringify({
          jsonrpc: '2.0',
          method: 'event',
          params: { event: 'session.end', runtime_id: 'rt-2', seq: 5 },
        }) + '\n',
      )
    })

    const client = await dial(socketPath)
    try {
      const iter = client.events({
        runtime_id: 'rt-2',
        replay: true,
        limit: 8,
        after_seq: 4,
      })
      const event = await iter.next()
      expect(event.done).toBe(false)
      expect(event.value.runtime_id).toBe('rt-2')
      expect(event.value.seq).toBe(5)
    } finally {
      client.close()
    }
  })

  it('preserves an explicit replay false option', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('subscribe')
      expect(req.params).toEqual({ runtime_id: 'rt-2', replay: false })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { subscribed: true } }) + '\n')
      sock.write(JSON.stringify({ jsonrpc: '2.0', method: 'event', params: { event: 'tick' } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      const event = await client.events({ runtime_id: 'rt-2', replay: false }).next()
      expect(event.done).toBe(false)
      expect(event.value.event).toBe('tick')
    } finally {
      client.close()
    }
  })

  it('ends the iterator after surfacing a subscribe failure', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('subscribe')
      sock.write(JSON.stringify({
        jsonrpc: '2.0',
        id: req.id,
        error: { code: -32000, message: 'subscribe failed' },
      }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      const iter = client.events()
      await expect(iter.next()).rejects.toThrow('subscribe failed')
      expect(await iter.next()).toEqual({ value: undefined, done: true })
    } finally {
      client.close()
    }
  })

  it('rejects conflicting options after subscribing', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('subscribe')
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { subscribed: true } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.subscribe({ runtime_id: 'rt-1' })
      await expect(client.subscribe({ runtime_id: 'rt-2' })).rejects.toThrow(
        'client already subscribed with different options',
      )
    } finally {
      client.close()
    }
  })

  it('supports explicit subscribe before events()', async () => {
    const socketPath = tempSocketPath()
    const calls: string[] = []

    server = await startMockServer(socketPath, (req, sock) => {
      calls.push(req.method)
      if (req.method === 'subscribe') {
        expect(req.params).toBeUndefined()
        sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { subscribed: true } }) + '\n')
        sock.write(JSON.stringify({ jsonrpc: '2.0', method: 'event', params: { event: 'tick' } }) + '\n')
      }
    })

    const client = await dial(socketPath)
    try {
      await client.subscribe()
      const iter = client.events()
      const event = await iter.next()
      expect(event.done).toBe(false)
      expect(event.value.event).toBe('tick')
      expect(calls.filter((method) => method === 'subscribe')).toHaveLength(1)
    } finally {
      client.close()
    }
  })
})

describe('Client.history', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('requests history with typed params', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('history')
      expect(req.params).toEqual({ runtime_id: 'rt-hist', limit: 3, after_seq: 9 })
      sock.write(
        JSON.stringify({
          jsonrpc: '2.0',
          id: req.id,
          result: {
            runtime_id: 'rt-hist',
            latest_seq: 12,
            events: [{ event: 'agent.message_chunk', runtime_id: 'rt-hist', seq: 10 }],
          },
        }) + '\n',
      )
    })

    const client = await dial(socketPath)
    try {
      const result = await client.history({ runtime_id: 'rt-hist', limit: 3, after_seq: 9 })
      expect(result.runtime_id).toBe('rt-hist')
      expect(result.latest_seq).toBe(12)
      expect(result.events).toHaveLength(1)
      expect(result.events[0].seq).toBe(10)
    } finally {
      client.close()
    }
  })

  it('clamps history bounds before sending them', async () => {
    const socketPath = tempSocketPath()
    const expected = [
      { runtime_id: 'rt-hist', limit: 1, after_seq: 0 },
      { runtime_id: 'rt-hist', limit: 256, after_seq: 0 },
    ]

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('history')
      expect(req.params).toEqual(expected.shift())
      sock.write(JSON.stringify({
        jsonrpc: '2.0',
        id: req.id,
        result: { runtime_id: 'rt-hist', events: [] },
      }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.history({ runtime_id: 'rt-hist', limit: -10, after_seq: -5 })
      await client.history({ runtime_id: 'rt-hist', limit: 999, after_seq: -1 })
      expect(expected).toHaveLength(0)
    } finally {
      client.close()
    }
  })
})

describe('Client.list', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('returns runtime array', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('list')
      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        result: [
          { id: 'rt-1', agent: 'codex', status: 'running' },
          { id: 'rt-2', agent: 'gemini', status: 'idle' },
        ],
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    try {
      const result = await client.list()
      expect(result).toHaveLength(2)
      expect(result[0].id).toBe('rt-1')
      expect(result[1].agent).toBe('gemini')
    } finally {
      client.close()
    }
  })
})

describe('Client.spawn', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('sends params, receives result', async () => {
    const socketPath = tempSocketPath()

    let callCount = 0
    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('spawn')
      if (callCount++ === 0) {
        expect(req.params.agent).toBe('codex')
        expect(req.params.model).toBe('sonnet')
        expect(Object.hasOwn(req.params, 'agent')).toBe(true)
      } else {
        expect(req.params.agent).toBeUndefined()
        expect(req.params.model).toBe('sonnet')
        expect(Object.hasOwn(req.params, 'agent')).toBe(false)
      }

      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        result: { runtime_id: `rt-${callCount}`, status: 'spawning' },
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    try {
      const result = await client.spawn({ agent: 'codex', model: 'sonnet' })
      expect(result.runtime_id).toBe('rt-1')
      expect(result.status).toBe('spawning')

      const modelOnlyResult = await client.spawn({ model: 'sonnet' })
      expect(modelOnlyResult.runtime_id).toBe('rt-2')
      expect(modelOnlyResult.status).toBe('spawning')
    } finally {
      client.close()
    }
  })
})

describe('Client.shutdown', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('sends shutdown with mode', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('shutdown')
      expect(req.params).toEqual({ mode: 'graceful' })
      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        result: null,
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.shutdown('graceful')
    } finally {
      client.close()
    }
  })
})

describe('Client.answerPermission', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('sends answer_permission with correct params', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('answer_permission')
      expect(req.params).toEqual({
        runtime_id: 'rt-1',
        request_id: 'req-42',
        option_id: 'opt-7',
      })
      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        result: null,
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.answerPermission('rt-1', 'req-42', 'opt-7')
    } finally {
      client.close()
    }
  })
})

describe('Client.prompt', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('sends prompt with runtime_id and text', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('prompt')
      expect(req.params).toEqual({
        runtime_id: 'rt-1',
        text: 'hello',
      })
      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        result: null,
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.prompt('rt-1', 'hello')
    } finally {
      client.close()
    }
  })
})

describe('Client.prompt modes', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('sends steer, follow-up, and interrupt modes on the unified prompt method', async () => {
    const socketPath = tempSocketPath()
    const requests: Array<Record<string, unknown>> = []

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('prompt')
      requests.push(req.params as Record<string, unknown>)
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: null }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.prompt('rt-1', 'steer me', 'steer')
      await client.prompt('rt-1', 'follow me', 'follow-up')
      await client.prompt('rt-1', 'stop now', 'interrupt')
    } finally {
      client.close()
    }
    expect(requests).toEqual([
      { runtime_id: 'rt-1', text: 'steer me', mode: 'steer' },
      { runtime_id: 'rt-1', text: 'follow me' },
      { runtime_id: 'rt-1', text: 'stop now', mode: 'interrupt' },
    ])
  })
})

describe('Client.cancel', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('sends cancel with runtime_id', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('cancel')
      expect(req.params).toEqual({ runtime_id: 'rt-1' })
      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        result: null,
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.cancel('rt-1')
    } finally {
      client.close()
    }
  })

  it('sends cancel without runtime_id', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('cancel')
      expect(req.params).toBeUndefined()
      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        result: null,
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.cancel()
    } finally {
      client.close()
    }
  })
})

describe('Client.call error handling', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('marks the client closed when the peer ends the connection', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (_req, sock) => {
      sock.destroy()
    })

    const client = await dial(socketPath)
    await expect(client.status()).rejects.toThrow()
    expect(client.isClosed()).toBe(true)
    await expect(client.status()).rejects.toThrow('control socket is closed')
    client.close()
  })

  it('rejects on error response', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        error: { code: -32000, message: 'something went wrong' },
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await expect(client.status()).rejects.toThrow(
        'rpc error [-32000]: something went wrong',
      )
    } finally {
      client.close()
    }
  })
})

describe('ClosedSocketError classification', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('classifies an already-closed send refusal as closed', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (_req, sock) => {
      sock.destroy()
    })

    const client = await dial(socketPath)
    try {
      // The first call is in flight when the peer destroys the connection, so
      // it rejects through the read-close path; the second is refused because
      // the client is already closed.
      await expect(client.status()).rejects.toBeInstanceOf(ClosedSocketError)
      expect(client.isClosed()).toBe(true)
      const refusal = await client.status().catch((e) => e)
      expect(isClosedSocketError(refusal)).toBe(true)
      expect((refusal as Error).message).toBe('control socket is closed')
    } finally {
      client.close()
    }
  })

  it('classifies a pending call rejected on read close as closed', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (_req, sock) => {
      sock.destroy()
    })

    const client = await dial(socketPath)
    try {
      const failure = await client.status().catch((e) => e)
      expect(isClosedSocketError(failure)).toBe(true)
      expect((failure as Error).message).toBe('read response: connection closed')
    } finally {
      client.close()
    }
  })

  it('classifies a socket write failure as closed', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, () => {})

    const client = await dial(socketPath)
    try {
      ;(client as any).socket.write = (
        data: string,
        cb?: (err?: Error | null) => void,
      ): boolean => {
        if (cb) cb(new Error('pipe broken'))
        return false
      }

      const failure = await client.status().catch((e) => e)
      expect(isClosedSocketError(failure)).toBe(true)
      expect((failure as Error).message).toBe('write request: pipe broken')
      expect(client.isClosed()).toBe(true)
    } finally {
      client.close()
    }
  })

  it('does not classify an RPC error as closed', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      sock.write(JSON.stringify({
        jsonrpc: '2.0',
        id: req.id,
        error: { code: -32000, message: 'something went wrong' },
      }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      const failure = await client.status().catch((e) => e)
      expect(isClosedSocketError(failure)).toBe(false)
      expect(failure).toBeInstanceOf(RpcError)
    } finally {
      client.close()
    }
  })

  it('does not classify a call timeout as closed', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, () => {})

    const client = await dial(socketPath, { callTimeoutMs: 100 })
    try {
      const failure = await client.status().catch((e) => e)
      expect(isClosedSocketError(failure)).toBe(false)
      expect((failure as Error).message).toBe('read response: timeout')
    } finally {
      client.close()
    }
  })
})

describe('Client.call timeout', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('rejects with timeout when server does not respond', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (_req, _sock) => {
      // intentionally never responds
    })

    const client = await dial(socketPath, { callTimeoutMs: 100 })
    try {
      await expect(client.status()).rejects.toThrow('read response: timeout')
    } finally {
      client.close()
    }
  })
})

describe('Client.call per-call timeout override', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('arms the per-call timer at max(callTimeout, timeoutMs + 10000)', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const delays: number[] = []
    const origSetTimeout = globalThis.setTimeout
    globalThis.setTimeout = ((fn: any, ms?: number, ...args: any[]) => {
      delays.push(ms ?? 0)
      return { unref() {}, ref() {}, refresh() {}, close() {} } as any
    }) as any

    const client = await dial(socketPath, { callTimeoutMs: 100 })
    try {
      await client.call('noop', undefined, { timeoutMs: 5000 })
    } finally {
      globalThis.setTimeout = origSetTimeout
      client.close()
    }

    // 5000 + 10000 margin = 15000, which exceeds the 100ms base timeout.
    expect(delays).toContain(15000)
  })

  it('keeps the base callTimeout when no per-call override is supplied', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const delays: number[] = []
    const origSetTimeout = globalThis.setTimeout
    globalThis.setTimeout = ((fn: any, ms?: number, ...args: any[]) => {
      delays.push(ms ?? 0)
      return { unref() {}, ref() {}, refresh() {}, close() {} } as any
    }) as any

    const client = await dial(socketPath, { callTimeoutMs: 100 })
    try {
      await client.call('noop')
    } finally {
      globalThis.setTimeout = origSetTimeout
      client.close()
    }

    expect(delays).toContain(100)
    expect(delays).not.toContain(15000)
  })

  it('lets a slow response arrive within the extended per-call window', async () => {
    const socketPath = tempSocketPath()

    // The server takes 200ms to respond: past the 100ms base timeout, but
    // well inside the 5000ms + 10000ms per-call window.
    server = await startMockServer(socketPath, (req, sock) => {
      setTimeout(() => {
        sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
      }, 200)
    })

    const client = await dial(socketPath, { callTimeoutMs: 100 })
    try {
      const result = await client.call('noop', undefined, { timeoutMs: 5000 })
      expect(result).toEqual({ ok: true })
    } finally {
      client.close()
    }
  })

  it('still times out at the base timeout when no override is supplied', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      setTimeout(() => {
        sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
      }, 200)
    })

    const client = await dial(socketPath, { callTimeoutMs: 100 })
    try {
      await expect(client.call('noop')).rejects.toThrow('read response: timeout')
    } finally {
      client.close()
    }
  })

  it('clamps the timer to 2^31-1 when timeoutMs exceeds the safe range', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const delays: number[] = []
    const origSetTimeout = globalThis.setTimeout
    globalThis.setTimeout = ((fn: any, ms?: number, ...args: any[]) => {
      delays.push(ms ?? 0)
      return { unref() {}, ref() {}, refresh() {}, close() {} } as any
    }) as any

    const client = await dial(socketPath, { callTimeoutMs: 100 })
    try {
      // 2^31 - 1 - 10_000 + 1 should trigger clamping
      await client.call('noop', undefined, { timeoutMs: 2_147_483_647 - 10_000 + 1 })
    } finally {
      globalThis.setTimeout = origSetTimeout
      client.close()
    }

    // The timer must be clamped to 2^31 - 1, not 2^31 - 1 + 10_000
    expect(delays).toContain(2_147_483_647)
    expect(delays).not.toContain(2_147_483_647 + 10_000)
  })

  it('clamps the timer to 2^31-1 when timeoutMs is not finite', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const delays: number[] = []
    const origSetTimeout = globalThis.setTimeout
    globalThis.setTimeout = ((fn: any, ms?: number, ...args: any[]) => {
      delays.push(ms ?? 0)
      return { unref() {}, ref() {}, refresh() {}, close() {} } as any
    }) as any

    const client = await dial(socketPath, { callTimeoutMs: 100 })
    try {
      await client.call('noop', undefined, { timeoutMs: Infinity })
    } finally {
      globalThis.setTimeout = origSetTimeout
      client.close()
    }

    expect(delays).toContain(2_147_483_647)
  })

  it('keeps the base callTimeout when it exceeds timeoutMs + 10s', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const delays: number[] = []
    const origSetTimeout = globalThis.setTimeout
    globalThis.setTimeout = ((fn: any, ms?: number, ...args: any[]) => {
      delays.push(ms ?? 0)
      return { unref() {}, ref() {}, refresh() {}, close() {} } as any
    }) as any

    const client = await dial(socketPath, { callTimeoutMs: 30_000 })
    try {
      await client.call('noop', undefined, { timeoutMs: 1000 })
    } finally {
      globalThis.setTimeout = origSetTimeout
      client.close()
    }

    // 1000 + 10000 = 11000, but the 30000 base timeout is larger, so the
    // armed delay is the base callTimeout, not the per-call margin.
    expect(delays).toContain(30_000)
    expect(delays).not.toContain(11_000)
  })
})

describe('Client.close', () => {
  it('rejects subsequent calls after close', async () => {
    const socketPath = tempSocketPath()

    const server = await startMockServer(socketPath, (req, sock) => {
      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        result: { ok: true },
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    const result = await client.status()
    expect(result).toEqual({ ok: true })

    client.close()
    await expect(client.status()).rejects.toThrow()
    server.close()
  })
})

describe('Client.authenticateOwner', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  const ownerAuthError = (code: number, message: string, reason: string) =>
    (req: any, sock: net.Socket) => {
      sock.write(JSON.stringify({
        jsonrpc: '2.0',
        id: req.id,
        error: { code, message, data: { version: 1, reason } },
      }) + '\n')
    }

  const cases: Array<{
    name: string
    reply: (req: any, sock: net.Socket) => void
    callTimeoutMs?: number
    assert: (failure: unknown) => void
  }> = [
    {
      name: 'a rejected capability',
      reply: ownerAuthError(-32011, 'unauthenticated', 'capability-rejected'),
      assert: failure => {
        expect(failure).toBeInstanceOf(OwnerAuthError)
        expect(failure).toMatchObject({ kind: 'unauthenticated' })
        expect((failure as Error).message).toContain('capability-rejected')
      },
    },
    {
      name: 'a capability version the peer does not speak',
      reply: ownerAuthError(-32012, 'unsupported owner authentication', 'unsupported-version'),
      assert: failure => {
        expect(failure).toBeInstanceOf(OwnerAuthError)
        expect(failure).toMatchObject({ kind: 'unsupported' })
      },
    },
    {
      name: 'a peer-side authentication timeout',
      reply: ownerAuthError(-32013, 'owner authentication timed out', 'peer-timeout'),
      assert: failure => {
        expect(failure).toBeInstanceOf(OwnerAuthError)
        expect(failure).toMatchObject({ kind: 'timeout' })
      },
    },
    {
      name: 'no answer to the handshake',
      reply: () => {},
      callTimeoutMs: 100,
      assert: failure => {
        // The handshake call itself timed out, so the peer never answered the
        // capability.
        expect(failure).toBeInstanceOf(OwnerAuthError)
        expect(failure).toMatchObject({ kind: 'timeout' })
      },
    },
  ]

  for (const testCase of cases) {
    it(`classifies ${testCase.name}`, async () => {
      const socketPath = tempSocketPath()
      server = await startMockServer(socketPath, testCase.reply)
      const client = await dial(socketPath, { callTimeoutMs: testCase.callTimeoutMs })
      try {
        const failure = await client
          .authenticateOwner({ id: 'a'.repeat(32), secret: 'b'.repeat(64) })
          .catch((err: unknown) => err)
        testCase.assert(failure)
      } finally {
        client.close()
      }
    })
  }
})

describe('Client.dial failure', () => {
  it('rejects on ENOENT', async () => {
    await expect(dial('/tmp/no-such-socket-12345.sock')).rejects.toThrow(
      'dial control socket:',
    )
  })
})

describe('Client.call with multiple concurrent calls', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('routes responses to correct callers by id', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        result: { method: req.method, echo: req.params?.key },
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    try {
      const [a, b] = await Promise.all([
        client.call('alpha', { key: 'a' }),
        client.call('beta', { key: 'b' }),
      ])
      expect((a as any).method).toBe('alpha')
      expect((a as any).echo).toBe('a')
      expect((b as any).method).toBe('beta')
      expect((b as any).echo).toBe('b')
    } finally {
      client.close()
    }
  })
})

describe('Client.socket error', () => {
  it('marks the client closed and emits protocol-error on socket error', async () => {
    const socket = new PassThrough()
    let onSocketError: ((error: Error) => void) | undefined
    const socketOn = socket.on.bind(socket)
    socket.on = ((event: string | symbol, listener: (...args: any[]) => void) => {
      if (event === 'error') onSocketError = listener as (error: Error) => void
      return socketOn(event, listener)
    }) as typeof socket.on
    socket.write = ((data: string, callback?: (err?: Error | null) => void): boolean => {
      const request = JSON.parse(data)
      queueMicrotask(() => {
        socket.push(JSON.stringify({ jsonrpc: '2.0', id: request.id, result: { subscribed: true } }) + '\n')
      })
      callback?.()
      return true
    }) as typeof socket.write

    const client = new Client(socket as unknown as net.Socket)
    try {
      await client.subscribe()
      // Bun surfaces every synthetic `error` emission as a test failure, so
      // invoke the exact listener Client registers instead.
      expect(onSocketError).toBeFunction()
      onSocketError!(new Error('connection reset'))

      const result = await client.events().next()
      expect(result.done).toBe(false)
      const ev = result.value as Event
      expect(ev.event).toBe('protocol-error')
      expect(ev.message).toBe('connection reset')
      expect(client.isClosed()).toBe(true)
    } finally {
      client.close()
    }
  })
})

describe('Client.write error', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('rejects the pending call and closes the client on socket write error', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, () => {})

    const client = await dial(socketPath)
    try {
      // Override the connected client socket's write method to fail.
      ;(client as any).socket.write = (
        data: string,
        cb?: (err?: Error | null) => void,
      ): boolean => {
        if (cb) cb(new Error('pipe broken'))
        return false
      }

      await expect(client.status()).rejects.toThrow('write request: pipe broken')
      expect(client.isClosed()).toBe(true)
    } finally {
      client.close()
    }
  })
})

describe('Client.isClosed independent checks', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('returns true when the underlying socket is destroyed', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        result: { ok: true },
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.status()
      expect(client.isClosed()).toBe(false)

      ;(client as any).socket.destroy()
      expect((client as any).closed).toBe(false)
      expect(client.isClosed()).toBe(true)
      expect((client as any).socket.destroyed).toBe(true)
    } finally {
      client.close()
    }
  })

  it('returns true when the underlying socket has writableEnded', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      const rpcRes = {
        jsonrpc: '2.0',
        id: req.id,
        result: { ok: true },
      }
      sock.write(JSON.stringify(rpcRes) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.status()
      expect(client.isClosed()).toBe(false)

      ;(client as any).socket.end()
      expect((client as any).closed).toBe(false)
      expect(client.isClosed()).toBe(true)
      expect((client as any).socket.writableEnded).toBe(true)
    } finally {
      client.close()
    }
  })
})

describe('Client.event lagged', () => {
  it('emits client.lagged when queue overflows', async () => {
    const queueMax = 256
    const socketPath = tempSocketPath()

    const server = await startMockServer(socketPath, (req, sock) => {
      if (req.method === 'subscribe' || req.method === 'status') {
        sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: {} }) + '\n')
      }
    })

    const client = await dial(socketPath)
    try {
      // Register the read loop handler without starting event consumption
      await client.status()

      const rl = (client as any).rl

      // Fill queue with 256 events + overflow 1 more (dropped = 1)
      for (let i = 0; i < queueMax + 1; i++) {
        rl.emit(
          'line',
          JSON.stringify({
            jsonrpc: '2.0',
            method: 'event',
            params: { event: 'tick', n: i },
          }),
        )
      }

      // Now start the consumer
      const gen = client.events()
      const events: Event[] = []

      // Drain the 256 queued events
      for (let i = 0; i < queueMax; i++) {
        const { value, done } = await gen.next()
        if (done) break
        events.push(value as Event)
      }

      // Consumer is waiting. Emit one more event to trigger the lagged notification
      rl.emit(
        'line',
        JSON.stringify({
          jsonrpc: '2.0',
          method: 'event',
          params: { event: 'trigger' },
        }),
      )

      // Collect remaining (lagged + trigger)
      for await (const ev of gen) {
        events.push(ev)
        if (ev.event === 'trigger') break
      }

      const lagged = events.filter((e) => e.event === 'client.lagged')
      expect(lagged.length).toBeGreaterThan(0)
      expect(lagged[0].dropped_count).toBe(1)
    } finally {
      client.close()
      server.close()
    }
  })
})

describe('Client.workflow', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('sends workflow.status with workflow_id', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.status')
      expect(req.params).toEqual({ workflow_id: 'wf-1' })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { phase: 'running' } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      const result = await client.workflowStatus('wf-1')
      expect(result).toEqual({ phase: 'running' })
    } finally {
      client.close()
    }
  })

  it('sends workflow.wait with timeout_ms when provided', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.wait')
      expect(req.params).toEqual({ workflow_id: 'wf-1', timeout_ms: 300000 })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { phase: 'complete' } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      const result = await client.workflowWait('wf-1', 300000)
      expect(result).toEqual({ phase: 'complete' })
    } finally {
      client.close()
    }
  })

  it('sends workflow.wait without timeout_ms when omitted', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.wait')
      expect(req.params).toEqual({ workflow_id: 'wf-1' })
      expect(Object.hasOwn(req.params, 'timeout_ms')).toBe(false)
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { phase: 'running' } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowWait('wf-1')
    } finally {
      client.close()
    }
  })

  it('sends workflow.inspect with workflow_id', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.inspect')
      expect(req.params).toEqual({ workflow_id: 'wf-1' })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { nodes: [] } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      const result = await client.workflowInspect('wf-1')
      expect(result).toEqual({ nodes: [] })
    } finally {
      client.close()
    }
  })

  it('sends workflow.events with after_seq and limit when provided', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.events')
      expect(req.params).toEqual({ workflow_id: 'wf-1', after_seq: 7, limit: 25 })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { events: [] } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowEvents('wf-1', { afterSeq: 7, limit: 25 })
    } finally {
      client.close()
    }
  })

  it('sends workflow.events without after_seq or limit when omitted', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.events')
      expect(req.params).toEqual({ workflow_id: 'wf-1' })
      expect(Object.hasOwn(req.params, 'after_seq')).toBe(false)
      expect(Object.hasOwn(req.params, 'limit')).toBe(false)
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { events: [] } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowEvents('wf-1')
    } finally {
      client.close()
    }
  })

  it('sends workflow.command complete with the full ExecutionIdentity contract', async () => {
    const socketPath = tempSocketPath()

    const params: WorkflowCompleteParams = {
      workflow_id: 'wf-1',
      node_id: 'n-1',
      activation_id: 'act-1',
      attempt_id: 'at-1',
      lease_id: 'lease-1',
      owner_token: 'tok-1',
      outcome: 'success',
      outputs: { value: 42 },
      artifacts: [{ path: '/tmp/out.bin' }],
    }

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.command')
      expect(req.params.workflow_id).toBe('wf-1')
      expect(req.params.command.op).toBe('complete')
      expect(req.params.command).toEqual({
        op: 'complete',
        node_id: 'n-1',
        activation_id: 'act-1',
        attempt_id: 'at-1',
        lease_id: 'lease-1',
        owner_token: 'tok-1',
        outcome: 'success',
        outputs: { value: 42 },
        artifacts: [{ path: '/tmp/out.bin' }],
      })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowComplete(params)
    } finally {
      client.close()
    }
  })

  it('sends workflow.command complete without outputs or artifacts when omitted', async () => {
    const socketPath = tempSocketPath()

    const params: WorkflowCompleteParams = {
      workflow_id: 'wf-1',
      node_id: 'n-1',
      activation_id: 'act-1',
      attempt_id: 'at-1',
      lease_id: 'lease-1',
      owner_token: 'tok-1',
      outcome: 'success',
    }

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.command')
      expect(req.params.command.op).toBe('complete')
      expect(Object.hasOwn(req.params.command, 'outputs')).toBe(false)
      expect(Object.hasOwn(req.params.command, 'artifacts')).toBe(false)
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowComplete(params)
    } finally {
      client.close()
    }
  })

  it('sends workflow.command gate external_result with the forwarded fields', async () => {
    const socketPath = tempSocketPath()

    const params: WorkflowGateParams = {
      workflow_id: 'wf-1',
      node_id: 'n-1',
      gate_id: 'gate-1',
      activation_id: 'act-1',
      operation: 'external_result',
      poll_id: 'poll-1',
      source: 'http',
      result: 'ok',
      response_hash: 'sha256:abc',
      observed_at: '2024-01-01T00:00:00Z',
      evidence_ids: ['ev-1', 'ev-2'],
      subject: { kind: 'external' },
    }

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.command')
      expect(req.params.workflow_id).toBe('wf-1')
      expect(req.params.command.op).toBe('gate')
      expect(req.params.command.operation).toBe('external_result')
      expect(req.params.command).toEqual({
        op: 'gate',
        node_id: 'n-1',
        activation_id: 'act-1',
        gate_id: 'gate-1',
        operation: 'external_result',
        subject: { kind: 'external' },
        poll_id: 'poll-1',
        source: 'http',
        result: 'ok',
        response_hash: 'sha256:abc',
        observed_at: '2024-01-01T00:00:00Z',
        evidence_ids: ['ev-1', 'ev-2'],
      })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowGate(params)
    } finally {
      client.close()
    }
  })

  it('sends workflow.command gate with only required fields when optionals are omitted', async () => {
    const socketPath = tempSocketPath()

    const params: WorkflowGateParams = {
      workflow_id: 'wf-1',
      node_id: 'n-1',
      gate_id: 'gate-1',
      activation_id: 'act-1',
      operation: 'satisfy',
    }

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.command')
      expect(req.params.command.op).toBe('gate')
      expect(Object.hasOwn(req.params.command, 'actor')).toBe(false)
      expect(Object.hasOwn(req.params.command, 'reason')).toBe(false)
      expect(Object.hasOwn(req.params.command, 'poll_id')).toBe(false)
      expect(Object.hasOwn(req.params.command, 'observed_at')).toBe(false)
      expect(Object.hasOwn(req.params.command, 'evidence_ids')).toBe(false)
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowGate(params)
    } finally {
      client.close()
    }
  })

  it('sends workflow.command heartbeat with the forwarded fields', async () => {
    const socketPath = tempSocketPath()

    const params: WorkflowHeartbeatParams = {
      workflow_id: 'wf-1',
      node_id: 'n-1',
      lease_id: 'lease-1',
      owner_token: 'tok-1',
      activation_id: 'act-1',
    }

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.command')
      expect(req.params.workflow_id).toBe('wf-1')
      expect(req.params.command.op).toBe('heartbeat')
      expect(req.params.command).toEqual({
        op: 'heartbeat',
        node_id: 'n-1',
        lease_id: 'lease-1',
        owner_token: 'tok-1',
        activation_id: 'act-1',
      })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowHeartbeat(params)
    } finally {
      client.close()
    }
  })

  it('sends workflow.controller.status with the controller_id', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.controller.status')
      expect(req.params).toEqual({ controller_id: 'ctl-1' })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowControllerStatus('ctl-1')
    } finally {
      client.close()
    }
  })

  it('sends workflow.ready with limit only when supplied', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.ready')
      if (req.params.limit === undefined) {
        expect(req.params).toEqual({ controller_id: 'ctl-1' })
      } else {
        expect(req.params).toEqual({ controller_id: 'ctl-1', limit: 5 })
      }
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowReady('ctl-1')
      await client.workflowReady('ctl-1', 5)
    } finally {
      client.close()
    }
  })

  it('sends workflow.controller.list without params', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.controller.list')
      expect(req.params).toBeUndefined()
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { controllers: [] } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowControllerList()
    } finally {
      client.close()
    }
  })

  it('sends workflow.controller.create with the forwarded fields', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.controller.create')
      expect(req.params).toEqual({ controller_id: 'ctl-1', max_inflight: 3 })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowControllerCreate({ controller_id: 'ctl-1', max_inflight: 3 })
    } finally {
      client.close()
    }
  })

  it('sends workflow.controller.enable with the controller_id', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.controller.enable')
      expect(req.params).toEqual({ controller_id: 'ctl-1' })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowControllerEnable('ctl-1')
    } finally {
      client.close()
    }
  })

  it('sends workflow.controller.disable with the controller_id and reason', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('workflow.controller.disable')
      expect(req.params).toEqual({ controller_id: 'ctl-1', reason: 'maintenance' })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      await client.workflowControllerDisable('ctl-1', 'maintenance')
    } finally {
      client.close()
    }
  })

  it('exports the ExecutionIdentity contract', () => {
    const identity: ExecutionIdentity = {
      supervisor_id: 's',
      workflow_id: 'wf-1',
      node_id: 'n',
      activation_id: 'a',
      attempt_id: 'at',
      run_id: 'r',
      runtime_id: 'rt_1',
      session_id: 'ses',
    }
    expect(identity.workflow_id).toBe('wf-1')
  })
})

describe('Client.call RpcError', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('rejects with an RpcError preserving code and data', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      sock.write(
        JSON.stringify({
          jsonrpc: '2.0',
          id: req.id,
          error: { code: -32000, message: 'ask failed', data: { message_id: 'abc123' } },
        }) + '\n',
      )
    })

    const client = await dial(socketPath)
    try {
      const err = await client.status().catch((e) => e)
      expect(err).toBeInstanceOf(RpcError)
      expect(err.message).toBe('rpc error [-32000]: ask failed')
      expect(err.code).toBe(-32000)
      expect(err.data).toEqual({ message_id: 'abc123' })
    } finally {
      client.close()
    }
  })

  it('leaves data undefined when the error carries none', async () => {
    const socketPath = tempSocketPath()

    server = await startMockServer(socketPath, (req, sock) => {
      sock.write(
        JSON.stringify({
          jsonrpc: '2.0',
          id: req.id,
          error: { code: -32000, message: 'something went wrong' },
        }) + '\n',
      )
    })

    const client = await dial(socketPath)
    try {
      const err = await client.status().catch((e) => e)
      expect(err).toBeInstanceOf(RpcError)
      expect(err.message).toBe('rpc error [-32000]: something went wrong')
      expect(err.code).toBe(-32000)
      expect(err.data).toBeUndefined()
    } finally {
      client.close()
    }
  })
})

describe('Client.messageBind', () => {
  let server: net.Server

  afterEach(() => {
    server?.close()
  })

  it('binds one native conversation to its broker-owned run', async () => {
    const socketPath = tempSocketPath()
    const bound = {
      broker_url: 'http://127.0.0.1:7300',
      run_id: 'b3f2b90d-8f5e-4a6f-9a44-2f1b0d17c9ab',
      run_token: 'run-token',
      generation: 'gen_7',
      created: true,
    }

    server = await startMockServer(socketPath, (req, sock) => {
      expect(req.method).toBe('message_bind')
      expect(req.params).toEqual({ host: 'opencode', session_id: 'ses_1' })
      sock.write(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: bound }) + '\n')
    })

    const client = await dial(socketPath)
    try {
      const result = await client.messageBind({ host: 'opencode', session_id: 'ses_1' })
      expect(result).toEqual(bound)
    } finally {
      client.close()
    }
  })
})

