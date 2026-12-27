import { describe, it, expect } from 'bun:test'
import { execSync } from 'node:child_process'
import { mkdtempSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { basename, join } from 'node:path'
import {
  createLazyMessagingHost,
  createMessagingHost,
  createMessagingRuntime,
  deliverFrame,
  HOST_RUN_ID,
  publishBoundName,
  startInboundLoop,
  type BoundConversation,
  type BrokerFrame,
  type MessagingClient,
  type MessagingRuntime,
} from './messaging.js'
import { createChildMessageProvider, runTail, type MessageProvider, type PendingAsk } from '@dougbots/avenor-core'
import type { ParentAgent, UserMessageLike } from './types.js'

function fakeClient() {
  const calls: string[] = []
  const client = {
    async messagePreflight() {
      calls.push('preflight')
      return { protocol: 1, generation: 'gen-1' }
    },
    async messagePeers() {
      calls.push('peers')
      return { generation: 'gen-1', peers: [{ run_id: 'run-1', label: 'one' }] }
    },
    async messageBind(request: { session_id: string }) {
      calls.push(`bind:${request.session_id}`)
      return {
        run_id: 'bound-1',
        broker_url: 'http://127.0.0.1:1',
        run_token: 'tok',
        generation: 'gen-1',
        created: true,
      }
    },
  } as unknown as MessagingClient
  return { client, calls }
}

describe('messaging host', () => {
  it('bootstraps the broker generation and answers as the supervisor', async () => {
    const { client, calls } = fakeClient()
    const host = await createMessagingHost({ client, supervisorId: 'in-process' })

    expect(host.hostRunId).toBe(HOST_RUN_ID)
    expect(HOST_RUN_ID).toBe('supervisor')
    expect(calls).toEqual(['preflight'])
  })

  it('lists peers through the control client', async () => {
    const { client } = fakeClient()
    const host = await createMessagingHost({ client, supervisorId: 'in-process' })

    const result = await host.peers({ action: 'list' })
    expect(JSON.stringify(result)).toContain('run-1')
  })

  it('refuses an unknown action through the shared router', async () => {
    const { client } = fakeClient()
    const host = await createMessagingHost({ client, supervisorId: 'in-process' })

    await expect(host.message({ action: 'bogus' })).rejects.toThrow()
  })

  it('replies with no ask-claim pair installed (no receive loop is wired)', async () => {
    let replyAsker = 'unset'
    const client = {
      async messagePreflight() {
        return { protocol: 1, generation: 'gen-1' }
      },
      async messageReply(params: { to_run_id: string }) {
        replyAsker = params.to_run_id
        return { outcome: 'replied' }
      },
    } as unknown as MessagingClient
    const host = await createMessagingHost({ client, supervisorId: 'in-process' })

    const result = (await host.message({ action: 'reply', reply_to: 'm-1', message: 'done' })) as {
      outcome?: string
    }
    // No claims map exists to consult, so the reply routes with no asker and
    // still lands through the router's reply contract.
    expect(result.outcome).toBe('replied')
    expect(replyAsker).toBe('')
  })
})

describe('lazy messaging host', () => {
  function lazyFactory(client: MessagingClient) {
    return async () => ({ client, supervisorId: 'in-process' })
  }

  it('retries a failed first build and caches only successes', async () => {
    const { client } = fakeClient()
    let resolutions = 0
    const getHost = createLazyMessagingHost(async () => {
      resolutions += 1
      if (resolutions === 1) throw new Error('transient preflight failure')
      return { client, supervisorId: 'in-process' }
    })

    await expect(getHost()).rejects.toThrow('transient preflight failure')
    const host = await getHost()
    expect(host.hostRunId).toBe(HOST_RUN_ID)
    // Same client, so later calls reuse the built host.
    expect(await getHost()).toBe(host)
    expect(resolutions).toBe(3)
  })

  it('rebuilds the host when the supervisor client changes', async () => {
    const first = fakeClient()
    const second = fakeClient()
    let current = first
    const getHost = createLazyMessagingHost(async () => ({
      client: current.client,
      supervisorId: 'in-process',
    }))

    const before = await getHost()
    current = second
    const after = await getHost()
    expect(after).not.toBe(before)
    expect(await getHost()).toBe(after)
    expect(first.calls).toEqual(['preflight'])
    expect(second.calls).toEqual(['preflight'])
  })

  it('retries once after a generation mismatch and re-preflights', async () => {
    let preflights = 0
    let peerCalls = 0
    const client = {
      async messagePreflight() {
        preflights += 1
        return { protocol: 1, generation: `gen-${preflights}` }
      },
      async messagePeers() {
        peerCalls += 1
        if (peerCalls === 1) throw new Error('messaging: generation mismatch')
        return {
          generation: 'gen-2',
          peers: [{ run_id: 'run-1', label: 'one', status: 'running' }],
        }
      },
    } as unknown as MessagingClient
    const getHost = createLazyMessagingHost(lazyFactory(client))

    const result = await (await getHost()).peers({ action: 'list' })
    expect(JSON.stringify(result)).toContain('run-1')
    expect(preflights).toBe(2)
    expect(peerCalls).toBe(2)
  })

  it('does not retry a generation mismatch more than once', async () => {
    let preflights = 0
    const client = {
      async messagePreflight() {
        preflights += 1
        return { protocol: 1, generation: `gen-${preflights}` }
      },
      async messagePeers() {
        throw new Error('messaging: generation mismatch')
      },
    } as unknown as MessagingClient
    const getHost = createLazyMessagingHost(lazyFactory(client))

    await expect((await getHost()).peers({ action: 'list' })).rejects.toThrow('generation mismatch')
    expect(preflights).toBe(2)
  })
})
describe('poll generation', () => {
  it('scopes ask claims to the live poll generation, so a rebuild orphans stale claims', async () => {
    let generation = 1
    const pendingAsks = new Map()
    let replyCalls = 0
    const client = {
      async messagePreflight() {
        return { protocol: 1, generation: 'gen-1' }
      },
      async messageReply() {
        replyCalls += 1
        // The supervisor restarts mid-reply on the second call.
        if (replyCalls === 2) generation = 2
        throw new Error('reply refused')
      },
    } as unknown as MessagingClient
    const host = await createMessagingHost({
      client,
      supervisorId: 'in-process',
      pendingAsks,
      pollGeneration: () => generation,
    })

    // Same generation at claim and restore: the failed reply restores the
    // ask for a retry.
    pendingAsks.set('m-1', { from_run_id: 'run-1', message_id: 'm-1' })
    await expect(
      host.message({ action: 'reply', reply_to: 'm-1', message: 'done' }),
    ).rejects.toThrow('reply refused')
    expect(pendingAsks.has('m-1')).toBe(true)

    // The generation advances between the claim and the restore (a restart
    // mid-reply): the stale claim no longer satisfies the restore, so an ask
    // from the dead supervisor cannot resurrect.
    pendingAsks.set('m-2', { from_run_id: 'run-1', message_id: 'm-2' })
    await expect(
      host.message({ action: 'reply', reply_to: 'm-2', message: 'done' }),
    ).rejects.toThrow('reply refused')
    expect(pendingAsks.has('m-2')).toBe(false)
  })

  it('advances the poll generation on every host build, including rebuilds', async () => {
    let preflights = 0
    let peerCalls = 0
    const client = {
      async messagePreflight() {
        preflights += 1
        return { protocol: 1, generation: `gen-${preflights}` }
      },
      async messagePeers() {
        peerCalls += 1
        if (peerCalls === 1) throw new Error('messaging: generation mismatch')
        return { generation: 'gen-2', peers: [] }
      },
    } as unknown as MessagingClient
    let generation = 0
    const builds: number[] = []
    const getHost = createLazyMessagingHost(
      async () => ({ client, supervisorId: 'in-process' }),
      undefined,
      {
        onBuild: () => {
          generation += 1
          builds.push(generation)
        },
        pollGeneration: () => generation,
      },
    )

    await (await getHost()).peers({ action: 'list' })
    // Initial build plus the mismatch rebuild each advanced the generation.
    expect(builds).toEqual([1, 2])
    expect(generation).toBe(2)
  })
})

/** Sample `read` until it holds steady across two checks a beat apart. */
async function settle(read: () => number): Promise<number> {
  const deadline = Date.now() + 2000
  let value = read()
  while (Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 15))
    if (read() === value) return value
    value = read()
  }
  return value
}

function frame(): BrokerFrame {
  return {
    type: 'agent_message',
    id: 'msg-1',
    from_run_id: 'rt_1',
    sender: 'run-public-1',
    payload: { id: 'msg-1', message: 'hello', expects_reply: false },
  }
}

function fakeParent(status: 'idle' | 'running') {
  const injected: UserMessageLike[] = []
  const followed: UserMessageLike[] = []
  const parent: ParentAgent = {
    status,
    inject: (message) => injected.push(message),
    followup: (message) => followed.push(message),
  }
  return { parent, injected, followed }
}

/** A provider that records the calls the router makes; only what a test calls. */
function recordingProvider(calls: string[]): MessageProvider {
  const provider = {
    surface: () => 'dsh',
    role: () => 'agent',
    caller: () => ({ kind: 'owner', runId: 'bound-1' }),
    async peers() {
      calls.push('peers')
      return { peers: [] }
    },
    async resolve(ref: string) {
      return { runId: ref, label: ref, match: 'unique' }
    },
    async tell() {
      calls.push('tell')
      return { outcome: 'sent' }
    },
    async ask() {
      calls.push('ask')
      return { outcome: 'sent' }
    },
    async reply() {
      calls.push('reply')
      return { outcome: 'replied' }
    },
    async withdraw() {
      calls.push('withdraw')
      return { outcome: 'withdrawn' }
    },
    async rename() {
      return { outcome: 'renamed' }
    },
    async last() {
      return { outcome: 'listed' }
    },
  } as unknown as MessageProvider
  return provider
}

function bound(sessionId: string): BoundConversation {
  return { sessionId, runId: 'bound-1', brokerUrl: 'http://127.0.0.1:1', token: 'tok' }
}

describe('messaging runtime', () => {
  it('waits for peer answers even when the caller requests return_if_busy', async () => {
    const provider = recordingProvider([])
    provider.state = async () => ({ live: true, resumable: false, status: 'running' })
    let early: boolean | undefined
    provider.ask = async (_target, _message, _timeout, _signal, _publicId, returnIfBusy) => {
      early = returnIfBusy
      return { outcome: 'replied', reply: 'yes' }
    }
    const runtime = createMessagingRuntime({ bind: async id => bound(id), boundProvider: () => provider })
    const result = await runtime.message({ action: 'ask', target: 'peer', message: 'ready?', return_if_busy: true }, 'sess-1')
    expect(result).toMatchObject({ outcome: 'replied', reply: 'yes' })
    expect(early).toBeUndefined()
  })

  it('binds one session once and reuses the run id', async () => {
    let binds = 0
    const runtime = createMessagingRuntime({
      bind: async (sessionId) => {
        binds += 1
        return bound(sessionId)
      },
      publishName: async () => 'test-label',
      poll: async () => [],
    })
    const first = await runtime.bind('sess-1', { dir: '/repo' })
    const again = await runtime.bind('sess-1')
    expect(binds).toBe(1)
    expect(first.runId).toBe('bound-1')
    expect(again.runId).toBe('bound-1')
  })

  it('publishes the bound run name once, from the bind seed', async () => {
    const published: string[] = []
    let binds = 0
    const runtime = createMessagingRuntime({
      bind: async (sessionId) => {
        binds += 1
        return bound(sessionId)
      },
      publishName: async (bound, dir) => {
        published.push(`${bound.runId}:${dir}`)
        return 'dsh-avenor'
      },
      poll: async () => [],
    })
    await runtime.bind('sess-1', { dir: '/repo' })
    await runtime.bind('sess-1', { dir: '/repo' })
    expect(binds).toBe(1)
    expect(published).toEqual(['bound-1:/repo'])
  })

  it('marks the session named only after a successful publish and retries a failed one', async () => {
    const published: string[] = []
    let attempts = 0
    let resolveSecond!: (label: string) => void
    const runtime = createMessagingRuntime({
      bind: async (sessionId) => bound(sessionId),
      publishName: (value, dir) => {
        attempts += 1
        if (attempts === 1) return Promise.reject(new Error('broker down'))
        published.push(`${value.runId}:${dir}`)
        return new Promise<string>((resolve) => {
          resolveSecond = resolve
        })
      },
      poll: async () => [],
    })
    // The first publish fails: the session stays unnamed and a later
    // delegation retries instead of being skipped.
    await runtime.bind('sess-1', { dir: '/repo' })
    expect(published).toEqual([])
    // The second bind joins the failed publish's tail, sees the session
    // unnamed, and starts a fresh publish.
    await runtime.bind('sess-1', { dir: '/repo' })
    expect(published).toEqual(['bound-1:/repo'])
    // Settling the retry marks the session named, so no republish follows.
    resolveSecond('dsh-avenor')
    await runtime.bind('sess-1', { dir: '/repo' })
    expect(published).toEqual(['bound-1:/repo'])
  })

  it('shares one in-flight publish between binds that arrive while it is unresolved', async () => {
    const published: string[] = []
    let calls = 0
    let release!: (label: string) => void
    const gate = new Promise<string>((resolve) => {
      release = resolve
    })
    const runtime = createMessagingRuntime({
      bind: async (sessionId) => bound(sessionId),
      publishName: (value, dir) => {
        calls += 1
        published.push(`${value.runId}:${dir}`)
        return gate
      },
      poll: async () => [],
    })
    await runtime.bind('sess-1', { dir: '/repo' })
    // The second bind lands while the first publish is still pending: it must
    // join the in-flight publish rather than start a duplicate.
    const second = runtime.bind('sess-1', { dir: '/repo' })
    await Promise.resolve()
    expect(calls).toBe(1)
    expect(published).toEqual(['bound-1:/repo'])
    release('dsh-avenor')
    await second
    expect(calls).toBe(1)
  })

  it('routes a message call as the calling session run', async () => {
    const calls: string[] = []
    const runtime = createMessagingRuntime({
      bind: async (sessionId) => bound(sessionId),
      boundProvider: () => recordingProvider(calls),
      poll: async () => [],
    })
    const result = (await runtime.peers({ action: 'list' }, 'sess-1')) as { peers: unknown[] }
    expect(calls).toEqual(['peers'])
    expect(result.peers).toEqual([])
  })

  it('falls back to the lazily built host without a session', async () => {
    const calls: string[] = []
    const runtime = createMessagingRuntime({
      host: async () => ({
        hostRunId: 'supervisor',
        async message() {
          calls.push('message')
          return { outcome: 'sent' }
        },
        async peers() {
          calls.push('peers')
          return { outcome: 'listed' }
        },
      }),      poll: async () => [],
    })
    await runtime.peers({ action: 'list' })
    expect(calls).toEqual(['peers'])
  })

  it('keys deliveries by run id and forgets on demand', () => {
    const runtime = createMessagingRuntime({ poll: async () => [] })
    const { parent } = fakeParent('running')
    runtime.remember('run-1', parent)
    expect(runtime.parentFor('run-1')).toBe(parent)
    runtime.forget('run-1')
    expect(runtime.parentFor('run-1')).toBeUndefined()
  })

  it('delivers to the broker-stamped sender, not a spoofed payload sender', () => {
    const runtime = createMessagingRuntime({ poll: async () => [] })
    const brokerTarget = fakeParent('running')
    const spoofedTarget = fakeParent('running')
    runtime.remember('rt_1', brokerTarget.parent)
    runtime.remember('rt_victim', spoofedTarget.parent)
    const delivered = deliverFrame(runtime, {
      ...frame(),
      payload: { id: 'msg-1', message: 'hello', expects_reply: false, from_run_id: 'rt_victim' },
    })
    expect(delivered).toBe(true)
    expect(brokerTarget.injected).toHaveLength(1)
    expect(spoofedTarget.injected).toHaveLength(0)
    expect(spoofedTarget.followed).toHaveLength(0)
  })

  it('recovers from a transient bind failure on the next call', async () => {
    let binds = 0
    const calls: string[] = []
    const runtime = createMessagingRuntime({
      bind: async (sessionId) => {
        binds += 1
        if (binds === 1) throw new Error('supervisor briefly unreachable')
        return bound(sessionId)
      },
      boundProvider: () => recordingProvider(calls),
      poll: async () => [],
    })
    await expect(runtime.bind('sess-1')).rejects.toThrow('supervisor briefly unreachable')
    const recovered = await runtime.bind('sess-1')
    expect(binds).toBe(2)
    expect(recovered.runId).toBe('bound-1')
    // A later message call for the session works through the recovered bind.
    const result = (await runtime.peers({ action: 'list' }, 'sess-1')) as { peers: unknown[] }
    expect(calls).toEqual(['peers'])
    expect(result.peers).toEqual([])
  })

  it('builds the provider from the credentials of the successful re-bind', async () => {
    const built: BoundConversation[] = []
    let binds = 0
    const runtime = createMessagingRuntime({
      bind: async (sessionId) => {
        binds += 1
        if (binds === 1) throw new Error('supervisor briefly unreachable')
        return { ...bound(sessionId), runId: 'bound-2', token: 'tok-2' }
      },
      boundProvider: (conversation) => {
        built.push(conversation)
        return recordingProvider([])
      },
      poll: async () => [],
    })
    await expect(runtime.bind('sess-1')).rejects.toThrow('supervisor briefly unreachable')
    await runtime.peers({ action: 'list' }, 'sess-1')
    expect(built).toEqual([{ sessionId: 'sess-1', runId: 'bound-2', brokerUrl: 'http://127.0.0.1:1', token: 'tok-2' }])
  })

  it('retries a failed lazy host build instead of caching the rejection', async () => {
    const { client } = fakeClient()
    let builds = 0
    const runtime = createMessagingRuntime({
      host: async () => {
        builds += 1
        if (builds === 1) throw new Error('transient host failure')
        return {
          hostRunId: HOST_RUN_ID,
          async message() {
            return { outcome: 'sent' }
          },
          async peers() {
            return { peers: [] }
          },
        }
      },
      bind: async (sessionId) => bound(sessionId),
      poll: async () => [],
    })
    await expect(runtime.peers({ action: 'list' })).rejects.toThrow('transient host failure')
    // The failed build is evicted lazily: the next host call rebuilds.
    expect(await runtime.host()).toBe(await runtime.host())
    expect(builds).toBe(2)
    const result = (await runtime.peers({ action: 'list' })) as { peers: unknown[] }
    expect(result.peers).toEqual([])
  })
})

describe('inbound delivery', () => {
  const runtime = (parent?: ParentAgent): MessagingRuntime => {
    const created = createMessagingRuntime({ poll: async () => [] })
    if (parent) created.remember('rt_1', parent)
    return created
  }

  it('injects into a running parent', () => {
    const { parent, injected, followed } = fakeParent('running')
    expect(deliverFrame(runtime(parent), frame())).toBe(true)
    expect(followed).toHaveLength(0)
    expect(injected).toHaveLength(1)
    expect((injected[0].content[0] as { text: string }).text).toContain('hello')
  })

  it('wakes an idle parent with a follow-up', () => {
    const { parent, injected, followed } = fakeParent('idle')
    expect(deliverFrame(runtime(parent), frame())).toBe(true)
    expect(injected).toHaveLength(0)
    expect(followed).toHaveLength(1)
  })

  it('drops a frame from a run this harness did not start', () => {
    expect(deliverFrame(runtime(), frame())).toBe(false)
  })

  it('drops a frame with no resolvable sender', () => {
    const { parent, injected, followed } = fakeParent('running')
    const created = runtime()
    created.remember('rt_1', parent)
    const orphan = {
      ...frame(),
      from_run_id: undefined,
      payload: { id: 'msg-1', message: 'hello', expects_reply: true },
    }
    expect(deliverFrame(created, orphan)).toBe(false)
    expect(injected).toHaveLength(0)
    expect(followed).toHaveLength(0)
  })

  it('keeps the first ask registration when a different peer repeats the id', () => {
    const pendingAsks = new Map<string, PendingAsk>()
    const created = createMessagingRuntime({ poll: async () => [], pendingAsks })
    created.registerAsk('ask-1', 'rt_legit')
    created.registerAsk('ask-1', 'rt_evil')
    expect(pendingAsks.get('ask-1')?.from_run_id).toBe('rt_legit')
    // The reply path resolves the id through this map, so the original peer
    // still receives the answer instead of the attacker.
    const provider = createChildMessageProvider({
      surface: 'dsh-child',
      runId: 'rt_legit',
      broker: { post: async () => [] } as never,
      pendingAsks,
    })
    expect(provider.claimAsk?.('ask-1')).toBe('rt_legit')
  })

  it('matches a sender registered by its public run id', () => {
    const { parent, injected } = fakeParent('running')
    const created = runtime()
    created.remember('run-public-1', parent)
    expect(deliverFrame(created, frame())).toBe(true)
    expect(injected).toHaveLength(1)
  })
})

describe('inbound loop', () => {
  it('polls the bound conversation and stops when asked', async () => {
    const { parent, injected } = fakeParent('running')
    const created = createMessagingRuntime({
      bind: async (sessionId) => bound(sessionId),
      poll: async () => [],
    })
    created.remember('rt_1', parent)
    let polls = 0
    const loop = startInboundLoop({
      sessionId: 'sess-1',
      runtime: created,
      poll: async () => {
        polls += 1
        return polls === 1 ? [frame()] : []
      },
      pollIntervalMs: 5,
    })
    const deadline = Date.now() + 2000
    while (injected.length === 0 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 5))
    }
    loop.stop()
    expect(injected).toHaveLength(1)
  })

  it('reports each failed bind and keeps retrying', async () => {
    const errors: unknown[] = []
    const created = createMessagingRuntime({
      bind: async () => {
        throw new Error('bind refused')
      },
      poll: async () => [],
    })
    const loop = startInboundLoop({
      sessionId: 'sess-1',
      runtime: created,
      poll: async () => [],
      pollIntervalMs: 1,
      onError: (error) => errors.push(error),
    })
    const deadline = Date.now() + 2000
    while (errors.length < 2 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 5))
    }
    loop.stop()
    expect(errors.length).toBeGreaterThanOrEqual(2)
  })

  it('retries a failed bind and delivers once the bind recovers', async () => {
    const { parent, injected } = fakeParent('running')
    const errors: unknown[] = []
    let binds = 0
    const created = createMessagingRuntime({
      bind: async (sessionId) => {
        binds += 1
        if (binds === 1) throw new Error('bind refused')
        return bound(sessionId)
      },
      poll: async () => [frame()],
      pollIntervalMs: 5,
    })
    created.remember('rt_1', parent)
    const loop = startInboundLoop({
      sessionId: 'sess-1',
      runtime: created,
      poll: async () => [frame()],
      pollIntervalMs: 5,
      onError: (error) => errors.push(error),
    })
    const deadline = Date.now() + 2000
    while (injected.length === 0 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 5))
    }
    loop.stop()
    expect(injected).toHaveLength(1)
    expect(binds).toBeGreaterThanOrEqual(2)
    expect(errors.length).toBeGreaterThanOrEqual(1)
  })

  it('delivers the whole polled batch even when stop lands mid-delivery', async () => {
    const { parent, injected } = fakeParent('running')
    const created = createMessagingRuntime({
      bind: async (sessionId) => bound(sessionId),
      poll: async () => [],
    })
    created.remember('rt_1', parent)
    const frames = [1, 2, 3].map((n) => ({
      ...frame(),
      id: `msg-${n}`,
      payload: { id: `msg-${n}`, message: 'hello', expects_reply: false as const },
    }))
    const loop = startInboundLoop({
      sessionId: 'sess-1',
      runtime: created,
      poll: async () => frames,
      pollIntervalMs: 5,
    })
    // Stop lands mid-batch: the first delivery stops the loop while frames 2
    // and 3 are still queued in the polled batch. They must still deliver.
    parent.inject = (message) => {
      injected.push(message)
      loop.stop()
    }
    const deadline = Date.now() + 2000
    while (injected.length < 3 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 5))
    }
    expect(injected).toHaveLength(3)
  })

  it('throttles a persistent failure stream to reports on failure 1 and 3 only', async () => {
    const errors: unknown[] = []
    const created = createMessagingRuntime({
      bind: async () => {
        throw new Error('bind refused')
      },
      poll: async () => [],
    })
    const loop = startInboundLoop({
      sessionId: 'sess-1',
      runtime: created,
      poll: async () => [],
      pollIntervalMs: 1,
      onError: (error) => errors.push(error),
    })
    const deadline = Date.now() + 2000
    while (errors.length < 2 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 5))
    }
    loop.stop()
    // Failure 1 and failure 3 reported; every later failure in the episode
    // stays quiet, so the count cannot grow past 2.
    expect(errors).toHaveLength(2)
  })

  it('resets the failure counter after a successful tick so the next failure reports again', async () => {
    const errors: unknown[] = []
    let fail = true
    let polls = 0
    let successes = 0
    const created = createMessagingRuntime({
      bind: async (sessionId) => bound(sessionId),
      poll: async () => [],
    })
    const loop = startInboundLoop({
      sessionId: 'sess-1',
      runtime: created,
      poll: async () => {
        polls += 1
        if (fail) throw new Error('poll refused')
        successes += 1
        return []
      },
      pollIntervalMs: 1,
      onError: (error) => {
        errors.push(error)
        // Stop at the third report so the second episode's later failures
        // (its own 3rd onward) cannot land before the assertion.
        if (errors.length === 3) loop.stop()
      },
    })
    let deadline = Date.now() + 2000
    while (errors.length < 2 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 5))
    }
    // A successful tick resets the gate; the next failure reports again.
    fail = false
    deadline = Date.now() + 2000
    while (successes === 0 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 5))
    }
    fail = true
    deadline = Date.now() + 2000
    while (errors.length < 3 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 5))
    }
    loop.stop()
    expect(errors).toHaveLength(3)
  })

  it('stops the inbound loop on stopInbound and restarts it on ensureInbound', async () => {
    let polls = 0
    const created = createMessagingRuntime({
      bind: async (sessionId) => bound(sessionId),
      poll: async () => {
        polls += 1
        return []
      },
      pollIntervalMs: 5,
    })
    created.ensureInbound('sess-1')
    const started = Date.now()
    while (polls === 0 && Date.now() - started < 2000) {
      await new Promise((resolve) => setTimeout(resolve, 5))
    }
    expect(polls).toBeGreaterThan(0)
    created.stopInbound('sess-1')
    const frozen = await settle(() => polls)
    expect(polls).toBe(frozen)
    created.ensureInbound('sess-1')
    const restarted = Date.now()
    while (polls <= frozen && Date.now() - restarted < 2000) {
      await new Promise((resolve) => setTimeout(resolve, 5))
    }
    created.stop()
    expect(polls).toBeGreaterThan(frozen)
  })

  it('does not poll a conversation stopped while its bind is pending', async () => {
    let polls = 0
    let release!: (b: BoundConversation) => void
    const gate = new Promise<BoundConversation>((resolve) => {
      release = resolve
    })
    const created = createMessagingRuntime({
      bind: () => gate,
      poll: async () => {
        polls += 1
        return []
      },
      pollIntervalMs: 5,
    })
    created.ensureInbound('sess-1')
    created.stopInbound('sess-1')
    release(bound('sess-1'))
    const frozen = await settle(() => polls)
    expect(frozen).toBe(0)
    created.stop()
  })
})

describe('bound name publish', () => {
  const runId = 'rt-abcdef123'
  const boundOf = (): BoundConversation => ({ sessionId: 's1', runId, brokerUrl: 'http://127.0.0.1:1', token: 'tok' })

  function recordingFetch(routes: (url: string, init: RequestInit | undefined) => { status?: number; body?: unknown }) {
    const calls: Array<{ path: string; method: string; body: Record<string, unknown> | undefined }> = []
    const impl = (async (input: unknown, init?: RequestInit) => {
      const path = String(input).replace(/^[a-z]+:\/\/[^/]+/i, '')
      const body = typeof init?.body === 'string' ? (JSON.parse(init.body) as Record<string, unknown>) : undefined
      calls.push({ path, method: init?.method ?? 'GET', body })
      const route = routes(String(input), init)
      return Response.json(route.body ?? {}, { status: route.status ?? 200 })
    }) as unknown as typeof fetch
    return { calls, impl }
  }

  function tempRepo(): { dir: string; base: string } {
    const dir = mkdtempSync(join(tmpdir(), 'dshlbl-'))
    execSync('git init -q', { cwd: dir })
    return { dir, base: basename(execSync('git rev-parse --show-toplevel', { cwd: dir }).toString().trim()) }
  }

  it('publishes the derived label as a default rename so a later rename outranks it', async () => {
    const { dir, base } = tempRepo()
    // The listing carries only the bound run itself, unnamed (its label is its
    // run id), so no label is taken.
    const { calls, impl } = recordingFetch(() => ({ body: { sessions: [{ run_id: runId, label: runId }] } }))
    const label = await publishBoundName(boundOf(), dir, impl)
    expect(label).toBe(`dsh-${base}`)
    const renames = calls.filter(call => call.path === '/rename')
    expect(renames).toHaveLength(1)
    expect(renames[0].body?.name).toBe(`dsh-${base}`)
    expect(renames[0].body?.session_id).toBe('')
    expect(renames[0].body?.default).toBe(true)
    // A derived label must not take the harness-name slot a human-chosen name owns.
    expect(calls.some(call => call.path === '/session_name')).toBe(false)
  })

  it('skips the derived rename when the listing already names the run', async () => {
    const { dir } = tempRepo()
    // A rename that landed while the reads were in flight is a person's
    // choice: it wins, and no derived rename is posted.
    const { calls, impl } = recordingFetch(() => ({ body: { sessions: [{ run_id: runId, label: 'my-name' }] } }))
    const label = await publishBoundName(boundOf(), dir, impl)
    expect(label).toBe('my-name')
    expect(calls.filter(call => call.path === '/rename')).toHaveLength(0)
  })

  it('takes the run-id tail when another peer already holds the derived label', async () => {
    const { dir, base } = tempRepo()
    const { calls, impl } = recordingFetch(() => ({ body: { sessions: [{ run_id: 'other-run', label: `dsh-${base}` }] } }))
    const label = await publishBoundName(boundOf(), dir, impl)
    expect(label).toBe(`dsh-${base}-${runTail(runId)}`)
    expect(calls.filter(call => call.path === '/rename')).toHaveLength(1)
  })

  it('takes the run-id tail when the listing arrives with a peers error', async () => {
    const { dir, base } = tempRepo()
    const { impl } = recordingFetch(() => ({
      body: { sessions: [{ run_id: 'other-run', label: `dsh-${base}` }], peers_error: 'one shard failed' },
    }))
    const label = await publishBoundName(boundOf(), dir, impl)
    expect(label).toBe(`dsh-${base}-${runTail(runId)}`)
  })

  it('takes the run-id tail when the peers listing cannot be read', async () => {
    const { dir, base } = tempRepo()
    const { calls, impl } = recordingFetch((url) =>
      url.endsWith('/sessions') ? { status: 500 } : { body: { run_id: runId, label: 'x' } },
    )
    const label = await publishBoundName(boundOf(), dir, impl)
    expect(label).toBe(`dsh-${base}-${runTail(runId)}`)
  })

})

describe('naming', () => {
  it('resolves the bind without waiting for the name publish', async () => {
    let release!: (label: string) => void
    const gate = new Promise<string>((resolve) => {
      release = resolve
    })
    let publishStarted = false
    const runtime = createMessagingRuntime({
      bind: async (sessionId) => bound(sessionId),
      publishName: () => {
        publishStarted = true
        return gate
      },
      poll: async () => [],
    })
    const boundConversation = await runtime.bind('sess-1', { dir: '/repo' })
    // The publish is in flight but unresolved: bind must not block on it.
    expect(boundConversation.runId).toBe('bound-1')
    expect(publishStarted).toBe(true)
    release('dsh-avenor')
    await gate
  })

  it('publishes when a later bind supplies the directory', async () => {
    const published: string[] = []
    const runtime = createMessagingRuntime({
      bind: async (sessionId) => bound(sessionId),
      publishName: async (value, dir) => {
        published.push(`${value.runId}:${dir}`)
        return 'dsh-avenor'
      },
      poll: async () => [],
    })
    // A tool call binds first, with no directory.
    await runtime.bind('sess-1')
    expect(published).toEqual([])
    // The delegation that follows knows the directory.
    await runtime.bind('sess-1', { dir: '/repo' })
    expect(published).toEqual(['bound-1:/repo'])
    // A second seed does not republish.
    await runtime.bind('sess-1', { dir: '/other' })
    expect(published).toEqual(['bound-1:/repo'])
  })
})
