import { describe, expect, it, mock } from 'bun:test'
import { messageTool as realMessageTool, RpcError } from '@dougbots/avenor-core'
import { makeMessageProvider, scaleMs, startExtensionHarness, waitFor } from './test-fixtures.js'
import { CHANNEL_PEER_ERROR } from './events.js'

interface HostAsk {
  message_id: string
  from_run_id: string
  message: string
  role?: string
  expects_reply: boolean
}

/** Record every provider reply and answer it as delivered, or edge-absent when
 * the surface held no claim for the message. */
function replyingProvider(replySpy: (args: Record<string, unknown>) => Promise<unknown>) {
  return makeMessageProvider({
    reply: async (inboundAskId: string, message: string, askerRunId?: string) => {
      if (askerRunId === undefined) return { outcome: 'edge-absent', messageId: inboundAskId }
      await replySpy({ askerRunId, inboundAskId, message })
      return { outcome: 'replied', messageId: inboundAskId }
    },
  })
}

async function startHostExtension(
  brokerReceiveTool: any,
  replySpy: (args: Record<string, unknown>) => Promise<unknown> = mock(async (_args: Record<string, unknown>) => {}),
  extOptions: { pollIntervalMs?: number; peerDeliveryConfirmTimeoutMs?: number } = {},
  provider = replyingProvider(replySpy),
) {
  return startExtensionHarness({
    deps: {
      brokerReceiveTool,
      messageTool: realMessageTool,
      hostProviderFor: mock(async () => provider),
    },
    extOptions: { subAgentEnv: null, ...extOptions },
  })
}

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (error: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, reject, resolve }
}

/** Drain a queue the way the broker does: each ask is delivered to at most one poll. */
function drainOnce(asks: HostAsk[]) {
  return mock(async () => ({ asks: asks.splice(0, asks.length) }))
}

describe('host inbound ask delivery', () => {
  it('surfaces a broker ask via pi.sendMessage as a steer', async () => {
    const brokerReceiveTool = mock(async () => ({
      asks: [{ message_id: 'ask-1', from_run_id: 'rt_child', message: 'is the build green?', role: 'agent', expects_reply: true }],
    }))
    const harness = await startHostExtension(brokerReceiveTool)
    try {
      await waitFor(() => harness.sendMessage.mock.calls.length > 0)
      const [message, options] = harness.sendMessage.mock.calls[0] as [Record<string, unknown>, Record<string, string>]
      expect(String(message.content)).toContain('Ask from sub-agent')
      expect(String(message.content)).toContain('is the build green?')
      expect(String(message.content)).toContain('avenor_message({ action: "reply", reply_to: "ask-1"')
      expect(options.deliverAs).toBe('steer')
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('redelivers a drained ask whose delivery failed, ahead of newer asks', async () => {
    // The receive drains the broker queue, so host mode honors the same
    // redelivery contract as the sub-agent path: a failed delivery parks the
    // ask and the next tick retries it before anything newer, with the loss
    // reported under its own operation.
    const asks = [
      { message_id: 'ask-retry', from_run_id: 'rt_child', message: 'delivered second try', role: 'agent', expects_reply: true },
      { message_id: 'ask-next', from_run_id: 'rt_child', message: 'queued behind it', role: 'agent', expects_reply: true },
    ]
    const brokerReceiveTool = drainOnce(asks)
    const harness = await startHostExtension(brokerReceiveTool, async () => {}, { pollIntervalMs: 10 })
    try {
      harness.sendMessage.mockImplementationOnce(() => { throw new Error('session is not accepting messages') })
      await waitFor(() => harness.sendMessage.mock.calls.length >= 3, scaleMs(1500))
      const bodies = harness.sendMessage.mock.calls.map(([m]) => String((m as Record<string, unknown>).content))
      expect(bodies[0]).toContain('delivered second try')
      expect(bodies[1]).toContain('delivered second try')
      expect(bodies[2]).toContain('queued behind it')
      const deliveryErrors = harness.emitted.filter(([channel, payload]) =>
        channel === CHANNEL_PEER_ERROR && (payload as Record<string, unknown>).operation === 'deliver')
      expect(deliveryErrors).toHaveLength(1)
      // Both asks hold a reply edge once delivered: the retried ask's edge
      // exists only after its delivery succeeds.
      const retriedReply = await harness.registeredTools.avenor_message.execute('t1', { action: 'reply', reply_to: 'ask-retry', message: 'yes' })
      expect(retriedReply.details.outcome).toBe('replied')
      const nextReply = await harness.registeredTools.avenor_message.execute('t2', { action: 'reply', reply_to: 'ask-next', message: 'yes' })
      expect(nextReply.details.outcome).toBe('replied')
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('holds no reply edge for an ask whose frame never landed', async () => {
    // The frame spent its attempt budget without landing, so the session never
    // read the ask: no edge is registered to answer it, and no blocking wait is
    // woken for a question the agent cannot see. The ask behind it, which does
    // land, holds its edge as usual.
    const brokerReceiveTool = drainOnce([
      { message_id: 'ask-silent', from_run_id: 'rt_child', message: 'never landed', role: 'agent', expects_reply: true },
      { message_id: 'ask-landed', from_run_id: 'rt_child', message: 'lands first try', role: 'agent', expects_reply: true },
    ])
    const harness = await startHostExtension(brokerReceiveTool, async () => {}, {
      pollIntervalMs: 10,
      peerDeliveryConfirmTimeoutMs: 20,
    })
    try {
      // Pi accepts the send but the frame never comes back through message_end.
      harness.sendMessage.mockImplementation((message: Record<string, unknown>) => {
        if (String(message.content).includes('never landed')) return
        harness.eventHandlers['message_end']?.({ message: { role: 'custom', customType: 'avenor-peer-message', details: message.details } })
      })
      await waitFor(() => harness.sendMessage.mock.calls.some(([m]) => String((m as Record<string, unknown>).content).includes('lands first try')))
      const silent = await harness.registeredTools.avenor_message.execute('r1', {
        action: 'reply',
        reply_to: 'ask-silent',
        message: 'answer',
      })
      expect(silent.details.outcome).toBe('edge-absent')
      const landed = await harness.registeredTools.avenor_message.execute('r2', {
        action: 'reply',
        reply_to: 'ask-landed',
        message: 'answer',
      })
      expect(landed.details.outcome).toBe('replied')
      const attempts = harness.sendMessage.mock.calls
        .map(([m]) => String((m as Record<string, unknown>).content))
        .filter(text => text.includes('never landed'))
      expect(attempts).toHaveLength(3)
    } finally { await harness.eventHandlers.session_shutdown({}, {}) }
  })

  it('opens a reply edge for an ask that landed after its attempt expired', async () => {
    // The attempt timed out, then the frame reached the transcript anyway and a
    // duplicate row followed it. The session has shown the ask, so the queued
    // retry must open the reply edge without sending it again — otherwise the
    // agent answers a question the extension has no route for.
    const brokerReceiveTool = drainOnce([
      { message_id: 'ask-late', from_run_id: 'rt_child', message: 'landed late', role: 'agent', expects_reply: true },
      { message_id: 'ask-late', from_run_id: 'rt_child', message: 'landed late', role: 'agent', expects_reply: true },
      { message_id: 'ask-next', from_run_id: 'rt_child', message: 'the ask behind it', role: 'agent', expects_reply: true },
    ])
    // The poll interval leaves room to land the frame after the timeout and
    // before the queue's retry, which is the window this contract covers.
    const harness = await startHostExtension(brokerReceiveTool, async () => {}, {
      pollIntervalMs: 300,
      peerDeliveryConfirmTimeoutMs: 20,
    })
    let lateFrame: Record<string, unknown> | undefined
    try {
      harness.sendMessage.mockImplementation((message: Record<string, unknown>) => {
        if (String(message.content).includes('landed late')) {
          // The first send is accepted and never confirms; the landing only
          // shows up once the attempt has already expired.
          if (!lateFrame) { lateFrame = message; return }
          return
        }
        harness.eventHandlers['message_end']?.({ message: { role: 'custom', customType: 'avenor-peer-message', details: message.details } })
      })
      await waitFor(() => harness.sendMessage.mock.calls.some(([m]) => String((m as Record<string, unknown>).content).includes('landed late')))
      await waitFor(() => lateFrame !== undefined && harness.emitted.some(([channel, payload]) =>
        channel === CHANNEL_PEER_ERROR && (payload as Record<string, unknown>).operation === 'deliver'))
      // The landed frame arrives after the attempt gave up on it.
      harness.eventHandlers['message_end']?.({ message: { role: 'custom', customType: 'avenor-peer-message', details: lateFrame!.details } })
      // The ask behind the duplicate proves the queue passed it.
      await waitFor(() => harness.sendMessage.mock.calls.some(([m]) => String((m as Record<string, unknown>).content).includes('the ask behind it')))
      const lateReply = await harness.registeredTools.avenor_message.execute('r1', {
        action: 'reply',
        reply_to: 'ask-late',
        message: 'answer',
      })
      expect(lateReply.details.outcome).toBe('replied')
      // The duplicate opened the edge; it did not put a second frame on screen.
      const frames = harness.sendMessage.mock.calls
        .map(([m]) => String((m as Record<string, unknown>).content))
        .filter(text => text.includes('landed late'))
      expect(frames).toHaveLength(1)
    } finally { await harness.eventHandlers.session_shutdown({}, {}) }
  })

  it('delivers a tell without the reply line and without registering it', async () => {
    // A tell has no reply edge, so nothing is registered for a reply to
    // correlate against: a reply to its id reports edge-absent.
    const brokerReceiveTool = mock(async () => ({
      asks: [{ message_id: 'tell-1', from_run_id: 'rt_child', message: 'fyi only', role: 'agent', expects_reply: false }],
    }))
    const harness = await startHostExtension(brokerReceiveTool, async () => {})
    try {
      await waitFor(() => harness.sendMessage.mock.calls.length > 0)
      const [message] = harness.sendMessage.mock.calls[0] as [Record<string, unknown>]
      expect(String(message.content)).toContain('Message from peer')
      expect(String(message.content)).toContain('fyi only')
      expect(String(message.content)).not.toContain('reply_to')
      const result = await harness.registeredTools.avenor_message.execute('t1', {
        action: 'reply',
        reply_to: 'tell-1',
        message: 'unsolicited answer',
      })
      expect(result.details.outcome).toBe('edge-absent')
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('binds the generation the first receive reports', async () => {
    const brokerReceiveTool = mock(async (args: { generation?: string, timeout_ms?: number }) => ({
      asks: [],
      generation: args.generation ?? 'gen-1',
    }))
    const harness = await startHostExtension(brokerReceiveTool)
    try {
      await waitFor(() => brokerReceiveTool.mock.calls.length >= 2)
      expect(brokerReceiveTool.mock.calls[0][0]).toEqual({ timeout_ms: 5 })
      expect(brokerReceiveTool.mock.calls[1][0]).toEqual({ generation: 'gen-1', timeout_ms: 5 })
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('rebinds once after a generation mismatch', async () => {
    const seen: string[] = []
    let unbound = 0
    const brokerReceiveTool = mock(async (args: { generation?: string }) => {
      seen.push(args.generation ?? '')
      if (args.generation === 'gen-1') {
        throw new RpcError(-32000, 'messaging: generation mismatch', {
          code: 'generation-mismatch',
          outcome: 'not-sent',
          wire_code: 'generation-mismatch',
        })
      }
      const generation = args.generation ?? (unbound++ === 0 ? 'gen-1' : 'gen-2')
      return { asks: [], generation }
    })
    const harness = await startHostExtension(brokerReceiveTool)
    try {
      await waitFor(() => seen.includes('gen-2'))
      expect(seen.slice(0, 4)).toEqual(['', 'gen-1', '', 'gen-2'])
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('recovers a transient broker receive failure on the next poll', async () => {
    const brokerReceiveTool = mock(async () => {
      if (brokerReceiveTool.mock.calls.length === 1) throw new Error('broker down')
      return {
        asks: [{ message_id: 'ask-recover', from_run_id: 'rt_child', message: 'recover me', role: 'agent', expects_reply: true }],
      }
    })
    const harness = await startHostExtension(brokerReceiveTool)
    try {
      // The bounded budget keeps the test's timing discrimination — the
      // recovery must happen on the next poll, not after a slow retry chain —
      // while scaling under CI for runner load.
      await waitFor(() => harness.sendMessage.mock.calls.length > 0, scaleMs(500))
      expect(brokerReceiveTool.mock.calls.length).toBeGreaterThanOrEqual(2)
      const [message, options] = harness.sendMessage.mock.calls[0] as [Record<string, unknown>, Record<string, string>]
      expect(String(message.content)).toContain('Ask from sub-agent')
      expect(String(message.content)).toContain('recover me')
      expect(options.deliverAs).toBe('steer')
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('answers the polled ask it is addressed to', async () => {
    const brokerReceiveTool = drainOnce([
      { message_id: 'f-old', from_run_id: 'rt_child', message: 'old question', role: 'agent', expects_reply: true },
      { message_id: '0-new', from_run_id: 'rt_child', message: 'need a decision', role: 'agent', expects_reply: true },
    ])
    const replySpy = mock(async (_args: Record<string, unknown>) => {})
    const harness = await startHostExtension(brokerReceiveTool, replySpy)
    try {
      await waitFor(() => harness.sendMessage.mock.calls.length === 2)
      const result = await harness.registeredTools.avenor_message.execute('t1', {
        action: 'reply',
        reply_to: '0-new',
        message: 'go ahead',
      })
      expect(result.details.outcome).toBe('replied')
      expect(replySpy.mock.calls[0][0]).toMatchObject({
        askerRunId: 'rt_child',
        inboundAskId: '0-new',
        message: 'go ahead',
      })
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('answers a shared ask at most once under concurrent replies', async () => {
    const brokerReceiveTool = drainOnce([
      { message_id: 'ask-host-c', from_run_id: 'rt_child', message: 'race me', role: 'agent', expects_reply: true },
    ])
    const replySpy = mock(async (_args: Record<string, unknown>) => {})
    const harness = await startHostExtension(brokerReceiveTool, replySpy)
    try {
      await waitFor(() => harness.sendMessage.mock.calls.length === 1)
      const [first, second] = await Promise.all([
        harness.registeredTools.avenor_message.execute('t1', { action: 'reply', reply_to: 'ask-host-c', message: 'A' }),
        harness.registeredTools.avenor_message.execute('t2', { action: 'reply', reply_to: 'ask-host-c', message: 'B' }),
      ])
      const outcomes = [first, second].map(result => result.details.outcome).sort()
      expect(outcomes).toEqual(['edge-absent', 'replied'])
      expect(replySpy).toHaveBeenCalledTimes(1)
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('keeps the pending ask retryable when the host broker send fails', async () => {
    const brokerReceiveTool = drainOnce([
      { message_id: 'ask-host-r', from_run_id: 'rt_child', message: 'retry me', role: 'agent', expects_reply: true },
    ])
    const replySpy = mock(async (_args: Record<string, unknown>): Promise<void> => {
      throw new Error('broker down')
    })
    const harness = await startHostExtension(brokerReceiveTool, replySpy)
    try {
      await waitFor(() => harness.sendMessage.mock.calls.length === 1)
      await expect(
        harness.registeredTools.avenor_message.execute('t1', { action: 'reply', reply_to: 'ask-host-r', message: 'first try' }),
      ).rejects.toThrow('broker down')
      replySpy.mockImplementation(async () => {})
      const result = await harness.registeredTools.avenor_message.execute('t2', {
        action: 'reply',
        reply_to: 'ask-host-r',
        message: 'retry',
      })
      expect(result.details.outcome).toBe('replied')
      expect(replySpy).toHaveBeenCalledTimes(2)
      expect(replySpy.mock.calls[1][0]).toMatchObject({
        askerRunId: 'rt_child',
        inboundAskId: 'ask-host-r',
        message: 'retry',
      })
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('reports edge-absent for a reply to a message this surface never received', async () => {
    const replySpy = mock(async (_args: Record<string, unknown>) => {})
    const provider = makeMessageProvider({
      reply: async (inboundAskId: string, message: string, askerRunId?: string) => {
        await replySpy({ askerRunId, inboundAskId, message })
        return { outcome: 'edge-absent', messageId: inboundAskId }
      },
    })
    const harness = await startHostExtension(mock(async () => ({ asks: [] })), replySpy, {}, provider)
    try {
      const result = await harness.registeredTools.avenor_message.execute('t1', {
        action: 'reply',
        reply_to: 'ask-host-i',
        message: 'host answer',
      })
      expect(result.details.outcome).toBe('edge-absent')
      expect(replySpy).toHaveBeenCalledTimes(1)
      expect(replySpy.mock.calls[0][0]).toMatchObject({ askerRunId: undefined, inboundAskId: 'ask-host-i' })
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('does not resurrect a claimed ask when its failed send outlives the session', async () => {
    const brokerReceiveTool = drainOnce([
      { message_id: 'ask-old', from_run_id: 'rt_child', message: 'old session ask', role: 'agent', expects_reply: true },
    ])
    const send = deferred<{ outcome: string }>()
    const replySpy = mock(() => send.promise)
    const harness = await startHostExtension(brokerReceiveTool, replySpy, { pollIntervalMs: 10 })
    try {
      await waitFor(() => harness.sendMessage.mock.calls.length === 1)
      const inflight = harness.registeredTools.avenor_message.execute('t1', {
        action: 'reply',
        reply_to: 'ask-old',
        message: 'late answer',
      })
      await waitFor(() => replySpy.mock.calls.length === 1)
      await harness.eventHandlers.session_shutdown({}, {})
      send.reject(new Error('session gone'))
      await expect(inflight).rejects.toThrow('session gone')

      const afterRestart = await harness.registeredTools.avenor_message.execute('t2', {
        action: 'reply',
        reply_to: 'ask-old',
        message: 'retry',
      })
      expect(afterRestart.details.outcome).toBe('edge-absent')
      expect(replySpy).toHaveBeenCalledTimes(1)
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('keeps a claimed ask restorable when another supervisor is disposed', async () => {
    const brokerReceiveTool = drainOnce([
      { message_id: 'ask-kept', from_run_id: 'rt_child', message: 'keep my claim', role: 'agent', expects_reply: true },
    ])
    const send = deferred<{ outcome: string }>()
    let sends = 0
    const replySpy = mock((_args: Record<string, unknown>) => {
      sends++
      return sends === 1 ? send.promise : Promise.resolve({ outcome: 'replied' })
    })
    // hostProviderFor serves a provider per supervisor, so each key has its own claim map.
    const harness = await startExtensionHarness({
      deps: {
        brokerReceiveTool,
        messageTool: realMessageTool,
        hostProviderFor: mock(async (supervisorId: string | undefined) => makeMessageProvider({
          reply: async (inboundAskId: string, message: string, askerRunId: string) => {
            await replySpy({ supervisorId, askerRunId, inboundAskId, message })
            return { outcome: 'replied', messageId: inboundAskId }
          },
        })),
      },
      extOptions: { subAgentEnv: null, pollIntervalMs: 10 },
    })
    try {
      await waitFor(() => harness.sendMessage.mock.calls.length === 1)
      const inflight = harness.registeredTools.avenor_message.execute('t1', {
        action: 'reply',
        reply_to: 'ask-kept',
        message: 'first try',
      })
      await waitFor(() => replySpy.mock.calls.length === 1)
      await harness.registeredTools.avenor_shutdown.execute('t2', { supervisor_id: 'sup-b' })
      send.reject(new Error('send failed'))
      await expect(inflight).rejects.toThrow('send failed')

      const retried = await harness.registeredTools.avenor_message.execute('t3', {
        action: 'reply',
        reply_to: 'ask-kept',
        message: 'retry',
      })
      expect(retried.details.outcome).toBe('replied')
      expect(replySpy).toHaveBeenCalledTimes(2)
      expect(replySpy.mock.calls[1][0]).toMatchObject({
        askerRunId: 'rt_child',
        inboundAskId: 'ask-kept',
        message: 'retry',
      })
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('keeps pending asks and polling owned by each extension instance', async () => {
    const asksA = [{ message_id: 'ask-a', from_run_id: 'rt_a', message: 'for A', role: 'agent', expects_reply: true }]
    const asksB = [{ message_id: 'ask-b', from_run_id: 'rt_b', message: 'for B', role: 'agent', expects_reply: true }]
    const replyA = mock(async (_args: Record<string, unknown>) => {})
    const replyB = mock(async (_args: Record<string, unknown>) => {})
    const a = await startHostExtension(drainOnce(asksA), replyA, { pollIntervalMs: 10 })
    const b = await startHostExtension(drainOnce(asksB), replyB, { pollIntervalMs: 10 })
    try {
      await waitFor(() => a.sendMessage.mock.calls.length === 1)
      await waitFor(() => b.sendMessage.mock.calls.length === 1)
      await a.registeredTools.avenor_message.execute('t1', { action: 'reply', reply_to: 'ask-a', message: 'answer A' })
      expect(replyA.mock.calls[0][0]).toMatchObject({ askerRunId: 'rt_a', inboundAskId: 'ask-a' })
      expect(replyB).not.toHaveBeenCalled()
    } finally {
      await a.eventHandlers.session_shutdown({}, {})
      await b.eventHandlers.session_shutdown({}, {})
    }
  })
})

describe('pushed lifecycle notices', () => {
  function spawnDeps(overrides: Record<string, any> = {}) {
    return {
      spawnTool: mock(async () => ({ run_id: 'r1', label: 'worker', runtime_id: 'rt1', supervisor_id: '/tmp/avenor.sock' })),
      statusTool: mock(async (args: { runId?: string } = {}) => {
        if (!args.runId) return { runs: [], count: 0 }
        return { run_id: 'r1', label: 'worker', status: 'done', runtime_id: 'rt1', final_output: 'all green' }
      }),
      ...overrides,
    }
  }

  it('renders a pushed done notice for a tracked run instead of a peer frame', async () => {
    // The notice carries the production stamp — the child's runtime id, not
    // its run id — so the tracked-run lookup must resolve through the runtime
    // id. Whichever path (push or poll) delivers first leaves the mark the
    // other reads, so exactly one rendered notice is the invariant either way.
    const asks: HostAsk[] = [{
      message_id: 'life-1',
      from_run_id: 'rt1',
      message: '[avenor lifecycle: done] run "worker" (r1) (stop_reason=end_turn)\nOutput: all green',
      expects_reply: false,
    }]
    const brokerReceiveTool = drainOnce(asks)
    const harness = await startExtensionHarness({
      deps: { brokerReceiveTool, messageTool: realMessageTool, hostProviderFor: mock(async () => makeMessageProvider()), ...spawnDeps() },
      extOptions: { subAgentEnv: null, pollIntervalMs: 10 },
    })
    try {
      await harness.registeredTools.avenor_spawn.execute('t1', { agent: 'explore', label: 'worker' }, undefined, undefined, harness.ctx)
      await waitFor(() => harness.sendUserMessage.mock.calls.length > 0)

      // The push is re-rendered, never shown as a peer frame: the model reads
      // this host's own completion text, not the server's generic notice.
      const text = String(harness.sendUserMessage.mock.calls[0][0])
      expect(text).toContain('finished with status')
      expect(text).toContain('all green')
      expect(text).not.toContain('[avenor lifecycle:')
      await waitFor(() => harness.emitted.some(([channel]) => channel === 'avenor:run:terminal'))
      expect(harness.sendUserMessage.mock.calls.length).toBe(1)
      expect(harness.sendMessage.mock.calls.length).toBe(0)
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('skips a pushed notice the polling tick already delivered', async () => {
    const asks: HostAsk[] = []
    const brokerReceiveTool = drainOnce(asks)
    const harness = await startExtensionHarness({
      deps: { brokerReceiveTool, messageTool: realMessageTool, hostProviderFor: mock(async () => makeMessageProvider()), ...spawnDeps() },
      extOptions: { subAgentEnv: null, pollIntervalMs: 10 },
    })
    try {
      await harness.registeredTools.avenor_spawn.execute('t1', { agent: 'explore', label: 'worker' }, undefined, undefined, harness.ctx)
      // The polling tick sees the terminal run first and delivers its notice.
      await waitFor(() => harness.sendUserMessage.mock.calls.length > 0)
      // Only then does the queued lifecycle notice drain; the mark the tick's
      // notice left makes the push skip it instead of double-delivering.
      asks.push({
        message_id: 'life-2',
        from_run_id: 'rt1',
        // The wording an older supervisor wrote still parses.
        message: '[avenor lifecycle: done] run "worker" (r1)\nOutput preview: all green\nCall result with run_id "r1" for the full output.',
        expects_reply: false,
      })
      await waitFor(() => harness.emitted.some(([channel]) => channel === 'avenor:run:terminal'))
      expect(harness.sendUserMessage.mock.calls.length).toBe(1)
      expect(harness.sendMessage.mock.calls.length).toBe(0)
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('drops a done notice a blocking result already reported', async () => {
    const asks: HostAsk[] = []
    const brokerReceiveTool = drainOnce(asks)
    const resultTool = mock(async () => ({ run_id: 'r1', label: 'worker', status: 'done', ready: true, output: 'all green' }))
    const harness = await startExtensionHarness({
      deps: {
        brokerReceiveTool,
        messageTool: realMessageTool,
        hostProviderFor: mock(async () => makeMessageProvider()),
        ...spawnDeps(),
        resultTool,
      },
      extOptions: { subAgentEnv: null, pollIntervalMs: 10 },
    })
    try {
      await harness.registeredTools.avenor_spawn.execute('t1', { agent: 'explore', label: 'worker' }, undefined, undefined, harness.ctx)
      // The result retrieves the completed run without blocking and reports
      // the transition itself; the run leaves tracking. A queued done notice
      // would otherwise fall through to a raw frame after that.
      await harness.registeredTools.avenor_result.execute(
        't2', { run_id: 'worker', wait: false }, undefined, undefined, harness.ctx,
      )
      asks.push({
        message_id: 'life-3',
        from_run_id: 'rt1',
        message: '[avenor lifecycle: done] run "worker" (r1) (stop_reason=end_turn)\nOutput: all green',
        expects_reply: false,
      })
      // The next ask-poll tick drains the queue; the tombstone drops the
      // notice instead of rendering or forwarding it.
      await waitFor(() => harness.emitted.some(([channel]) => channel === 'avenor:run:terminal') || asks.length === 0, scaleMs(200))
      expect(harness.sendUserMessage.mock.calls.length).toBe(0)
      expect(harness.sendMessage.mock.calls.length).toBe(0)
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('defers a pushed notice while a blocking call owns the run', async () => {
    // The blocking avenor_result owns delivery while it waits: a done notice
    // drained mid-wait stays queued, and after the wait renders the completion
    // inline the tombstone drops it, never delivering it twice.
    const asks: HostAsk[] = []
    const brokerReceiveTool = drainOnce(asks)
    let done = false
    const statusTool = mock(async (args: { runId?: string } = {}) => {
      if (!args.runId) return { runs: [], count: 0 }
      return done
        ? { run_id: 'r1', label: 'worker', status: 'done', runtime_id: 'rt1', final_output: 'all green' }
        : { run_id: 'r1', label: 'worker', status: 'running', runtime_id: 'rt1' }
    })
    const resultTool = mock(async () => {
      // Flipping mid-call models the run finishing while the result call is
      // blocked on it.
      done = true
      return { run_id: 'r1', label: 'worker', status: 'done', ready: true, output: 'all green' }
    })
    const harness = await startExtensionHarness({
      deps: {
        brokerReceiveTool,
        messageTool: realMessageTool,
        hostProviderFor: mock(async () => makeMessageProvider()),
        ...spawnDeps({ statusTool }),
        resultTool,
      },
      extOptions: { subAgentEnv: null, pollIntervalMs: 10 },
    })
    try {
      await harness.registeredTools.avenor_spawn.execute('t1', { agent: 'explore', label: 'worker' }, undefined, undefined, harness.ctx)
      asks.push({
        message_id: 'life-4',
        from_run_id: 'rt1',
        message: '[avenor lifecycle: done] run "worker" (r1) (stop_reason=end_turn)\nOutput: first line\nsecond line',
        expects_reply: false,
      })
      const result = await harness.registeredTools.avenor_result.execute(
        't2', { run_id: 'worker' }, undefined, undefined, harness.ctx,
      )
      expect(String((result.content as Array<{ type: string; text: string }>)[0].text)).toContain('all green')
      await waitFor(() => harness.emitted.some(([channel]) => channel === 'avenor:run:terminal'))
      expect(harness.sendUserMessage.mock.calls.length).toBe(0)
      expect(harness.sendMessage.mock.calls.length).toBe(0)
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('reports parent_warning on a spawn whose target supervisor cannot reach the peer', async () => {
    const harness = await startExtensionHarness({
      deps: { messageTool: realMessageTool, hostProviderFor: mock(async () => makeMessageProvider()), ...spawnDeps() },
      extOptions: { subAgentEnv: null },
    })
    try {
      const result = await harness.registeredTools.avenor_spawn.execute(
        't1',
        { agent: 'explore', label: 'worker', supervisor_id: '/tmp/avenor-other.sock' },
        undefined,
        undefined,
        harness.ctx,
      )
      const text = String((result.content as Array<{ type: string; text: string }>)[0].text)
      expect(text).toContain('Dispatched "worker"')
      expect(text).toContain('Lifecycle pushes are disabled for this run')
      expect((result.details as Record<string, unknown>).parent_warning).toBeDefined()
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('dispatches without blocking when wait is omitted', async () => {
    const harness = await startExtensionHarness({
      deps: { messageTool: realMessageTool, hostProviderFor: mock(async () => makeMessageProvider()), ...spawnDeps() },
      extOptions: { subAgentEnv: null },
    })
    try {
      const result = await harness.registeredTools.avenor_spawn.execute(
        't1',
        { agent: 'explore', label: 'worker' },
        undefined,
        undefined,
        harness.ctx,
      )
      const text = String((result.content as Array<{ type: string; text: string }>)[0].text)
      // The schema default is wait=false: the tool returns the dispatch result
      // at once instead of blocking on the run's first stopping point.
      expect(text).toContain('Dispatched "worker"')
      expect(text).toContain('delivered to this session automatically')
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })
})

describe('pushed lifecycle notice bodies', () => {
  function spawnDeps(overrides: Record<string, any> = {}) {
    return {
      spawnTool: mock(async () => ({ run_id: 'r1', label: 'worker', runtime_id: 'rt1', supervisor_id: '/tmp/avenor.sock' })),
      ...overrides,
    }
  }

  it("renders a pushed notice's result body instead of the polled preview", async () => {
    // The status poll runs before the ask poll drains the notice and reads the
    // run as still going — the lag a poll can have behind a notice — so the
    // push path is the one that builds this completion.
    const resultLines = Array.from({ length: 40 }, (_, index) => `step ${index}: ${'x'.repeat(40)}`)
    const asks: HostAsk[] = [{
      message_id: 'life-body',
      from_run_id: 'rt1',
      message: `[avenor lifecycle: done] run "worker" (r1) (stop_reason=end_turn)\nOutput: ${resultLines.join('\n')}`,
      expects_reply: false,
    }]
    let reads = 0
    const statusTool = mock(async (args: { runId?: string } = {}) => {
      if (!args.runId) return { runs: [], count: 0 }
      reads += 1
      return reads === 1
        ? { run_id: 'r1', label: 'worker', status: 'running', runtime_id: 'rt1' }
        : { run_id: 'r1', label: 'worker', status: 'done', runtime_id: 'rt1', final_output: 'all green' }
    })
    const harness = await startExtensionHarness({
      deps: {
        brokerReceiveTool: drainOnce(asks),
        messageTool: realMessageTool,
        hostProviderFor: mock(async () => makeMessageProvider()),
        ...spawnDeps({ statusTool }),
      },
      extOptions: { subAgentEnv: null, pollIntervalMs: 10 },
    })
    try {
      await harness.registeredTools.avenor_spawn.execute('t1', { agent: 'explore', label: 'worker' }, undefined, undefined, harness.ctx)
      await waitFor(() => harness.sendUserMessage.mock.calls.length > 0)
      const text = String(harness.sendUserMessage.mock.calls[0][0])
      expect(text).toContain(resultLines[resultLines.length - 1])
      expect(text).not.toContain('all green')
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })

  it('upgrades a completion the polling tick built from the preview when the done notice arrives later', async () => {
    // The tick can reach the terminal run before its queued notice drains: a
    // busy session leaves the tick holding a completion it built from the
    // bounded preview, and the push carrying the whole result arrives after.
    // What the session reads when that held completion goes out must be the
    // result the notice carries.
    const resultLines = Array.from({ length: 40 }, (_, index) => `step ${index}: ${'x'.repeat(40)}`)
    const asks: HostAsk[] = []
    const receive = drainOnce(asks)
    const statusTool = mock(async (args: { runId?: string } = {}) => {
      if (!args.runId) return { runs: [], count: 0 }
      return { run_id: 'r1', label: 'worker', status: 'done', runtime_id: 'rt1', final_output: 'all green' }
    })
    const harness = await startExtensionHarness({
      deps: {
        brokerReceiveTool: receive,
        messageTool: realMessageTool,
        hostProviderFor: mock(async () => makeMessageProvider()),
        ...spawnDeps({ statusTool }),
      },
      extOptions: { subAgentEnv: null, pollIntervalMs: 10 },
      // A session with its own turn in flight: the tick holds a completion
      // instead of sending it.
      isIdle: () => false,
    })
    try {
      await harness.registeredTools.avenor_spawn.execute('t1', { agent: 'explore', label: 'worker' }, undefined, undefined, harness.ctx)
      await waitFor(() => harness.emitted.some(([channel]) => channel === 'avenor:run:terminal'))
      expect(harness.sendUserMessage.mock.calls.length).toBe(0)

      asks.push({
        message_id: 'life-upgrade',
        from_run_id: 'rt1',
        message: `[avenor lifecycle: done] run "worker" (r1) (stop_reason=end_turn)\nOutput: ${resultLines.join('\n')}`,
        expects_reply: false,
      })
      await waitFor(() => asks.length === 0)
      // The ask poll finishes one delivery before it receives again, so its
      // next call is the push's own completion.
      const drainingCall = receive.mock.calls.length
      await waitFor(() => receive.mock.calls.length > drainingCall)

      const settled = await harness.eventHandlers.agent_before_settle({ outcome: 'completed', entries: [] })
      const completion = (settled?.entries ?? []).find(
        (entry: { customType?: string }) => entry.customType === 'avenor-completion',
      )
      expect(String(completion?.content)).toContain(resultLines[resultLines.length - 1])
      expect(String(completion?.content)).not.toContain('all green')
      expect(harness.sendUserMessage.mock.calls.length).toBe(0)
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
    }
  })
})
