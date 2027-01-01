import { afterEach, describe, expect, it, mock } from 'bun:test'
import { CHANNEL_PEER_ERROR, CHANNEL_RUN_TERMINAL } from './events.js'
import { scaleMs, startExtensionHarness, waitFor } from './test-fixtures.js'

const openHarnesses: Array<Awaited<ReturnType<typeof startExtensionHarness>>> = []
afterEach(async () => {
  for (const harness of openHarnesses.splice(0)) {
    await harness.eventHandlers.session_shutdown({}, {})
  }
})

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (error: unknown) => void
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej })
  return { promise, resolve, reject }
}

describe('Pi inbound ask notifications', () => {
  it('surfaces an inbound ask notification via pi.sendMessage as a steer', async () => {
    const h = await startExtensionHarness()
    openHarnesses.push(h)
    h.fake.inboundAsk({
      session_id: 'pi',
      from_run_id: 'rt_child',
      message_id: 'ask-1',
      message: 'is the build green?',
      expects_reply: true,
      answerable: true,
    })
    await waitFor(() => h.sendMessage.mock.calls.length > 0)
    const [message, options] = h.sendMessage.mock.calls[0] as [Record<string, unknown>, Record<string, string>]
    expect(String(message.content)).toContain('Ask from sub-agent')
    expect(String(message.content)).toContain('is the build green?')
    expect(String(message.content)).toContain('avenor_message({ action: "reply", reply_to: "ask-1"')
    expect(options.deliverAs).toBe('steer')
  })

  it('redelivers a failed frame ahead of newer asks and reports the loss once', async () => {
    const h = await startExtensionHarness({ extOptions: { pollIntervalMs: 5 } })
    openHarnesses.push(h)
    h.sendMessage.mockImplementationOnce(() => { throw new Error('session is not accepting messages') })
    h.fake.inboundAsk({ session_id: 'pi', from_run_id: 'rt_child', message_id: 'ask-retry', message: 'delivered second try', expects_reply: true })
    h.fake.inboundAsk({ session_id: 'pi', from_run_id: 'rt_child', message_id: 'ask-next', message: 'queued behind it', expects_reply: true })
    await waitFor(() => h.sendMessage.mock.calls.length >= 3, scaleMs(1500))
    const bodies = h.sendMessage.mock.calls.map(([m]) => String((m as Record<string, unknown>).content))
    expect(bodies[0]).toContain('delivered second try')
    expect(bodies[1]).toContain('delivered second try')
    expect(bodies[2]).toContain('queued behind it')
    const deliveryErrors = h.emitted.filter(([channel, payload]) =>
      channel === CHANNEL_PEER_ERROR && (payload as Record<string, unknown>).operation === 'deliver')
    expect(deliveryErrors).toHaveLength(1)
  })

  it('retries an unconfirmed frame three times, reports its id, and moves on to the next ask', async () => {
    const h = await startExtensionHarness({
      extOptions: { pollIntervalMs: 10, peerDeliveryConfirmTimeoutMs: 20 },
    })
    openHarnesses.push(h)
    h.sendMessage.mockImplementation((message: Record<string, unknown>) => {
      if (String(message.content).includes('never landed')) return
      h.eventHandlers['message_end']?.({
        message: { role: 'custom', customType: 'avenor-peer-message', details: message.details },
      })
    })
    h.fake.inboundAsk({ session_id: 'pi', from_run_id: 'rt_child', message_id: 'ask-silent', message: 'never landed', expects_reply: true })
    h.fake.inboundAsk({ session_id: 'pi', from_run_id: 'rt_child', message_id: 'ask-landed', message: 'lands first try', expects_reply: true })
    await waitFor(() => h.sendMessage.mock.calls.some(([m]) => String((m as Record<string, unknown>).content).includes('lands first try')))
    const attempts = h.sendMessage.mock.calls
      .map(([m]) => String((m as Record<string, unknown>).content))
      .filter(text => text.includes('never landed'))
    expect(attempts).toHaveLength(3)
    const loss = h.emitted.find(([channel, payload]) =>
      channel === CHANNEL_PEER_ERROR && (payload as Record<string, unknown>).operation === 'deliver')
    expect(String((loss?.[1] as Record<string, unknown>)?.error)).toContain('ask-silent')
  })

  it('settles a frame that lands after its attempt expired and does not send it twice', async () => {
    const h = await startExtensionHarness({
      extOptions: { pollIntervalMs: 300, peerDeliveryConfirmTimeoutMs: 20 },
    })
    openHarnesses.push(h)
    let lateFrame: Record<string, unknown> | undefined
    h.sendMessage.mockImplementation((message: Record<string, unknown>) => {
      if (String(message.content).includes('landed late')) {
        if (!lateFrame) { lateFrame = message; return }
        return
      }
      h.eventHandlers['message_end']?.({
        message: { role: 'custom', customType: 'avenor-peer-message', details: message.details },
      })
    })
    h.fake.inboundAsk({ session_id: 'pi', from_run_id: 'rt_child', message_id: 'ask-late', message: 'landed late', expects_reply: true })
    await waitFor(() => h.sendMessage.mock.calls.some(([m]) => String((m as Record<string, unknown>).content).includes('landed late')))
    await waitFor(() => h.emitted.some(([channel, payload]) =>
      channel === CHANNEL_PEER_ERROR && (payload as Record<string, unknown>).operation === 'deliver'))
    // The late landing settles the frame in the transcript.
    h.eventHandlers['message_end']?.({
      message: { role: 'custom', customType: 'avenor-peer-message', details: lateFrame!.details },
    })
    h.fake.inboundAsk({ session_id: 'pi', from_run_id: 'rt_child', message_id: 'ask-behind', message: 'the ask behind it', expects_reply: true })
    await waitFor(() => h.sendMessage.mock.calls.some(([m]) => String((m as Record<string, unknown>).content).includes('the ask behind it')))
    const lateFrames = h.sendMessage.mock.calls
      .map(([m]) => String((m as Record<string, unknown>).content))
      .filter(text => text.includes('landed late'))
    expect(lateFrames).toHaveLength(1)
  })

  it('surfaces a duplicate frame id once and moves on to the next frame', async () => {
    const h = await startExtensionHarness()
    openHarnesses.push(h)
    h.fake.inboundAsk({ session_id: 'pi', from_run_id: 'rt_child', message_id: 'dup-1', message: 'say it once', expects_reply: false })
    h.fake.inboundAsk({ session_id: 'pi', from_run_id: 'rt_child', message_id: 'dup-1', message: 'say it once', expects_reply: false })
    h.fake.inboundAsk({ session_id: 'pi', from_run_id: 'rt_child', message_id: 'behind', message: 'the frame behind it', expects_reply: false })
    await waitFor(() => h.sendMessage.mock.calls.some(([m]) => String((m as Record<string, unknown>).content).includes('the frame behind it')))
    const bodies = h.sendMessage.mock.calls.map(([m]) => String((m as Record<string, unknown>).content))
    expect(bodies.filter(text => text.includes('say it once'))).toHaveLength(1)
    expect(bodies).toHaveLength(2)
  })

  it('reports an unaddressed frame loss instead of vanishing', async () => {
    const h = await startExtensionHarness({
      extOptions: { pollIntervalMs: 10, peerDeliveryConfirmTimeoutMs: 20 },
    })
    openHarnesses.push(h)
    h.sendMessage.mockImplementation(() => {})
    h.fake.inboundAsk({ session_id: 'pi', from_run_id: 'rt_child', message_id: '', message: 'no id at all', expects_reply: false })
    await waitFor(() => h.emitted.some(([channel, payload]) =>
      channel === CHANNEL_PEER_ERROR && (payload as Record<string, unknown>).operation === 'deliver'))
    const loss = h.emitted.find(([channel, payload]) =>
      channel === CHANNEL_PEER_ERROR && (payload as Record<string, unknown>).operation === 'deliver')
    expect(String((loss?.[1] as Record<string, unknown>)?.error)).toContain('an unaddressed frame')
    expect(h.sendMessage.mock.calls).toHaveLength(1)
  })
})

describe('Pi pushed lifecycle notices', () => {
  function spawnAndStatus(overrides: {
    statusTool?: any
    resultTool?: any
    spawnTool?: any
  } = {}) {
    const calls = { status: 0 }
    const done = { value: false }
    const statusTool = overrides.statusTool ?? mock(async (args: { runId?: string } = {}) => {
      if (!args.runId) return { runs: [], count: 0 }
      calls.status++
      return done.value
        ? { run_id: 'r1', label: 'worker', status: 'done', runtime_id: 'rt1', final_output: 'all green' }
        : { run_id: 'r1', label: 'worker', status: 'running', runtime_id: 'rt1' }
    })
    const spawnTool = overrides.spawnTool ?? mock(async () => ({
      run_id: 'r1', label: 'worker', runtime_id: 'rt1', supervisor_id: '/tmp/avenor.sock',
    }))
    return { statusTool, spawnTool, resultTool: overrides.resultTool, calls, done }
  }

  it('renders a pushed done notice for a tracked run instead of a peer frame', async () => {
    const { statusTool, spawnTool, done } = spawnAndStatus()
    const h = await startExtensionHarness({ deps: { spawnTool, statusTool }, extOptions: { pollIntervalMs: 10 } })
    openHarnesses.push(h)
    await h.registeredTools.avenor_spawn.execute('t1', { agent: 'explore', label: 'worker' }, undefined, undefined, h.ctx)
    await waitFor(() => h.state.toolCalls.some(call => call.tool === 'status'))
    done.value = true
    h.fake.lifecycleNotice({
      session_id: 'pi',
      message_id: 'life-1',
      notice: { status: 'done', child_id: 'r1', body: 'Output: all green' },
      raw_text: '[avenor lifecycle: done] run "worker" (r1)\nOutput: all green',
    })
    await waitFor(() => h.sendUserMessage.mock.calls.length > 0)
    const text = String(h.sendUserMessage.mock.calls[0][0])
    expect(text).toContain('finished with status')
    expect(text).toContain('all green')
    expect(text).not.toContain('[avenor lifecycle:')
    expect(h.sendMessage.mock.calls.length).toBe(0)
  })

  it('upgrades a completion built from the preview when the done notice arrives later', async () => {
    const resultLines = Array.from({ length: 40 }, (_, index) => `step ${index}: ${'x'.repeat(40)}`)
    const done = { value: false }
    const statusTool = mock(async (args: { runId?: string } = {}) => {
      if (!args.runId) return { runs: [], count: 0 }
      return done.value
        ? { run_id: 'r1', label: 'worker', status: 'done', runtime_id: 'rt1', final_output: 'all green' }
        : { run_id: 'r1', label: 'worker', status: 'running', runtime_id: 'rt1' }
    })
    const spawnTool = mock(async () => ({ run_id: 'r1', label: 'worker', runtime_id: 'rt1', supervisor_id: '/tmp/sock' }))
    const h = await startExtensionHarness({
      deps: { spawnTool, statusTool },
      extOptions: { pollIntervalMs: 1000 },
      isIdle: () => false,
    })
    openHarnesses.push(h)
    await h.registeredTools.avenor_spawn.execute('t1', { agent: 'explore', label: 'worker' }, undefined, undefined, h.ctx)
    done.value = true
    h.fake.lifecycleNotice({
      session_id: 'pi',
      message_id: 'life-upgrade',
      notice: { status: 'done', child_id: 'r1', body: `Output: ${resultLines.join('\n')}` },
      raw_text: `[avenor lifecycle: done] run "worker" (r1)\nOutput: ${resultLines.join('\n')}`,
    })
    await waitFor(() => h.emitted.some(([channel]) => channel === CHANNEL_RUN_TERMINAL))
    const settled = await h.eventHandlers.agent_before_settle({ outcome: 'completed', entries: [] })
    const completion = (settled?.entries ?? []).find(
      (entry: { customType?: string }) => entry.customType === 'avenor-completion',
    )
    expect(String(completion?.content)).toContain(resultLines[resultLines.length - 1])
    expect(String(completion?.content)).not.toContain('all green')
  })

  it('drops a done notice already reported by a blocking result', async () => {
    const { statusTool, spawnTool } = spawnAndStatus()
    const resultTool = mock(async () => ({ run_id: 'r1', label: 'worker', status: 'done', ready: true, output: 'all green' }))
    const h = await startExtensionHarness({ deps: { spawnTool, statusTool, resultTool }, extOptions: { pollIntervalMs: 10 } })
    openHarnesses.push(h)
    await h.registeredTools.avenor_spawn.execute('t1', { agent: 'explore', label: 'worker' }, undefined, undefined, h.ctx)
    await h.registeredTools.avenor_result.execute('t2', { run_id: 'worker', wait: false }, undefined, undefined, h.ctx)
    h.fake.lifecycleNotice({
      session_id: 'pi',
      message_id: 'life-3',
      notice: { status: 'done', child_id: 'r1', body: 'Output: all green' },
    })
    await new Promise(resolve => setTimeout(resolve, 20))
    expect(h.sendMessage.mock.calls.length).toBe(0)
    expect(h.sendUserMessage.mock.calls.length).toBe(0)
  })

  it('respects parent_route and parent_warning from the Go spawn result', async () => {
    const spawnTool = mock(async () => ({
      run_id: 'r1', label: 'worker', runtime_id: 'rt1', supervisor_id: '/tmp/other.sock',
      parent_route: false, parent_warning: 'Lifecycle pushes are disabled for this run.',
    }))
    const h = await startExtensionHarness({ deps: { spawnTool } })
    openHarnesses.push(h)
    const result = await h.registeredTools.avenor_spawn.execute(
      't1', { agent: 'explore', label: 'worker', supervisor_id: '/tmp/other.sock' },
      undefined, undefined, h.ctx,
    )
    const text = String((result.content as Array<{ text: string }>)[0].text)
    expect(text).toContain('Dispatched "worker"')
    expect(text).toContain('Lifecycle pushes are disabled for this run.')
    expect((result.details as Record<string, unknown>).parent_warning).toBe('Lifecycle pushes are disabled for this run.')

    const okSpawn = mock(async () => ({
      run_id: 'r2', label: 'worker2', runtime_id: 'rt2', supervisor_id: '/tmp/sock', parent_route: true,
    }))
    const h2 = await startExtensionHarness({ deps: { spawnTool: okSpawn } })
    openHarnesses.push(h2)
    const ok = await h2.registeredTools.avenor_spawn.execute(
      't2', { agent: 'explore', label: 'worker2' }, undefined, undefined, h2.ctx,
    )
    expect((ok.details as Record<string, unknown>).parent_warning).toBeUndefined()
  })
})
