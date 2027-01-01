import { describe, expect, test } from 'bun:test'
import {
  CHANNEL_LAST_TURN_ERROR,
  CHANNEL_PEER_ERROR,
  CHANNEL_RUN_TERMINAL,
} from './events.js'
import { fakeBridge } from './fake-bridge.js'
import { scaleMs, startExtensionHarness, waitFor } from './test-fixtures.js'

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (error: unknown) => void
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej })
  return { promise, resolve, reject }
}

describe('Pi host bridge lifecycle', () => {
  test('publishes idle, running and idle activity across a whole agent loop and skips retry end', async () => {
    const h = await startExtensionHarness({ cwd: '/work/repo' })
    try {
      await waitFor(() => h.state.activityCalls.length >= 1)
      await h.eventHandlers.before_agent_start({}, h.ctx)
      await h.eventHandlers.agent_end({ willRetry: true }, h.ctx)
      await h.eventHandlers.agent_end({}, h.ctx)
      await waitFor(() => h.state.activityCalls.length >= 3)
      expect(h.state.activityCalls.map(call => call.status)).toEqual(['idle', 'running', 'idle'])
      expect(h.state.activityCalls.every(call => call.session_id === 'pi' && call.dir === '/work/repo')).toBe(true)
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('leaves an activity unclaimed on ok:false and retries it until accepted', async () => {
    const h = await startExtensionHarness({ cwd: '/work/repo', extOptions: { pollIntervalMs: 5 } })
    try {
      await waitFor(() => h.state.activityCalls.length >= 1)
      h.state.activityCalls.length = 0
      let attempts = 0
      h.fake.setActivity(async () => {
        attempts++
        return attempts === 1 ? { ok: false, error: 'temporarily unavailable' } : { ok: true }
      })
      await h.eventHandlers.before_agent_start({}, h.ctx)
      await waitFor(() => h.state.activityCalls.some(call => call.status === 'running'))
      await waitFor(() => attempts >= 2)
      expect(h.state.activityCalls.filter(call => call.status === 'running').length).toBeGreaterThanOrEqual(2)
      const peerErrors = h.emitted.filter(([channel]) => channel === CHANNEL_PEER_ERROR)
      expect(peerErrors.at(-1)?.[1]).toMatchObject({ operation: 'activity', terminal: false })
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('publishes bounded turns with stop reason and truncation, including empty and error turns', async () => {
    const h = await startExtensionHarness()
    try {
      await h.eventHandlers.turn_end({ message: { role: 'assistant', content: 'the answer', stopReason: 'stop' } })
      await h.eventHandlers.turn_end({ message: { role: 'assistant', content: [], stopReason: 'aborted' } })
      await h.eventHandlers.turn_end({ message: { role: 'assistant', content: 'x'.repeat(5000), stopReason: 'stop' } })
      await h.eventHandlers.turn_end({ message: { content: 'failed turn', stopReason: 'error' } })
      expect(h.state.lastTurnCalls.map(call => ({
        sequence: call.sequence,
        stop_reason: call.stop_reason,
        truncated: call.truncated,
        length: call.final_output.length,
      }))).toEqual([
        { sequence: 1, stop_reason: 'end_turn', truncated: false, length: 10 },
        { sequence: 2, stop_reason: 'cancelled', truncated: false, length: 0 },
        { sequence: 3, stop_reason: 'end_turn', truncated: true, length: 4096 },
        { sequence: 4, stop_reason: 'error', truncated: false, length: 11 },
      ])
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('coalesces queued turns and keeps a failed turn pending for retry', async () => {
    const h = await startExtensionHarness({ extOptions: { pollIntervalMs: 5 } })
    try {
      const first = deferred<{ ok: boolean }>()
      let attempts = 0
      h.fake.setLastTurn(async params => {
        attempts++
        if (attempts === 1) return first.promise
        if (attempts === 2) return { ok: false, error: 'connection reset' }
        return { ok: true }
      })
      const firstTurn = h.eventHandlers.turn_end({ message: { content: 'older', stopReason: 'stop' } })
      await waitFor(() => attempts === 1)
      const secondTurn = h.eventHandlers.turn_end({ message: { content: 'newer', stopReason: 'stop' } })
      first.resolve({ ok: true })
      await Promise.all([firstTurn, secondTurn])
      await waitFor(() => h.state.lastTurnCalls.some(call => call.final_output === 'newer' && attempts >= 3))
      const newestCalls = h.state.lastTurnCalls.filter(call => call.final_output === 'newer')
      expect(newestCalls.length).toBeGreaterThanOrEqual(2)
      expect(newestCalls.at(-1)?.sequence).toBe(2)
      // Once accepted, the pending turn is claimed and not sent again.
      const count = h.state.lastTurnCalls.length
      await new Promise(resolve => setTimeout(resolve, 20))
      expect(h.state.lastTurnCalls.length).toBe(count)
      expect(h.emitted.some(([channel]) => channel === CHANNEL_LAST_TURN_ERROR)).toBe(true)
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('dedups last-turn failure notices per episode and recovers after success', async () => {
    const h = await startExtensionHarness({ extOptions: { pollIntervalMs: 5 } })
    try {
      h.fake.setLastTurn(async () => { throw new Error('broker down') })
      await h.eventHandlers.turn_end({ message: { content: 'one', stopReason: 'stop' } })
      await h.eventHandlers.turn_end({ message: { content: 'two', stopReason: 'stop' } })
      const errors = h.emitted.filter(([channel]) => channel === CHANNEL_LAST_TURN_ERROR)
      expect(errors.length).toBeGreaterThanOrEqual(2)
      expect(h.notify).toHaveBeenCalledTimes(1)
      expect(String(h.notify.mock.calls[0]?.[0])).toContain('session_last_set failed: broker down')

      h.fake.setLastTurn(async () => ({ ok: true }))
      await h.eventHandlers.turn_end({ message: { content: 'three', stopReason: 'stop' } })
      h.fake.setLastTurn(async () => { throw new Error('broker down') })
      await h.eventHandlers.turn_end({ message: { content: 'four', stopReason: 'stop' } })
      expect(h.notify).toHaveBeenCalledTimes(2)
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('does not publish host turns or activity in child mode', async () => {
    const h = await startExtensionHarness({
      extOptions: { subAgentEnv: { broker_url: 'http://127.0.0.1:1', run_id: 'rt_child', broker_token: 'tok' } },
    })
    try {
      await h.eventHandlers.before_agent_start({}, h.ctx)
      await h.eventHandlers.turn_end({ message: { content: 'child turn', stopReason: 'stop' } })
      await h.eventHandlers.agent_end({}, h.ctx)
      expect(h.state.lastTurnCalls).toHaveLength(0)
      expect(h.state.activityCalls).toHaveLength(0)
      expect(h.state.bindCalls.at(-1)).toMatchObject({ session_id: 'pi', start_inbound: true })
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })
})

describe('Pi bridge ownership on shutdown', () => {
  test('closes and unsubscribes the bridge on session_shutdown while a session rebind keeps it alive', async () => {
    const fake = fakeBridge()
    let unsubscribed = 0
    const originalOnNotification = fake.bridge.onNotification.bind(fake.bridge)
    fake.bridge.onNotification = listener => {
      const unsubscribe = originalOnNotification(listener)
      return () => {
        unsubscribed++
        unsubscribe()
      }
    }
    const h = await startExtensionHarness({ fake })
    try {
      expect(fake.state.closed).toBe(0)
      await h.eventHandlers.session_start({}, h.ctx)
      expect(fake.state.closed).toBe(0)
      expect(unsubscribed).toBe(0)
      await h.eventHandlers.session_shutdown({}, {})
      expect(unsubscribed).toBe(1)
      expect(fake.state.closed).toBe(1)
      await h.eventHandlers.session_shutdown({}, {})
      expect(fake.state.closed).toBe(1)
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })
})

describe('Pi session title generation guards', () => {
  test('re-publishes a previously refused title after a session switch', async () => {
    const fake = fakeBridge()
    let attempts = 0
    fake.setHarnessName(async () => {
      attempts++
      return attempts === 1
        ? { ok: false, refused: true, message: 'invalid name' }
        : { ok: true }
    })
    const h = await startExtensionHarness({
      fake,
      sessionManager: { getSessionId: () => 'native', getSessionName: () => 'shared-name' },
    })
    try {
      await waitFor(() => attempts === 1)
      await waitFor(() => h.emitted.some(([channel]) => channel === CHANNEL_PEER_ERROR))
      await h.eventHandlers.session_start({}, h.ctx)
      await waitFor(() => attempts === 2)
      expect(h.state.harnessNameCalls.map(call => call.title)).toEqual(['shared-name', 'shared-name'])
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('skips a title publish queued on an old session after switching sessions', async () => {
    const fake = fakeBridge()
    let calls = 0
    const first = deferred<{ ok: boolean }>()
    fake.setHarnessName(async () => {
      calls++
      return calls === 1 ? first.promise : { ok: true }
    })
    let name = 'initial'
    const h = await startExtensionHarness({
      fake,
      sessionManager: { getSessionId: () => 'native', getSessionName: () => name },
    })
    try {
      await waitFor(() => calls === 1)
      name = 'stale'
      await h.eventHandlers.before_agent_start({}, h.ctx)
      name = 'fresh'
      await h.eventHandlers.session_start({}, h.ctx)
      first.resolve({ ok: true })
      await waitFor(() => calls >= 2)
      expect(h.state.harnessNameCalls.map(call => call.title)).toEqual(['initial', 'fresh'])
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('ignores a late refused title result from an old session after switching sessions', async () => {
    const fake = fakeBridge()
    let calls = 0
    const first = deferred<{ ok: boolean; refused?: boolean; message?: string }>()
    fake.setHarnessName(async () => {
      calls++
      if (calls === 1) return first.promise
      if (calls === 2) return { ok: false, error: 'temporary' }
      return { ok: true }
    })
    const h = await startExtensionHarness({
      fake,
      sessionManager: { getSessionId: () => 'native', getSessionName: () => 'same-name' },
    })
    try {
      await waitFor(() => calls === 1)
      await h.eventHandlers.session_start({}, h.ctx)
      first.resolve({ ok: false, refused: true, message: 'invalid name' })
      await waitFor(() => calls === 2)
      await waitFor(() => h.emitted.some(([channel, payload]) =>
        channel === CHANNEL_PEER_ERROR
        && (payload as Record<string, unknown>).operation === 'session-name'))
      await h.eventHandlers.before_agent_start({}, h.ctx)
      await waitFor(() => calls === 3)
      expect(calls).toBe(3)
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })
})

describe('Pi activity generation guards', () => {
  test('publishes the new session idle activity after an old session idle publish resolves late', async () => {
    const h = await startExtensionHarness({ cwd: '/work/repo', extOptions: { pollIntervalMs: 5 } })
    try {
      await waitFor(() => h.state.activityCalls.length === 1)
      const oldIdle = deferred<{ ok: boolean }>()
      let idleCalls = 0
      h.fake.setActivity(async params => {
        if (params.status !== 'idle') return { ok: true }
        idleCalls++
        return idleCalls === 1 ? oldIdle.promise : { ok: true }
      })
      await h.eventHandlers.before_agent_start({}, h.ctx)
      await waitFor(() => h.state.activityCalls.some(call => call.status === 'running'))
      await new Promise(resolve => setTimeout(resolve, 10))
      await h.eventHandlers.agent_end({}, h.ctx)
      await waitFor(() => idleCalls === 1)
      const beforeSwitch = h.state.activityCalls.length
      await h.eventHandlers.session_start({}, h.ctx)
      oldIdle.resolve({ ok: true })
      await waitFor(() => h.state.activityCalls.length > beforeSwitch)
      const last = h.state.activityCalls.at(-1)
      expect(last).toMatchObject({ session_id: 'pi', status: 'idle', dir: '/work/repo' })
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })
})

describe('Pi native session identity', () => {
  test('reuses the identity for the same native session and binds a new one on switch', async () => {
    let id = 'one'
    const h = await startExtensionHarness({ sessionManager: { getSessionId: () => id } })
    try {
      await h.eventHandlers.session_start({}, h.ctx)
      await h.eventHandlers.session_start({}, h.ctx)
      const firstCalls = h.state.bindCalls.map(call => ({ session_id: call.session_id, native_session_id: call.native_session_id }))
      expect(firstCalls).toEqual([
        { session_id: 'pi', native_session_id: 'one' },
        { session_id: 'pi', native_session_id: 'one' },
        { session_id: 'pi', native_session_id: 'one' },
      ])
      id = 'two'
      await h.eventHandlers.session_start({}, h.ctx)
      expect(h.state.bindCalls.at(-1)).toMatchObject({ session_id: 'pi', native_session_id: 'two' })
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('unbinds the stable pi session on shutdown and ignores a late bind response', async () => {
    const pending = deferred<{ run_id: string; label: string; supervisor_socket?: string }>()
    let calls = 0
    const h = await startExtensionHarness({
      fake: undefined,
      sessionManager: { getSessionId: () => 'native' },
      deps: {},
    })
    // Replace the binding after the harness startup only for the late-bind case.
    await h.eventHandlers.session_shutdown({}, {})
    h.state.bindCalls.length = 0
    h.state.activityCalls.length = 0
    h.state.harnessNameCalls.length = 0
    h.fake.setBind(async () => {
      calls++
      return pending.promise
    })
    const starting = h.eventHandlers.session_start({}, h.ctx)
    await waitFor(() => calls === 1)
    const stopping = h.eventHandlers.session_shutdown({}, {})
    pending.resolve({ run_id: 'late-run', label: 'late' })
    await starting
    await stopping
    expect(calls).toBe(1)
    expect(h.state.unbindCalls).toContain('pi')
    expect(h.state.activityCalls).toHaveLength(0)
    expect(h.state.harnessNameCalls).toHaveLength(0)
  })

  test('drops a stale bind response after a newer session starts', async () => {
    const h = await startExtensionHarness({ sessionManager: { getSessionId: () => 'one' } })
    try {
      await h.eventHandlers.session_shutdown({}, {})
      h.state.bindCalls.length = 0
      h.state.activityCalls.length = 0
      h.state.harnessNameCalls.length = 0
      const first = deferred<{ run_id: string; label: string; supervisor_socket?: string }>()
      let calls = 0
      h.fake.setBind(async params => {
        calls++
        if (calls === 1) return first.promise
        return { run_id: `run-${params.native_session_id}`, label: `label-${params.native_session_id}` }
      })
      let id = 'one'
      const ctx = { ...h.ctx, sessionManager: { getSessionId: () => id } }
      const firstStart = h.eventHandlers.session_start({}, ctx)
      await waitFor(() => calls === 1)
      id = 'two'
      const secondStart = h.eventHandlers.session_start({}, { ...h.ctx, sessionManager: { getSessionId: () => id } })
      await Promise.resolve()
      first.resolve({ run_id: 'late-one', label: 'late' })
      await Promise.all([firstStart, secondStart])
      expect(calls).toBe(2)
      expect(h.state.bindCalls.at(-1)).toMatchObject({ session_id: 'pi', native_session_id: 'two' })
      // The stale generation published no activity of its own; the newest bind did.
      expect(h.state.activityCalls.length).toBeGreaterThanOrEqual(1)
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })
})

describe('Pi session harness name publication', () => {
  test('serializes publishes and keeps the latest name last', async () => {
    let name: string | undefined = 'first'
    const h = await startExtensionHarness({
      sessionName: () => name,
      sessionManager: { getSessionId: () => 'native', getSessionName: () => name },
    })
    try {
      await waitFor(() => h.state.harnessNameCalls.length === 1)
      const first = deferred<{ ok: boolean }>()
      let calls = 0
      h.fake.setHarnessName(async params => {
        calls++
        if (calls === 1) return first.promise
        return { ok: true }
      })
      name = 'second'
      const publishingFirst = h.eventHandlers.before_agent_start({}, h.ctx)
      name = 'third'
      const publishingSecond = h.eventHandlers.before_agent_start({}, h.ctx)
      await Promise.resolve()
      first.resolve({ ok: true })
      await Promise.all([publishingFirst, publishingSecond])
      await waitFor(() => calls >= 2)
      // A later call for a newer name never lands before an older one finishes.
      const titles = h.state.harnessNameCalls.map(call => call.title)
      expect(titles.at(-1)).toBe('third')
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('retries a failed publish on the next turn and stops retrying a refused name until it changes', async () => {
    let name: string | undefined = 'refused-name'
    const { fakeBridge } = await import('./fake-bridge.js')
    const fake = fakeBridge()
    let attempts = 0
    fake.setHarnessName(async () => {
      attempts++
      if (attempts === 1) return { ok: false, error: 'temporary' }
      if (attempts === 2) return { ok: false, refused: true, message: 'invalid name' }
      return { ok: true }
    })
    const h = await startExtensionHarness({
      fake,
      sessionName: () => name,
      sessionManager: { getSessionId: () => 'native', getSessionName: () => name },
    })
    try {
      await waitFor(() => attempts === 1)
      await h.eventHandlers.before_agent_start({}, h.ctx) // refused
      await h.eventHandlers.before_agent_start({}, h.ctx) // skipped (refused remembered)
      expect(attempts).toBe(2)
      await waitFor(() => h.emitted.filter(([channel]) => channel === CHANNEL_PEER_ERROR)
        .map(([, payload]) => payload as Record<string, unknown>)
        .filter(payload => payload.operation === 'session-name').length >= 2)
      name = 'other-name'
      await h.eventHandlers.session_info_changed({ type: 'session_info_changed', name }, h.ctx)
      await waitFor(() => attempts === 3)
      expect(h.state.harnessNameCalls.at(-1)).toEqual({ session_id: 'pi', title: 'other-name' })
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })
})

describe('Pi bridge notices', () => {
  test('routes bridge.notice into peer-error episodes and preserves terminal statuses', async () => {
    const h = await startExtensionHarness()
    try {
      h.fake.bridgeNotice({ scope: 'central', code: 'http_500', message: 'poll failed', terminal: false })
      h.fake.bridgeNotice({ scope: 'central', code: 'http_500', message: 'poll failed', terminal: false })
      let peerErrors = h.emitted.filter(([channel]) => channel === CHANNEL_PEER_ERROR)
        .map(([, payload]) => payload as Record<string, unknown>)
      expect(peerErrors).toHaveLength(2)
      expect(peerErrors[0]).toMatchObject({ operation: 'poll', terminal: false, code: 'http_500' })
      expect(h.notify).toHaveBeenCalledTimes(1)

      h.fake.bridgeNotice({ scope: 'central', code: 'peer-expired', message: 'peer expired', terminal: false })
      peerErrors = h.emitted.filter(([channel]) => channel === CHANNEL_PEER_ERROR)
        .map(([, payload]) => payload as Record<string, unknown>)
      expect(peerErrors.at(-1)).toMatchObject({ operation: 'poll', terminal: true, code: 'peer-expired' })
      expect(h.notify).toHaveBeenCalledTimes(2)

      h.fake.bridgeNotice({ scope: 'central', code: 'http_409', message: 'inbox temporarily unavailable; retrying', terminal: false })
      peerErrors = h.emitted.filter(([channel]) => channel === CHANNEL_PEER_ERROR)
        .map(([, payload]) => payload as Record<string, unknown>)
      expect(peerErrors.at(-1)).toMatchObject({ operation: 'poll', terminal: false })

      h.fake.bridgeNotice({ session_id: 'other', scope: 'central', code: 'registration_failed', message: 'ignored', terminal: true })
      expect(h.emitted.filter(([channel]) => channel === CHANNEL_PEER_ERROR)).toHaveLength(4)
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('classifies 401, 403, 410, and identity 409 codes as terminal refusals', async () => {
    for (const code of ['http_401', 'http_403', 'http_410', 'peer-retired', 'registration-mismatch']) {
      const h = await startExtensionHarness()
      try {
        h.fake.bridgeNotice({ scope: 'central', code, message: 'refused', terminal: false })
        const errors = h.emitted.filter(([channel]) => channel === CHANNEL_PEER_ERROR)
          .map(([, payload]) => payload as Record<string, unknown>)
        expect(errors.at(-1)).toMatchObject({ code, terminal: true })
      } finally {
        await h.eventHandlers.session_shutdown({}, {})
      }
    }
  })
})
