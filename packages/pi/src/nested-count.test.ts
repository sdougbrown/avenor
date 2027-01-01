import { describe, expect, it, mock } from 'bun:test'
import { CHANNEL_POLL_COMPLETED, CHANNEL_RUN_TERMINAL } from './events.js'
import { startExtensionHarness, waitFor } from './test-fixtures.js'

describe('Pi nested counts via BridgeClient', () => {
  it('asks the bridge per active supervisor and maps counts onto poll and terminal payloads', async () => {
    const SOCK = '/tmp/avenor-nested.sock'
    let done = false
    const statusTool = mock(async (args: { runId?: string; supervisorId?: string } = {}) => {
      if (!args.runId) return { runs: [], count: 0 }
      if (args.supervisorId === SOCK) {
        return done
          ? { run_id: 'r1', label: 'worker', status: 'done', runtime_id: 'rt1', backend: 'pi' }
          : { run_id: 'r1', label: 'worker', status: 'running', runtime_id: 'rt1', backend: 'pi' }
      }
      return { run_id: args.runId, label: args.runId, status: 'done' }
    })
    const spawnTool = mock(async () => ({
      run_id: 'r1', label: 'worker', supervisor_id: SOCK, runtime_id: 'rt1',
    }))
    const resultTool = mock(async () => ({
      run_id: 'r1', label: 'worker', status: 'done', ready: true, output: 'answer', runtime_id: 'rt1',
    }))
    const polled: Array<Record<string, unknown>> = []
    const h = await startExtensionHarness({
      deps: { statusTool, spawnTool, resultTool },
      onEmit: (channel, payload) => {
        if (channel === CHANNEL_POLL_COMPLETED) polled.push(payload as Record<string, unknown>)
      },
    })
    try {
      h.fake.setNestedCounts(async () => ({ r1: 3 }))
      await h.registeredTools.avenor_spawn.execute(
        't1', { agent: 'explore', label: 'worker', supervisor_id: SOCK, wait: false }, undefined, undefined, h.ctx,
      )
      await waitFor(() => polled.some(payload => {
        const entries = (payload as { entries?: Array<{ nestedCount?: number }> }).entries ?? []
        return entries.some(entry => entry.nestedCount === 3)
      }))
      expect(h.state.nestedCountCalls).toContain(SOCK)

      done = true
      await h.registeredTools.avenor_result.execute(
        't2', { run_id: 'r1', supervisor_id: SOCK, wait: false }, undefined, undefined, h.ctx,
      )
      const terminal = h.emitted
        .filter(([channel]) => channel === CHANNEL_RUN_TERMINAL)
        .map(([, payload]) => payload as Record<string, unknown>)
        .find(payload => payload.runId === 'r1')
      expect(terminal).toMatchObject({ runId: 'r1', nestedCount: 3, backend: 'pi' })
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  it('maps counts returned under a runtime id and tolerates a failed nested walk', async () => {
    let fail = false
    const statusTool = mock(async (args: { runId?: string } = {}) =>
      !args.runId
        ? { runs: [], count: 0 }
        : { run_id: 'r1', label: 'worker', status: 'running', runtime_id: 'rt-key', backend: 'pi' })
    const polled: Array<Record<string, unknown>> = []
    const h = await startExtensionHarness({
      deps: {
        statusTool,
        spawnTool: mock(async () => ({ run_id: 'r1', label: 'worker', supervisor_id: '/tmp/sock', runtime_id: 'rt-key' })),
      },
      onEmit: (channel, payload) => {
        if (channel === CHANNEL_POLL_COMPLETED) polled.push(payload as Record<string, unknown>)
      },
    })
    try {
      h.fake.setNestedCounts(async () => {
        if (fail) throw new Error('walk failed')
        return { 'rt-key': 2 }
      })
      await h.registeredTools.avenor_spawn.execute(
        't1', { agent: 'explore', label: 'worker', wait: false }, undefined, undefined, h.ctx,
      )
      await waitFor(() => polled.some(payload => {
        const entries = (payload as { entries?: Array<{ nestedCount?: number }> }).entries ?? []
        return entries.some(entry => entry.nestedCount === 2)
      }))

      fail = true
      await h.registeredTools.avenor_spawn.execute(
        't2', { agent: 'explore', label: 'worker2', wait: false }, undefined, undefined, h.ctx,
      )
      const before = polled.length
      await waitFor(() => polled.length > before)
      const entries = (polled.at(-1) as { entries?: Array<{ nestedCount?: number }> }).entries ?? []
      expect(entries.some(entry => entry.nestedCount === 2)).toBe(false)
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })
})
