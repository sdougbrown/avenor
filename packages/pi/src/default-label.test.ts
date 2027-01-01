import { afterEach, describe, expect, test } from 'bun:test'
import { startExtensionHarness, waitFor } from './test-fixtures.js'

const previousEnv = { name: process.env.AVENOR_SESSION_NAME, label: process.env.AVENOR_LABEL }
afterEach(() => {
  for (const [key, value] of [['AVENOR_SESSION_NAME', previousEnv.name], ['AVENOR_LABEL', previousEnv.label]] as const) {
    if (value === undefined) delete process.env[key]
    else process.env[key] = value
  }
})

describe('Pi session binding and naming', () => {
  test('binds the stable pi session with the native session id, directory, and inbound enabled', async () => {
    const h = await startExtensionHarness({
      cwd: '/work/repo',
      sessionManager: { getSessionId: () => 'native-1' },
    })
    try {
      expect(h.state.bindCalls.length).toBeGreaterThan(0)
      expect(h.state.bindCalls.at(-1)).toEqual({
        session_id: 'pi',
        native_session_id: 'native-1',
        dir: '/work/repo',
        start_inbound: true,
      })
      expect(h.fake.bridge.sessionBind).toBeDefined()
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('omits unusable native session ids instead of sending an invalid identity', async () => {
    for (const bad of ['', 'bad\u200bid', 'dir/ses', '😀'.repeat(51)]) {
      const h = await startExtensionHarness({
        cwd: '/work/repo',
        sessionManager: { getSessionId: () => bad },
      })
      try {
        const bind = h.state.bindCalls.at(-1)
        expect(bind).toBeDefined()
        expect(bind).not.toHaveProperty('native_session_id')
      } finally {
        await h.eventHandlers.session_shutdown({}, {})
      }
    }
  })

  test('publishes a Pi session name through session.harness_name and passes it as the bind label', async () => {
    const h = await startExtensionHarness({
      sessionName: () => 'my-session',
      sessionManager: { getSessionId: () => 'native-1', getSessionName: () => 'my-session' },
    })
    try {
      await waitFor(() => h.state.harnessNameCalls.length > 0)
      expect(h.state.bindCalls.at(-1)).toMatchObject({ label: 'my-session', dir: '/tmp' })
      expect(h.state.harnessNameCalls.at(-1)).toEqual({ session_id: 'pi', title: 'my-session' })
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('an environment session name is published in host mode when Pi has none', async () => {
    process.env.AVENOR_SESSION_NAME = 'from-env'
    const h = await startExtensionHarness()
    try {
      await waitFor(() => h.state.harnessNameCalls.some(call => call.title === 'from-env'))
      expect(h.state.harnessNameCalls.at(-1)).toEqual({ session_id: 'pi', title: 'from-env' })
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('an AVENOR_LABEL environment name is published in host mode', async () => {
    delete process.env.AVENOR_SESSION_NAME
    process.env.AVENOR_LABEL = 'label-from-env'
    const h = await startExtensionHarness()
    try {
      await waitFor(() => h.state.harnessNameCalls.some(call => call.title === 'label-from-env'))
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('cleared session manager name publishes an empty title', async () => {
    delete process.env.AVENOR_SESSION_NAME
    delete process.env.AVENOR_LABEL
    let name: string | undefined = 'named'
    const h = await startExtensionHarness({
      sessionName: () => name,
      sessionManager: { getSessionId: () => 'native-1', getSessionName: () => name },
    })
    try {
      await waitFor(() => h.state.harnessNameCalls.length === 1)
      name = undefined
      void h.eventHandlers.session_info_changed({ type: 'session_info_changed', name: undefined }, h.ctx)
      await waitFor(() => h.state.harnessNameCalls.length === 2)
      expect(h.state.harnessNameCalls[1]).toEqual({ session_id: 'pi', title: '' })
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })
})
