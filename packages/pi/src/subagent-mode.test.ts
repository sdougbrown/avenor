import { describe, expect, test } from 'bun:test'
import { CHANNEL_PEER_ERROR } from './events.js'
import { startExtensionHarness, waitFor } from './test-fixtures.js'

const childEnv = { broker_url: 'http://127.0.0.1:1', run_id: 'rt_child', broker_token: 'tok' } as const

async function startChild(extras: Parameters<typeof startExtensionHarness>[0] = {}) {
  return startExtensionHarness({
    ...extras,
    extOptions: {
      subAgentEnv: childEnv,
      ...(extras.extOptions ?? {}),
    },
  })
}

describe('Pi child bridge mode', () => {
  test('binds the stable pi session with inbound enabled and starts no host activity or turns', async () => {
    const h = await startChild({ sessionManager: { getSessionId: () => 'native-child' } })
    try {
      expect(h.state.mode).toBe('child')
      expect(h.state.bindCalls.at(-1)).toMatchObject({
        session_id: 'pi',
        native_session_id: 'native-child',
        start_inbound: true,
      })
      await h.eventHandlers.before_agent_start({}, h.ctx)
      await h.eventHandlers.turn_end({ message: { content: 'child turn', stopReason: 'stop' } })
      expect(h.state.lastTurnCalls).toHaveLength(0)
      expect(h.state.activityCalls).toHaveLength(0)
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('surfaces an inbound.ask notification as a steer and forwards replies through the bound bridge tool call', async () => {
    const h = await startChild()
    try {
      h.fake.inboundAsk({
        session_id: 'pi',
        from_run_id: 'supervisor',
        message_id: 'ask-1',
        message: 'is the build green?',
        expects_reply: true,
        answerable: true,
      })
      await waitFor(() => h.sendMessage.mock.calls.length > 0)
      const [message, options] = h.sendMessage.mock.calls[0] as [Record<string, unknown>, Record<string, string>]
      expect(message.customType).toBe('avenor-peer-message')
      expect(String(message.content)).toContain('Inbound ask')
      expect(String(message.content)).toContain('is the build green?')
      expect(String(message.content)).toContain('"ask-1"')
      expect(options.deliverAs).toBe('steer')

      h.fake.setTool('message', {
        text: 'reply to "ask-1" delivered',
        is_error: false,
        structured: {
          action: 'reply',
          outcome: 'replied',
          text: 'reply to "ask-1" delivered',
          message_id: 'ask-1',
        },
      })
      const result = await h.registeredTools.avenor_message.execute('t1', {
        action: 'reply',
        reply_to: 'ask-1',
        message: 'yes, green',
      })
      expect(result.details).toEqual({
        action: 'reply',
        outcome: 'replied',
        text: 'reply to "ask-1" delivered',
        message_id: 'ask-1',
      })
      expect(result.content[0].text).toBe('reply to "ask-1" delivered')
      const call = h.state.toolCalls.find(entry => entry.tool === 'message')
      expect(call?.options?.sessionId).toBe('pi')
      expect(call?.args).toMatchObject({ action: 'reply', reply_to: 'ask-1', message: 'yes, green' })
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('interrupts a blocking avenor_result when an inbound ask arrives and marks unanswerable asks', async () => {
    const h = await startChild({ extOptions: { pollIntervalMs: 5 } })
    try {
      let aborted = false
      const resultTool = h.fake
      const original = resultTool.state.toolCalls
      h.fake.setTool('result', (args, options) => new Promise((_resolve, reject) => {
        void original
        options?.signal?.addEventListener('abort', () => {
          aborted = true
          reject(new Error('result wait cancelled'))
        })
        void args
      }))
      const pending = h.registeredTools.avenor_result.execute('t1', { run_id: 'supervisor', timeout: '5m' })
      h.fake.inboundAsk({
        session_id: 'pi',
        from_run_id: 'supervisor',
        message_id: 'ask-wake',
        message: 'question',
        expects_reply: true,
        answerable: true,
      })
      const outcome = await pending
      expect(aborted).toBe(true)
      expect((outcome.details as Record<string, unknown>).interrupted_by).toMatchObject({
        run_id: 'supervisor',
        status: 'asking',
      })

      h.fake.inboundAsk({
        session_id: 'pi',
        from_run_id: 'foreign',
        message_id: 'ask-unanswerable',
        message: 'cannot answer me',
        expects_reply: true,
        answerable: false,
      })
      await waitFor(() => h.sendMessage.mock.calls.some(([m]) => String((m as Record<string, unknown>).content).includes('cannot answer me')))
      const frame = h.sendMessage.mock.calls.find(([m]) => String((m as Record<string, unknown>).content).includes('cannot answer me'))![0] as Record<string, unknown>
      expect(String(frame.content)).toContain('cannot be answered here')
      expect(String(frame.content)).not.toContain('action: "reply"')
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  test('unbinds the session on shutdown and reports bridge notices visibly for refusals', async () => {
    const h = await startChild()
    try {
      h.fake.bridgeNotice({ session_id: 'pi', scope: 'central', code: 'peer-expired', message: 'peer expired', terminal: false })
      const errors = h.emitted.filter(([channel]) => channel === CHANNEL_PEER_ERROR)
      expect(errors.at(-1)?.[1]).toMatchObject({ operation: 'poll', terminal: true })
      await h.eventHandlers.session_shutdown({}, {})
      expect(h.state.unbindCalls).toContain('pi')
    } finally {
      // already shut down
    }
  })
})
