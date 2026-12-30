import { expect, test } from 'bun:test'
import type { BridgeInboundAskNotification } from '@dougbots/avenor-core'
import { fakeBridge } from './fake-bridge.js'
import { createMessagingRuntime } from './messaging.js'
import type { ParentAgent, UserMessageLike } from './types.js'

const ask: BridgeInboundAskNotification = {
  jsonrpc: '2.0', method: 'inbound.ask',
  params: { session_id: 's', message_id: 'm', from_run_id: 'rt1', sender: 'public', message: 'ship?', expects_reply: true, answerable: true },
}

test('binds the calling session before routing; sessionless tools use the lazy host', async () => {
  const fake = fakeBridge()
  const runtime = createMessagingRuntime(fake)
  expect(fake.calls).toEqual([])
  expect(await runtime.peers({})).toMatchObject({ text: 'canonical text' })
  const routes = () => fake.calls.filter(call => call !== 'start')
  expect(routes()).toEqual([['peers', {}, { sessionId: undefined }]])
  const args = { action: 'ask', target: 'peer', message: 'question' }
  expect(await runtime.message(args, 's')).toEqual({ outcome: 'sent', text: 'canonical text' })
  expect(routes().slice(1)).toEqual([{ session_id: 's' }, ['message', args, { sessionId: 's' }]])
})

test('a failed bind never sends as host and the next call retries', async () => {
  const fake = fakeBridge()
  const bind = fake.bridge.sessionBind
  fake.bridge.sessionBind = async () => { throw new Error('offline') }
  const runtime = createMessagingRuntime(fake)
  await expect(runtime.peers({}, 's')).rejects.toThrow('offline')
  expect(fake.calls).toEqual(['start'])
  fake.bridge.sessionBind = bind
  expect(await runtime.bind('s', { dir: '/repo' })).toEqual({ runId: 'bound' })
  expect(fake.calls.at(-1)).toEqual({ session_id: 's', dir: '/repo' })
})

test('routes stamped identity before sender, wakes idle parents and ignores unrelated or late asks', async () => {
  const fake = fakeBridge()
  const runtime = createMessagingRuntime(fake)
  const injected: UserMessageLike[] = [], followups: UserMessageLike[] = []
  const parent: ParentAgent = {
    status: 'running', session: { id: 's' },
    inject: m => injected.push(m), followup: m => followups.push(m),
  }
  fake.emit(ask)
  runtime.remember('public', { ...parent, status: 'idle' })
  runtime.remember('rt1', parent)
  fake.emit({ ...ask, params: { ...ask.params, session_id: 'other' } })
  fake.emit(ask)
  expect(injected).toHaveLength(1)
  expect(injected[0].content[0].text).toContain('reply_to "m"')
  runtime.forget('rt1')
  fake.emit({ ...ask, params: { ...ask.params, answerable: false } })
  expect(followups[0].content[0].text).not.toContain('reply_to')
  runtime.forget('public')
  fake.emit(ask)
  runtime.remember('public', parent)
  await runtime.stop()
  fake.emit(ask)
  expect(followups).toHaveLength(1)
  expect(injected).toHaveLength(1)
  expect(fake.calls).toEqual(['close'])
})

test('serializes stop and restart even after an inbound start failure', async () => {
  const fake = fakeBridge()
  const toggles: boolean[] = []
  const restarted = Promise.withResolvers<void>()
  fake.bridge.sessionInbound = async (_, active) => {
    toggles.push(active)
    if (toggles.length === 1) throw new Error('lock held')
    if (toggles.length === 3) restarted.resolve()
  }
  const errors: unknown[] = []
  const runtime = createMessagingRuntime({ ...fake, onError: e => errors.push(e) })
  runtime.ensureInbound('s')
  runtime.stopInbound('s')
  runtime.ensureInbound('s')
  await restarted.promise
  expect(toggles).toEqual([true, false, true])
  expect(errors).toHaveLength(1)
})
