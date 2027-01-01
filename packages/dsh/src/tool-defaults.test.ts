import { expect, test } from 'bun:test'
import { bridgeTools } from './tool-defaults.js'
import { fakeBridge } from './fake-bridge.js'

test('delegation and controls use the bridge wire contract and cancel result waits', async () => {
  const { bridge, calls } = fakeBridge()
  const tools = bridgeTools(bridge)
  const signal = new AbortController().signal
  await tools.spawn({ prompt: 'work', rosterFile: 'file', rosterEntry: 'entry', messaging: true, sessionId: 's' })
  const target = { runId: 'r', supervisorId: 'sock' }
  await tools.status(target)
  await tools.result({ ...target, signal, wait: true })
  await tools.prompt({ ...target, prompt: 'next' })
  await tools.answer({ ...target, optionId: 'allow', requestId: 'q', message: 'ok' })
  await tools.kill(target)
  const wire = { run_id: 'r', supervisor_id: 'sock' }
  expect(calls.filter(Array.isArray)).toEqual([
    ['spawn', { prompt: 'work', roster_file: 'file', roster_entry: 'entry', messaging: true }, { sessionId: 's' }],
    ['status', wire, undefined],
    ['result', { ...wire, wait: true }, { signal }],
    ['prompt', { ...wire, prompt: 'next' }, undefined],
    ['answer_permission', { ...wire, option_id: 'allow', request_id: 'q', message: 'ok' }, undefined],
    ['kill', wire, undefined],
  ])
})

test('bridge tool failures reject instead of starting a delegation', async () => {
  const { bridge } = fakeBridge()
  bridge.toolCall = async () => ({ text: 'refused', is_error: true })
  await expect(bridgeTools(bridge).spawn({ prompt: 'work' })).rejects.toThrow('refused')
})
