import { expect, test } from 'bun:test'
import { spawn } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { BridgeClient } from '@dougbots/avenor-core'
import { register } from './index.js'
import type { ToolDefinitionLike } from './answer-tool.js'
import type { UserMessageLike } from './types.js'

const binary = process.env.AVENOR_BIN
test.skipIf(!binary || binary.includes('fake-avenor'))('DSH registers lazily and answers a real broker ask as the bound session', async () => {
  const home = mkdtempSync(join(tmpdir(), 'avenor-dsh-'))
  const bridge = new BridgeClient({
    host: 'dsh', binaryPath: binary,
    spawn: (bin, args) => spawn(bin, args, {
      env: { ...process.env, AVENOR_HOME: home, HOME: home, XDG_CONFIG_HOME: home, AVENOR_MCP_LAUNCH_WRAPPER_POLICY: '' },
    }),
  })
  const tools = new Map<string, ToolDefinitionLike>()
  const runtime = register({
    subagents: { registerProvider: () => () => {} },
    tools: { register(definition) {
      const tool = definition as ToolDefinitionLike
      tools.set(tool.name, tool)
      return () => {}
    } },
  }, {}, { bridge })
  try {
    expect(bridge.state).toBe('new')
    const alice = await runtime.bind('alice', { dir: home })
    const bob = await bridge.sessionBind({ session_id: 'bob', start_inbound: true })
    expect(bob.run_id).not.toBe(alice.runId)
    const exec = { agent: { session: { id: 'bob' } } }
    const peers = tools.get('avenor_peers')!
    const listing = await peers.execute({}, exec)
    const text = peers.output.render({}, listing)[0].text as string
    expect(text).toContain('dsh-')
    expect(text).not.toContain('"action"')
    const received = Promise.withResolvers<UserMessageLike>()
    runtime.remember(alice.runId, {
      status: 'running', session: exec.agent.session, inject: received.resolve, followup() {},
    })
    const answer = runtime.message({ action: 'ask', target: bob.label, message: 'ready?', timeout_ms: 10000, return_if_busy: true }, 'alice')
    const message = await Promise.race([received.promise, answer.then(result => { throw new Error(`early ask result: ${JSON.stringify(result)}`) })])
    const body = message.content[0].text as string
    expect(body).toContain('ready?')
    const id = body.match(/reply_to "([^"]+)"/)?.[1]
    expect(id).toBeDefined()
    const reply = { action: 'reply', reply_to: id, message: 'yes' }
    await tools.get('avenor_message')!.execute(reply, exec)
    expect(await answer).toMatchObject({ outcome: 'replied', reply: 'yes' })
    expect(await runtime.message(reply, 'bob')).toMatchObject({ outcome: 'edge-absent' })
    await bridge.sessionInbound('bob', false)
    await bridge.sessionUnbind('bob')
  } finally {
    await runtime.stop()
    rmSync(home, { recursive: true, force: true })
  }
  expect(bridge.state).toBe('closed')
})
