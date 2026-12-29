import { expect, test } from 'bun:test'
import { spawn } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { BridgeClient } from '@dougbots/avenor-core'
import { createAvenorCore } from './core.js'

const binary = process.env.AVENOR_BIN

function cleanEnv(home: string): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = {}
  for (const [key, value] of Object.entries(process.env)) {
    if (key.startsWith('AVENOR_') || key === 'XDG_CONFIG_HOME' || key === 'XDG_STATE_HOME' || key === 'HOME') continue
    env[key] = value
  }
  return {
    ...env,
    HOME: home,
    AVENOR_HOME: home,
    XDG_CONFIG_HOME: home,
    XDG_STATE_HOME: home,
    AVENOR_MCP_LAUNCH_WRAPPER_POLICY: '',
  }
}

test.skipIf(!binary || binary.includes('fake-avenor'))(
  'OpenCode binds sessions, answers real broker asks, publishes host records, and watches/unwatches',
  async () => {
    const home = mkdtempSync(join(tmpdir(), 'avenor-opencode-'))
    const bridge = new BridgeClient({
      host: 'opencode',
      binaryPath: binary,
      central: false,
      spawn: (bin, args) => spawn(bin, args, { env: cleanEnv(home) }),
    })

    const directed: Array<{ sessionId: string; text: string }> = []
    const waiters: Array<(frame: { sessionId: string; text: string }) => void> = []
    const nextPrompt = (): Promise<{ sessionId: string; text: string }> => {
      const queued = directed.shift()
      if (queued) return Promise.resolve(queued)
      return new Promise(resolve => waiters.push(resolve))
    }
    const core = createAvenorCore({
      promptAsync: async (sessionId, text) => {
        const frame = { sessionId, text }
        const waiter = waiters.shift()
        if (waiter) waiter(frame)
        else directed.push(frame)
      },
      getMessage: async () => ({ parts: [{ type: 'text', text: 'integration turn' }] }),
      getSessionTitle: async () => undefined,
    }, { bridge })

    const context = (sessionID: string) => ({
      sessionID,
      messageID: 'm-1',
      agent: 'build',
      directory: home,
      worktree: home,
      abort: new AbortController().signal,
      metadata: () => {},
      ask: async () => {},
    })

    try {
      expect(bridge.state).toBe('new')

      const alicePeers = await (core.tool as any).avenor_peers.execute({ action: 'list' }, context('alice'))
      expect(String(alicePeers.output)).toContain('opencode-')
      expect(String(alicePeers.output)).not.toContain('"action"')
      expect(bridge.state).toBe('ready')

      const bob = await bridge.sessionBind({ session_id: 'bob', dir: home, start_inbound: true })
      expect(bob.run_id).not.toBe('')
      expect(bob.label).not.toBe('')

      const answer = (core.tool as any).avenor_message.execute(
        { action: 'ask', target: bob.label, message: 'ready?', timeout_ms: 10_000, return_if_busy: true },
        context('alice'),
      )
      const frame = await Promise.race([
        nextPrompt(),
        answer.then((result: unknown) => { throw new Error(`early ask result: ${JSON.stringify(result)}`) }),
      ])
      expect(frame.sessionId).toBe('bob')
      expect(frame.text).toContain('ready?')
      const id = frame.text.match(/reply_to "([^"]+)"/)?.[1]
      expect(id).toBeDefined()
      const reply = await (core.tool as any).avenor_message.execute(
        { action: 'reply', reply_to: id, message: 'yes' },
        context('bob'),
      )
      expect(reply.metadata).toMatchObject({ outcome: 'replied' })
      const askResult = await answer
      expect(askResult.metadata).toMatchObject({ outcome: 'replied', reply: 'yes' })

      expect(await bridge.sessionHarnessName({ session_id: 'bob', title: 'Bob Integration' })).toMatchObject({ ok: true })
      expect(await bridge.sessionActivity({
        session_id: 'bob', status: 'idle', dir: home, pending_permission: false,
      })).toMatchObject({ ok: true })
      expect(await bridge.sessionLastTurn({
        session_id: 'bob', sequence: 1, final_output: 'integration turn', stop_reason: 'end_turn',
      })).toMatchObject({ ok: true })

      const watch = await bridge.runWatch({ run_id: 'rt_nonexistent_opencode_test' })
      expect(watch.watch_id).not.toBe('')
      expect(await bridge.runUnwatch(watch.watch_id)).toMatchObject({ ok: true })

      expect(await bridge.inboundDeliveryFailed({
        session_id: 'bob', message_id: id!, reason: 'integration refusal',
      })).toMatchObject({ ok: true })
      await bridge.sessionInbound('bob', true)
      await bridge.sessionInbound('bob', false)
      await bridge.sessionUnbind('bob')
      await bridge.sessionUnbind('alice')
    } finally {
      core.dispose()
      await bridge.close()
      rmSync(home, { recursive: true, force: true })
    }
    expect(bridge.state).toBe('closed')
  },
)
