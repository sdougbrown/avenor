import { expect, test } from 'bun:test'
import { spawn } from 'node:child_process'
import { existsSync, mkdtempSync, rmSync } from 'node:fs'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { BridgeClient, type BridgeSessionBindResult } from '@dougbots/avenor-core'
import { startExtensionHarness, waitFor } from './test-fixtures.js'

const binary = process.env.AVENOR_BIN

function cleanEnv(home: string): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = {}
  for (const [key, value] of Object.entries(process.env)) {
    if (key.startsWith('AVENOR_') || key === 'XDG_CONFIG_HOME' || key === 'XDG_STATE_HOME' || key === 'HOME' || key === 'PI_AGENT_PROFILE') continue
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
  'Pi binds a real host session, lists peers, answers a broker ask, counts nested runs, and isolates child mode',
  async () => {
    const home = mkdtempSync(join(tmpdir(), 'avenor-pi-host-'))
    const bridge = new BridgeClient({
      host: 'pi',
      binaryPath: binary,
      central: false,
      spawn: (bin, args) => spawn(bin, args, { env: cleanEnv(home) }),
    })
    let piBind: BridgeSessionBindResult | undefined
    const originalBind = bridge.sessionBind.bind(bridge)
    ;(bridge as unknown as { sessionBind: typeof bridge.sessionBind }).sessionBind = async (params, options) => {
      const result = await originalBind(params, options)
      if (params.session_id === 'pi') piBind = result
      return result
    }
    const harness = await startExtensionHarness({
      bridge,
      cwd: home,
      sessionManager: { getSessionId: () => 'pi-integration-native' },
      extOptions: { pollIntervalMs: 25 },
    })
    try {
      expect(bridge.state).toBe('ready')
      expect(piBind).toBeDefined()
      expect(piBind!.run_id).not.toBe('')

      const peers = await harness.registeredTools.avenor_peers.execute('peers', {})
      expect(typeof peers.content[0].text).toBe('string')
      expect(peers.content[0].text).toContain('pi')
      expect(peers.details).toHaveProperty('peers')

      const supervisorSocket = piBind!.supervisor_socket
      expect(supervisorSocket).toBeDefined()
      const asker = new BridgeClient({
        host: 'opencode',
        binaryPath: binary,
        central: false,
        supervisorSocket,
        noAutostart: true,
        spawn: (bin, args) => spawn(bin, args, { env: cleanEnv(home) }),
      })
      try {
        expect((await asker.start()).mode).toBe('host')
        const alice = await asker.sessionBind({ session_id: 'alice', dir: home, start_inbound: false })
        expect(alice.run_id).not.toBe(piBind!.run_id)

        const target = piBind!.label || piBind!.run_id
        const asking = asker.toolCall('message', {
          action: 'ask',
          target,
          message: 'ready?',
          timeout_ms: 10_000,
          return_if_busy: true,
        }, { sessionId: 'alice' })
        await waitFor(() => harness.sendMessage.mock.calls.length > 0, 15_000)
        const frame = harness.sendMessage.mock.calls[0]![0] as Record<string, unknown>
        expect(String(frame.content)).toContain('ready?')
        const replyId = String(frame.content).match(/reply_to: "([^"]+)"/)?.[1]
        expect(replyId).toBeDefined()
        const reply = await harness.registeredTools.avenor_message.execute('reply', {
          action: 'reply',
          reply_to: replyId!,
          message: 'yes',
        })
        expect(reply.details).toMatchObject({ action: 'reply', outcome: 'replied' })
        const askResult = await asking
        expect(askResult.is_error).toBe(false)
        expect(askResult.structured).toMatchObject({ action: 'ask', outcome: 'replied', reply: 'yes' })
        await asker.sessionUnbind('alice')
      } finally {
        await asker.close()
      }

      const counts = await bridge.nestedCounts()
      expect(typeof counts).toBe('object')
      const watch = await bridge.runWatch({ run_id: 'rt_nonexistent_pi_integration' })
      expect(watch.watch_id).not.toBe('')
      expect(await bridge.runUnwatch(watch.watch_id)).toMatchObject({ ok: true })

      await harness.eventHandlers.session_shutdown({}, {})
      expect(bridge.state).toBe('closed')
    } finally {
      await harness.eventHandlers.session_shutdown({}, {})
      await bridge.close()
      rmSync(home, { recursive: true, force: true })
    }

    // Child mode: broker-only, no supervisor tools or nested count walk.
    const childHome = mkdtempSync(join(tmpdir(), 'avenor-pi-child-'))
    const server = createServer((req, res) => {
      res.setHeader('content-type', 'application/json')
      const path = new URL(req.url ?? '/', 'http://127.0.0.1').pathname
      if (path === '/sessions') {
        res.end(JSON.stringify({ sessions: [], generation: 'gen', messaging_protocol: 1 }))
        return
      }
      if (path === '/send' || path === '/wait_reply' || path === '/cancel_message') {
        res.end(JSON.stringify({ outcome: 'sent', messaging_protocol: 1 }))
        return
      }
      res.statusCode = 404
      res.end('{}')
    })
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
    const port = (server.address() as AddressInfo).port
    const child = new BridgeClient({
      host: 'pi',
      binaryPath: binary,
      mode: 'child',
      subagentEnv: {
        broker_url: `http://127.0.0.1:${port}`,
        run_id: 'child',
        broker_token: 'token',
      },
      spawn: (bin, args) => spawn(bin, args, { env: cleanEnv(childHome) }),
    })
    try {
      const init = await child.start()
      expect(init.mode).toBe('child')
      const bound = await child.sessionBind({ session_id: 'pi' })
      expect(bound.run_id).toBe('child')
      const peers = await child.toolCall('peers', { action: 'list' }, { sessionId: 'pi' })
      expect(peers.is_error).toBe(false)
      expect(typeof peers.text).toBe('string')
      await expect(child.toolCall('status', {}, { sessionId: 'pi' })).rejects.toThrow('child mode requires a bound messaging tool')
      await expect(child.toolCall('spawn', {}, { sessionId: 'pi' })).rejects.toThrow('child mode requires a bound messaging tool')
      await expect(child.nestedCounts()).rejects.toThrow('child mode has no supervisor')
      expect(existsSync(join(childHome, 'sockets'))).toBe(false)
      await child.sessionUnbind('pi')
    } finally {
      await child.close()
      server.close()
      rmSync(childHome, { recursive: true, force: true })
    }
    expect(child.state).toBe('closed')
  },
  30_000,
)
