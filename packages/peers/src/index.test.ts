import { expect, test } from 'bun:test'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

import {
  createActivityPublisher,
  clientConfigPath,
  combinePeerProviders,
  createTopLevelPeerEnv,
  readClientConfig,
  registerTopLevelPeer,
} from './index.js'

test('readClientConfig reads broker_url and node_token from client.json', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'avenor-peers-'))
  try {
    const file = path.join(home, '.config', 'avenor', 'client.json')
    fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 })
    fs.writeFileSync(file, JSON.stringify({
      schema: 'avenor.client.v1', broker_url: 'http://127.0.0.1:8787', node_token: 'node-tok', label: 'box',
    }), { mode: 0o600 })
    const env = { HOME: home } as NodeJS.ProcessEnv
    expect(clientConfigPath(env)).toBe(file)
    expect(readClientConfig(env)).toEqual({
      broker_url: 'http://127.0.0.1:8787', node_token: 'node-tok', label: 'box',
    })
    expect(readClientConfig({ HOME: '' })).toBeNull()
  } finally {
    fs.rmSync(home, { recursive: true, force: true })
  }
})

test('published activity preserves an explicit repository', async () => {
  const env = createTopLevelPeerEnv('https://broker.test', 'node-tok', 'opencode')
  const publish = createActivityPublisher()
  await publish(env, { backend: 'pi', session_id: 'native', status: 'idle', repo: 'avenor' }, (async (_url: unknown, init: RequestInit) => {
    expect(JSON.parse(String(init.body)).repo).toBe('avenor')
    return new Response('ok')
  }) as typeof fetch)
})

test('createActivityPublisher retries empty repo derivations and caches non-empty ones', async () => {
  const env = createTopLevelPeerEnv('https://broker.test', 'node-tok', 'pi')
  const answers = ['', 'avenor', 'should-not-run']
  let calls = 0
  const publish = createActivityPublisher(async () => answers[calls++] ?? '')
  const seen: Array<string | undefined> = []
  const fetchImpl = (async (_url: unknown, init: RequestInit) => {
    seen.push(JSON.parse(String(init.body)).repo)
    return new Response('ok')
  }) as typeof fetch

  await publish(env, { backend: 'pi', session_id: 'native', dir: '/work/wt', status: 'idle' }, fetchImpl)
  await publish(env, { backend: 'pi', session_id: 'native', dir: '/work/wt', status: 'running' }, fetchImpl)
  await publish(env, { backend: 'pi', session_id: 'native', dir: '/work/wt', status: 'idle' }, fetchImpl)

  expect(seen).toEqual([undefined, 'avenor', 'avenor'])
  expect(calls).toBe(2)
})

test('registerTopLevelPeer sends the node token and only complete native identities', async () => {
  const env = createTopLevelPeerEnv('https://broker.test', 'node-tok', 'opencode')
  expect(env.runId.startsWith('opencode-')).toBe(true)
  const bodies: unknown[] = []
  const fetchImpl = (async (_url: unknown, init: RequestInit) => {
    bodies.push(JSON.parse(String(init.body)))
    return Response.json({ run_id: env.runId, token: env.token, peer: true })
  }) as typeof fetch
  await registerTopLevelPeer(env, fetchImpl)
  await registerTopLevelPeer(env, fetchImpl, undefined, { backend: 'opencode', sessionId: '' })
  await registerTopLevelPeer(env, fetchImpl, undefined, { backend: 'opencode', sessionId: 'dir/ses' })
  await registerTopLevelPeer(env, fetchImpl, undefined, { backend: 'opencode', sessionId: '..' })
  await registerTopLevelPeer(env, fetchImpl, undefined, { backend: 'opencode', sessionId: '😀'.repeat(51) })
  await registerTopLevelPeer(env, fetchImpl, undefined, { backend: 'opencode', sessionId: 'ses_1' })
  const base = { peer: true, node_token: 'node-tok', run_id: env.runId, token: env.token }
  expect(bodies).toEqual([base, base, base, base, base, { ...base, backend: 'opencode', session_id: 'ses_1' }])
})

test('combinePeerProviders merges listings without duplicating identical providers', async () => {
  const row = { run_id: 'rt_1', label: 'one', status: 'running' }
  const make = (label: string) => ({
    surface: () => 'opencode',
    role: () => 'agent',
    caller: () => ({ kind: 'owner' as const, runId: 'self' }),
    peers: async () => ({ peers: [{ ...row, label }] }),
    resolve: async () => ({ match: 'none' as const }),
    state: async () => ({ live: true, resumable: false, status: 'running' }),
    tell: async () => ({ outcome: 'sent' as const }),
    ask: async () => ({ outcome: 'sent' as const }),
    last: async () => ({ text: '' }),
    withdraw: async () => ({ outcome: 'sent' as const }),
    resume: async () => ({ runId: 'rt_1' }),
    rename: async () => ({ runId: 'rt_1', label: 'one' }),
    updateWorkingOn: async () => ({ runId: 'self', workingOn: '' }),
    generation: () => 'gen',
  })
  const combined = combinePeerProviders(make('local') as never, make('hub') as never)
  const result = await combined.peers()
  expect(result.peers).toHaveLength(2)
  expect(result.peers.map(peer => peer.label)).toEqual(['local', 'hub'])
})

test('createTopLevelPeerEnv rejects plaintext http to non-loopback hosts', () => {
  expect(() => createTopLevelPeerEnv('http://broker.example', 'tok')).toThrow(/plaintext http/)
  expect(() => createTopLevelPeerEnv('https://broker.example', 'tok')).not.toThrow()
  expect(() => createTopLevelPeerEnv('http://127.0.0.1:8787', 'tok')).not.toThrow()
  expect(() => createTopLevelPeerEnv('http://[::1]:8787', 'tok')).not.toThrow()
})
