import { describe, it, expect } from 'bun:test'
import {
  createLazyMessagingHost,
  createMessagingHost,
  HOST_RUN_ID,
  type MessagingClient,
} from './messaging.js'

function fakeClient() {
  const calls: string[] = []
  const client = {
    async messagePreflight() {
      calls.push('preflight')
      return { protocol: 1, generation: 'gen-1' }
    },
    async messagePeers() {
      calls.push('peers')
      return {
        generation: 'gen-1',
        peers: [{ run_id: 'run-1', label: 'one', status: 'running' }],
      }
    },
  } as unknown as MessagingClient
  return { client, calls }
}

describe('messaging host', () => {
  it('bootstraps the broker generation and answers as the supervisor', async () => {
    const { client, calls } = fakeClient()
    const host = await createMessagingHost({ client, supervisorId: 'in-process' })

    expect(host.hostRunId).toBe(HOST_RUN_ID)
    expect(HOST_RUN_ID).toBe('supervisor')
    expect(calls).toEqual(['preflight'])
  })

  it('lists peers through the control client', async () => {
    const { client } = fakeClient()
    const host = await createMessagingHost({ client, supervisorId: 'in-process' })

    const result = await host.peers({ action: 'list' })
    expect(JSON.stringify(result)).toContain('run-1')
  })

  it('refuses an unknown action through the shared router', async () => {
    const { client } = fakeClient()
    const host = await createMessagingHost({ client, supervisorId: 'in-process' })

    await expect(host.message({ action: 'bogus' })).rejects.toThrow()
  })

  it('replies with no ask-claim pair installed (no receive loop is wired)', async () => {
    let replyAsker = 'unset'
    const client = {
      async messagePreflight() {
        return { protocol: 1, generation: 'gen-1' }
      },
      async messageReply(params: { to_run_id: string }) {
        replyAsker = params.to_run_id
        return { outcome: 'replied' }
      },
    } as unknown as MessagingClient
    const host = await createMessagingHost({ client, supervisorId: 'in-process' })

    const result = (await host.message({ action: 'reply', reply_to: 'm-1', message: 'done' })) as {
      outcome?: string
    }
    // No claims map exists to consult, so the reply routes with no asker and
    // still lands through the router's reply contract.
    expect(result.outcome).toBe('replied')
    expect(replyAsker).toBe('')
  })
})

describe('lazy messaging host', () => {
  function lazyFactory(client: MessagingClient) {
    return async () => ({ client, supervisorId: 'in-process' })
  }

  it('retries a failed first build and caches only successes', async () => {
    const { client } = fakeClient()
    let resolutions = 0
    const getHost = createLazyMessagingHost(async () => {
      resolutions += 1
      if (resolutions === 1) throw new Error('transient preflight failure')
      return { client, supervisorId: 'in-process' }
    })

    await expect(getHost()).rejects.toThrow('transient preflight failure')
    const host = await getHost()
    expect(host.hostRunId).toBe(HOST_RUN_ID)
    // Same client, so later calls reuse the built host.
    expect(await getHost()).toBe(host)
    expect(resolutions).toBe(3)
  })

  it('rebuilds the host when the supervisor client changes', async () => {
    const first = fakeClient()
    const second = fakeClient()
    let current = first
    const getHost = createLazyMessagingHost(async () => ({
      client: current.client,
      supervisorId: 'in-process',
    }))

    const before = await getHost()
    current = second
    const after = await getHost()
    expect(after).not.toBe(before)
    expect(await getHost()).toBe(after)
    expect(first.calls).toEqual(['preflight'])
    expect(second.calls).toEqual(['preflight'])
  })

  it('retries once after a generation mismatch and re-preflights', async () => {
    let preflights = 0
    let peerCalls = 0
    const client = {
      async messagePreflight() {
        preflights += 1
        return { protocol: 1, generation: `gen-${preflights}` }
      },
      async messagePeers() {
        peerCalls += 1
        if (peerCalls === 1) throw new Error('messaging: generation mismatch')
        return {
          generation: 'gen-2',
          peers: [{ run_id: 'run-1', label: 'one', status: 'running' }],
        }
      },
    } as unknown as MessagingClient
    const getHost = createLazyMessagingHost(lazyFactory(client))

    const result = await (await getHost()).peers({ action: 'list' })
    expect(JSON.stringify(result)).toContain('run-1')
    expect(preflights).toBe(2)
    expect(peerCalls).toBe(2)
  })

  it('does not retry a generation mismatch more than once', async () => {
    let preflights = 0
    const client = {
      async messagePreflight() {
        preflights += 1
        return { protocol: 1, generation: `gen-${preflights}` }
      },
      async messagePeers() {
        throw new Error('messaging: generation mismatch')
      },
    } as unknown as MessagingClient
    const getHost = createLazyMessagingHost(lazyFactory(client))

    await expect((await getHost()).peers({ action: 'list' })).rejects.toThrow('generation mismatch')
    expect(preflights).toBe(2)
  })
})
