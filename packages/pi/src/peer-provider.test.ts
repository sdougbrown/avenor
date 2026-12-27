import { describe, expect, test } from 'bun:test'
import { createChildMessageProvider, executeMessage, executePeers, type MessageProvider, type ChildBroker, type PeerRecord, type PeersProviderResult } from '@dougbots/avenor-core'
import { combinePeerProviders } from './peer-provider.js'

function provider(id: string, rows: PeerRecord[], sent: string[], detail?: string, identity?: Omit<PeersProviderResult, 'peers' | 'detail'>): MessageProvider {
  const broker = {
    peers: async () => ({ peers: rows, detail, ...identity }),
    tell: async (target: string) => { sent.push(`${id}:${target}`); return { outcome: 'sent' as const } },
    ask: async () => ({ outcome: 'timed-out', messageId: `${id}-ask` }),
    reply: async () => ({ outcome: 'replied' }),
    withdraw: async messageId => { sent.push(`${id}:withdraw:${messageId}`); return { outcome: 'withdrawn' } },
    rename: async () => ({ outcome: 'renamed' }),
    updateWorkingOn: async workingOn => {
      sent.push(`${id}:working_on:${workingOn}`)
      return { outcome: workingOn === '' ? ('cleared' as const) : ('updated' as const), workingOn }
    },
    last: async target => ({ outcome: 'sent', hasRecord: true, finalOutput: `${id}:${target}` }),
  } satisfies ChildBroker
  return createChildMessageProvider({ surface: 'pi-child', runId: id, broker })
}

test('combined names resolve across providers and exact IDs take precedence', async () => {
  const sent: string[] = []
  const p = combinePeerProviders(provider('local', [{ run_id: 'child', label: 'scout' }], sent), provider('central', [{ run_id: 'remote', label: 'child' }], sent))
  const r = await p.resolve('child')
  await p.tell(r.routeKey ?? r.runId, 'hello', r.publicRunId)
  expect(sent).toEqual(['local:child'])
  expect((await p.resolve('scout')).match).toBe('unique')
})

test('duplicate names and IDs remain ambiguous without identity equivalence', async () => {
  const sent: string[] = []
  const a = provider('local', [{ run_id: 'same', label: 'scout' }], sent)
  const b = provider('central', [{ run_id: 'same', label: 'scout' }], sent)
  const p = combinePeerProviders(a, b)
  expect((await p.resolve('same')).match).toBe('ambiguous')
  expect((await p.resolve('scout')).match).toBe('ambiguous')
  expect(sent).toEqual([])
})

describe('one broker incarnation lists a run to the session once', () => {
  const hostRows = [
    { run_id: 'supervisor' },
    { run_id: 'rt_1', label: 'scout' },
    { run_id: 'pi-peer', label: 'poo-skills' },
    { run_id: 'pi-unlisted', label: 'ghost' },
  ]
  const parentKeys = { supervisor: 'supervisor@b1', rt_1: 'rt_1@b1', 'pi-peer': 'pi-peer', 'pi-unlisted': 'pi-unlisted' }
  const centralRows = [
    { run_id: 'supervisor', label: 'root' },
    { run_id: 'supervisor@b1' },
    { run_id: 'rt_1@b1', label: 'scout' },
    { run_id: 'pi-peer', label: 'poo-skills' },
  ]
  const build = (centralGeneration: string, sent: string[]) => combinePeerProviders(
    provider('local', hostRows, sent, undefined, { generation: 'h', parentKeys, parentGeneration: 'g1' }),
    provider('central', centralRows, sent, undefined, { generation: centralGeneration }),
  )
  async function tell(p: MessageProvider, ref: string) {
    const r = await p.resolve(ref)
    expect(r.match).toBe('unique')
    await p.tell(r.routeKey ?? r.runId, 'hi')
  }

  test('a run the host read back from central is listed once and routes to central', async () => {
    const sent: string[] = []
    const p = build('g1', sent)
    await tell(p, 'poo-skills')
    await tell(p, 'pi-peer')
    expect(sent).toEqual(['central:pi-peer', 'central:pi-peer'])
  })

  test('a host run routes through its label and through the key its parent accepted', async () => {
    const sent: string[] = []
    const p = build('g1', sent)
    await tell(p, 'scout')
    await tell(p, 'rt_1@b1')
    expect(sent).toEqual(['local:rt_1', 'local:rt_1'])
  })

  test('a qualified key and a row central never listed each reach their own host row', async () => {
    const sent: string[] = []
    const p = build('g1', sent)
    await tell(p, 'supervisor@b1')
    await tell(p, 'ghost')
    expect(sent).toEqual(['local:supervisor', 'local:pi-unlisted'])
  })

  test('a row a host run and a central run share stays listed twice', async () => {
    const p = build('g1', [])
    const listed = (await p.peers()).peers.map(row => row.run_id)
    expect(listed.sort()).toEqual(['pi-peer', 'pi-unlisted', 'rt_1', 'supervisor', 'supervisor'])
  })

  test('a bare id both brokers list stays ambiguous', async () => {
    expect((await build('g1', []).resolve('supervisor')).match).toBe('ambiguous')
  })

  test('a listing from another parent generation collapses nothing', async () => {
    expect((await build('g2', []).resolve('poo-skills')).match).toBe('ambiguous')
  })
})

test('combined peers use central conversation capabilities instead of the linked raw row', async () => {
  const sent: string[] = []
  const p = combinePeerProviders(
    provider('local', [{ run_id: 'rt_1', label: 'outdated' }], sent, undefined, { parentGeneration: 'g1', parentKeys: { rt_1: 'rt_1@branch' } }),
    provider('central', [{ run_id: 'conv-a', conversation_id: 'conv-a', label: 'scout', run_ids: ['rt_1@branch'], tell_target: null, last_message_target: 'archive' }], sent, undefined, { generation: 'g1', projected: true }),
  )
  expect((await executePeers(p, {})).peers.map(row => row.run_id)).toEqual(['conv-a'])
  expect((await executePeers(p, { action: 'last', target: 'scout' })).text).toContain('central:archive')
  for (const target of ['scout', 'rt_1@branch', 'outdated', 'rt_1']) {
    await expect(executeMessage(p, { action: 'tell', target, message: 'hi' })).rejects.toMatchObject({ code: 'unknown_target' })
  }
  expect(sent).toEqual([])
})

test('a label match routes to the authority whose row carried that label', async () => {
  const sent: string[] = []
  // Both authorities list the same run id under different labels, so the id alone
  // does not name which of them the label picked.
  const p = combinePeerProviders(
    provider('local', [{ run_id: 'X', label: 'bar' }], sent),
    provider('central', [{ run_id: 'X', label: 'foo' }], sent),
  )
  const r = await p.resolve('foo')
  expect(r.match).toBe('unique')
  // `runId` stays the authority's own id, so a consumer that reports it reports
  // something a reader can act on; only the route key is opaque.
  expect(r.runId).toBe('X')
  expect(r.routeKey).not.toBe(r.runId)
  await p.tell(r.routeKey ?? r.runId, 'hello')
  expect(sent).toEqual(['central:X'])
})

test('resume routes to the resolved authority, not to the caller-visible id', async () => {
  const local = provider('local', [{ run_id: 'rt_1', label: 'child' }], [])
  let resumedIn: string | undefined
  local.resume = async req => { resumedIn = `local:${req.target}`; return { outcome: 'sent', runId: 'rt_1' } }
  const p = combinePeerProviders(local, provider('central', [], []))
  const r = await p.resolve('child')
  expect(r.runId).toBe('rt_1')
  expect(r.routeKey).not.toBe(r.runId)
  await p.resume({ target: r.routeKey ?? r.runId, message: 'go' })
  expect(resumedIn).toBe('local:rt_1')
})

test('a central match resolves from the listing already fetched, without a second lookup', async () => {
  let listings = 0
  const broker = {
    // A second read of the same snapshot is the regression, so fail on one rather
    // than count fetches: an outcome a caller can see, not a mirrored mechanism.
    peers: async () => {
      listings++
      if (listings > 1) throw new Error('resolved the same target twice')
      return { peers: [{ run_id: 'remote', label: 'scout' }] }
    },
    tell: async () => ({ outcome: 'sent' as const }),
    ask: async () => ({ outcome: 'timed-out' }),
    reply: async () => ({ outcome: 'replied' }),
    withdraw: async () => ({ outcome: 'withdrawn' }),
    rename: async () => ({ outcome: 'renamed' }),
    updateWorkingOn: async workingOn => ({ outcome: workingOn === '' ? ('cleared' as const) : ('updated' as const), workingOn }),
    last: async () => ({ outcome: 'sent' }),
  } satisfies ChildBroker
  const central = createChildMessageProvider({ surface: 'pi-child', runId: 'central', broker })
  const p = combinePeerProviders(() => null, central)
  const r = await p.resolve('scout')
  expect(r.runId).toBe('remote')
})

test('a blurb publish routes to the writing surface itself, never the host', async () => {
  const sent: string[] = []
  const local = provider('local', [], sent)
  const central = provider('central', [], sent)

  const both = combinePeerProviders(local, central)
  await both.updateWorkingOn('Sweeping the test matrix')
  expect(sent).toEqual(['central:working_on:Sweeping the test matrix'])
})

test('rename routes to the authority that owns the session', async () => {
  const sent: string[] = []
  const local = provider('local', [], sent)
  const central = provider('central', [], sent)
  central.rename = async req => { sent.push(`central:${req.sessionId}`); return { outcome: 'renamed', label: req.name } }
  local.rename = async req => { sent.push(`local:${req.sessionId}`); return { outcome: 'renamed', label: req.name } }

  const both = combinePeerProviders(local, central)
  // A run id with no session binding is the caller's own identity, so central owns it.
  await both.rename({ name: 'x' })
  expect(sent).toEqual(['central:undefined'])

  // A session this host runs is renamed through the host, which owns its record.
  await both.rename({ sessionId: 'ses_local', name: 'x' })
  expect(sent).toEqual(['central:undefined', 'local:ses_local'])

  // With no host provider bound there is nobody who can own another session.
  const centralOnly = combinePeerProviders(() => null, central)
  const refusal = (() => { try { centralOnly.rename({ sessionId: 'ses_other', name: 'x' }) } catch (error) { return error } })() as { code?: string }
  expect(refusal.code).toBe('not_permitted')
})

test('resume tracking follows the provider that executed the resume', async () => {
  const local = provider('local', [{ run_id: 'rt_1', label: 'child' }], [])
  const central = provider('central', [], [])
  const tracked: string[] = []
  local.onResumed = result => { tracked.push(`local:${result.runId}`) }
  local.registerResumed = async () => { tracked.push('local:registered') }
  central.onResumed = result => { tracked.push(`central:${result.runId}`) }
  central.registerResumed = async () => { tracked.push('central:registered') }
  local.resume = async req => ({ outcome: 'sent', runId: req.target })

  const p = combinePeerProviders(local, central)
  const r = await p.resolve('child')
  const resumed = await p.resume({ target: r.routeKey ?? r.runId, message: 'go' })
  p.onResumed?.(resumed)
  await p.registerResumed?.(resumed)
  expect(tracked).toEqual(['local:rt_1', 'local:registered'])
})

test('incomplete remote listings cannot fall back to a local match', async () => {
  const p = combinePeerProviders(provider('local', [{ run_id: 'child' }], []), provider('central', [], [], 'offline'))
  await expect(p.resolve('child')).rejects.toThrow('incomplete')
})


test('a combined ask forwards every option to the owning provider', async () => {
  const remote = provider('central', [{ run_id: 'remote' }], [])
  const asked: unknown[] = []
  remote.ask = async (...args) => { asked.push(args); return { outcome: 'sent' } }
  const p = combinePeerProviders(provider('local', [], []), remote)
  const r = await p.resolve('remote')
  const { signal } = new AbortController()
  await p.ask(r.routeKey ?? r.runId, 'question', { timeoutMs: 5000, signal, returnIfBusy: true })
  expect(asked).toEqual([['remote', 'question', { timeoutMs: 5000, signal, returnIfBusy: true, publicRunId: undefined }]])
})

test('withdrawals retain the sending provider and refuse unknown ownership', async () => {
  const sent: string[] = []
  const p = combinePeerProviders(provider('local', [{ run_id: 'child' }], sent), provider('central', [{ run_id: 'remote' }], sent))
  const r = await p.resolve('remote')
  await p.ask(r.routeKey ?? r.runId, 'question')
  await p.withdraw('central-ask')
  expect(sent).toEqual(['central:withdraw:central-ask'])
  expect(() => p.withdraw('unknown')).toThrow('does not own')
})

test('transport errors refuse resolution even with an exact local ID', async () => {
  const remote = provider('central', [], [])
  remote.peers = async () => { throw new Error('connection lost') }
  const p = combinePeerProviders(provider('local', [{ run_id: 'child' }], []), remote)
  await expect(p.resolve('child')).rejects.toThrow('connection lost')
})

test('reply claims restore through their original provider', async () => {
  const local = provider('local', [], [])
  const central = provider('central', [], [])
  const pending = new Map([['ask', 'sender']])
  central.claimAsk = id => { const sender = pending.get(id); pending.delete(id); return sender }
  central.restoreAsk = (id, sender) => { pending.set(id, sender) }
  central.reply = async (id, message, sender) => ({ outcome: 'replied', reply: `${id}:${sender}:${message}` })
  const p = combinePeerProviders(local, central)
  expect(p.claimAsk?.('ask')).toBe('sender')
  p.restoreAsk?.('ask', 'sender')
  expect(p.claimAsk?.('ask')).toBe('sender')
  expect((await p.reply('ask', 'answer', 'sender')).reply).toBe('ask:sender:answer')
})

// A reply with no local claim — a tell this surface never received an ask for
// — forwards to the central broker, which routes it back to the tell's sender.
test('an unclaimed reply forwards to the central broker instead of throwing', async () => {
  const centralReplies: Array<{ id: string; message: string; asker?: string }> = []
  const local = provider('local', [], [])
  const central = provider('central', [], [])
  central.reply = async (id, message, asker) => {
    centralReplies.push({ id, message, asker })
    return { outcome: 'sent', messageId: id }
  }
  const p = combinePeerProviders(local, central)
  const result = await p.reply('tell-x', 'ack', undefined)
  expect(result.outcome).toBe('sent')
  expect(centralReplies).toEqual([{ id: 'tell-x', message: 'ack', asker: undefined }])
})

test('colliding inbound claims are restored without selecting an identity', () => {
  const local = provider('local', [], [])
  const central = provider('central', [], [])
  const restored: string[] = []
  for (const p of [local, central]) {
    p.claimAsk = () => p.caller().runId
    p.restoreAsk = (_id, sender) => { restored.push(sender) }
  }
  const p = combinePeerProviders(local, central)
  expect(() => p.claimAsk?.('same')).toThrow('multiple identities')
  expect(restored).toEqual(['local', 'central'])
})

test('a public local run ID remains addressable alongside central peers', async () => {
  const local = provider('local', [{ run_id: 'rt_1', label: 'child' }], [])
  local.resolve = async ref => ({ runId: 'rt_1', publicRunId: 'run-public', label: 'child', match: 'unique' })
  const p = combinePeerProviders(local, provider('central', [], []))
  expect((await p.resolve('run-public')).match).toBe('unique')
})

test('in-flight resolution keeps its authority when a local supervisor is replaced', async () => {
  const sent: string[] = []
  const first = provider('first', [{ run_id: 'child' }], sent)
  const second = provider('second', [{ run_id: 'child' }], sent)
  const listing = Promise.withResolvers<{ peers: Array<{ run_id: string }> }>()
  first.peers = () => listing.promise
  let active: MessageProvider | null = first
  const p = combinePeerProviders(() => active, provider('central', [], sent))
  const pending = p.resolve('child')
  active = second
  listing.resolve({ peers: [{ run_id: 'child' }] })
  const old = await pending
  const current = await p.resolve('child')
  await p.tell(old.routeKey ?? old.runId, 'old')
  await p.tell(current.routeKey ?? current.runId, 'new')
  expect(sent).toEqual(['first:child', 'second:child'])
})

test('peers last exposes actual central and local runtime IDs with public run identity intact', async () => {
  const { peersTool } = await import('@dougbots/avenor-core')
  const local = provider('local', [{ run_id: 'rt_1', label: 'child' }], [])
  local.resolve = async () => ({ runId: 'rt_1', publicRunId: 'run-public', label: 'child', match: 'unique' })
  const p = combinePeerProviders(local, provider('central', [{ run_id: 'central', label: 'self-name' }], []))
  const self = await peersTool({ action: 'last', target: 'self' }, p)
  expect(self.last?.runtime_id).toBe('central')
  expect(self.last?.run_id).toBe('central')
  const child = await peersTool({ action: 'last', target: 'child' }, p)
  expect(child.last?.runtime_id).toBe('rt_1')
  expect(child.last?.run_id).toBe('run-public')
})

test('state-denial text identifies the runtime instead of its internal routing key', async () => {
  const { messageTool } = await import('@dougbots/avenor-core')
  const local = provider('local', [{ run_id: 'rt_1', label: 'child' }], [])
  local.resolve = async () => ({ runId: 'rt_1', publicRunId: 'run-public', label: 'child', match: 'unique' })
  local.state = async () => ({ live: false, resumable: false, status: 'done' })
  const p = combinePeerProviders(local, provider('central', [], []))
  const error = await messageTool({ action: 'tell', target: 'child', message: 'hello' }, p).catch(error => error)
  expect(error.message).toContain('rt_1')
  expect(error.message).not.toContain('[0,')
})

test('projected host provider retains parent_key ties so central deduplicates shared peers', async () => {
  const { createHostMessageProvider } = await import('@dougbots/avenor-core')
  const sent: string[] = []
  const host = createHostMessageProvider({
    surface: 'pi-host',
    supervisorId: 'sup-1',
    generation: 'local-gen',
    client: {
      messagePeers: async () => ({
        generation: 'local-gen',
        parent_generation: 'g1',
        peers: [{ run_id: 'rt_1', parent_key: 'rt_1@branch', session: { run_id: 'rt_1', label: 'scout' } }],
        conversations: [{
          conversation_id: 'conv-local',
          kind: 'child',
          label: 'scout',
          tell_target: 'rt_1',
          last_message_target: 'rt_1',
          run_ids: ['rt_1'],
        }],
      }),
    } as never,
  })
  const central = provider(
    'central',
    [{
      run_id: 'conv-hub',
      conversation_id: 'conv-hub',
      label: 'scout',
      run_ids: ['rt_1@branch'],
      tell_target: 'rt_1@branch',
      last_message_target: 'rt_1@branch',
    }],
    sent,
    undefined,
    { generation: 'g1', projected: true },
  )
  const p = combinePeerProviders(host, central)
  expect((await executePeers(p, {})).peers.map(row => row.run_id)).toEqual(['conv-hub'])
  await executeMessage(p, { action: 'tell', target: 'scout', message: 'hello' })
  expect(sent).toEqual(['central:rt_1@branch'])
})

test('projected host provider resolves resume on live and ended conversations', async () => {
  const { createHostMessageProvider } = await import('@dougbots/avenor-core')
  const host = createHostMessageProvider({
    surface: 'pi-host',
    supervisorId: 'sup-1',
    generation: 'local-gen',
    client: {
      messagePeers: async () => ({
        generation: 'local-gen',
        peers: [
          { run_id: 'rt_live', session: { run_id: 'rt_live', label: 'live-worker' } },
          { run_id: 'rt_ended', session: { run_id: 'rt_ended', label: 'ended-worker' } },
          { run_id: 'rt_quiet', session: { run_id: 'rt_quiet', label: 'quiet-worker' } },
        ],
        conversations: [
          {
            conversation_id: 'conv-live',
            kind: 'child',
            label: 'live-worker',
            tell_target: 'rt_live',
            last_message_target: 'rt_live',
            run_ids: ['rt_live'],
          },
          {
            conversation_id: 'conv-ended',
            kind: 'child',
            label: 'ended-worker',
            status: 'ended',
            tell_target: null,
            last_message_target: 'rt_ended',
            run_ids: ['rt_ended'],
          },
          {
            conversation_id: 'conv-quiet',
            kind: 'child',
            label: 'quiet-worker',
            status: 'ended',
            tell_target: null,
            last_message_target: null,
            run_ids: ['rt_quiet'],
          },
        ],
      }),
    } as never,
  })
  const live = await host.resolve('conv-live', 'resume')
  expect(live.match).toBe('unique')
  expect(live.runId).toBe('rt_live')

  const ended = await host.resolve('conv-ended', 'resume')
  expect(ended.match).toBe('unique')
  expect(ended.runId).toBe('rt_ended')

  const quiet = await host.resolve('conv-quiet', 'resume')
  expect(quiet.match).toBe('unique')
  expect(quiet.runId).toBe('rt_quiet')

  // Tell on an ended conversation still refuses (nil tell_target).
  const endedTell = await host.resolve('conv-ended', 'tell')
  expect(endedTell.match).toBe('none')
})

test('projected child provider resolves its own run id through run_ids membership', async () => {
  const sent: string[] = []
  const selfProvider = provider(
    'child-1',
    [{
      run_id: 'conv-self',
      conversation_id: 'conv-self',
      label: 'my-session',
      run_ids: ['child-1', 'child-1@branch'],
      tell_target: 'child-1',
      last_message_target: 'child-1',
    }],
    sent,
    undefined,
    { generation: 'g1', projected: true },
  )
  const resolved = await selfProvider.resolve('child-1', 'tell')
  expect(resolved.match).toBe('unique')
  expect(resolved.runId).toBe('child-1')
  expect(resolved.publicRunId).toBe('conv-self')
})
