import { afterEach, beforeEach, describe, expect, it, mock } from 'bun:test'
import * as fs from 'node:fs'
import * as os from 'node:os'
import * as path from 'node:path'
import {
  createChildMessageProvider,
  createHostMessageProvider,
  installAskClaims,
  matchPeerRows,
  isGenerationMismatchError,
  type MessageClient,
} from './message-provider.js'
import { RpcError } from '../client.js'
import { Supervisor } from '../supervisor.js'
import { forgetExternalRuns, findExternalRunById, registerExternalRun } from './run-registry.js'
import { executeMessage, executePeers, type PeerRecord, type ProviderResult } from '../message.js'

it('prefers a sole local label but never breaks a route tie by node', () => {
  const rows: PeerRecord[] = [
    { run_id: 'own', run_ids: ['caller'], node_id: 'a', node: 'Grace' },
    { run_id: 'one', label: 'work', node_id: 'a', node: 'grace', tell_target: 'shared' },
    { run_id: 'two', label: 'work', node_id: 'b', node: 'rocky', tell_target: 'shared' },
  ]
  const resolve = (ref: string, node?: string) => matchPeerRows(rows, ref, 'tell', false, { callerRunId: 'caller', node }).resolution
  expect(resolve('work').runId).toBe('one')
  expect(resolve('work', 'ROCKY').runId).toBe('two')
  expect(resolve('one', 'rocky').match).toBe('none')
  expect(resolve('shared').candidates).toEqual(['one (grace)', 'two (rocky)'])
  rows.push({ run_id: 'three', node: 'GRACE', label: 'work' })
  expect(resolve('work').candidates).toEqual(['one (grace)', 'two (rocky)', 'three (GRACE)'])
})

function fakeClient(overrides: Partial<MessageClient> = {}): MessageClient & {
  send: ReturnType<typeof mock>
  wait: ReturnType<typeof mock>
  reply: ReturnType<typeof mock>
  withdraw: ReturnType<typeof mock>
  resume: ReturnType<typeof mock>
  lastSet: ReturnType<typeof mock>
} {
  const send = mock(async (params: any) => ({ outcome: 'sent', message_id: params.message_id }))
  const wait = mock(async () => ({ outcome: 'replied', reply: { message_id: 'm', from_run_id: 'rt_7', payload: { message: 'OK' } } }))
  const reply = mock(async () => ({ outcome: 'replied' }))
  const withdraw = mock(async () => ({ outcome: 'withdrawn' }))
  const resume = mock(async (params: any) => ({
    run_id: params.run_id,
    label: params.label ?? 'resumed',
    runtime_id: 'rt_77',
    session_id: 'ses_7',
    sentinel_file: params.sentinel_file,
    on_event: params.on_event,
  }))
  const lastSet = mock(async () => {})
  const merged = {
    messageSend: send,
    messageWait: wait,
    messageReply: reply,
    messageWithdraw: withdraw,
    messagePeers: mock(async () => ({
      peers: [
        { run_id: 'supervisor', session: { run_id: 'supervisor', status: 'running' } },
        { run_id: 'rt_7', session: { run_id: 'rt_7', label: 'mesh-a', status: 'done' } },
      ],
    })),
    resume,
    sessionRename: mock(async () => ({ run_id: 'rt_1', label: 'new', previous_label: 'old' })),
    sessionWorkingOn: mock(async (sessionId: any, workingOn: any) => ({ run_id: 'supervisor', working_on: workingOn, working_on_updated_at: 7 })),
    sessionLast: mock(async () => ({ run_id: 'rt_1', label: 'peer', has_record: false, final_output: '' })),
    sessionLastSet: lastSet,
    status: mock(async () => ({ status: 'done', session_id: 'ses_1' })),
    ...overrides,
  }
  return {
    ...merged,
    send: merged.messageSend,
    wait: merged.messageWait,
    reply: merged.messageReply,
    withdraw: merged.messageWithdraw,
    resume: merged.resume,
    lastSet: merged.sessionLastSet,
  } as any
}

function directoryEntries(dir: string): string[] {
  try {
    return fs.readdirSync(dir)
  } catch {
    return []
  }
}

describe('host message provider', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'avenor-provider-'))
  const previousHome = process.env.AVENOR_HOME
  beforeEach(() => {
    process.env.AVENOR_HOME = home
  })
  afterEach(() => {
    if (previousHome === undefined) delete process.env.AVENOR_HOME
    else process.env.AVENOR_HOME = previousHome
  })

  function provider(client: MessageClient) {
    return createHostMessageProvider({
      surface: 'pi-host',
      supervisorId: '/tmp/avenor-provider.sock',
      generation: 'gen-1',
      client,
    })
  }

  it('resolves a shared runtime label to the latest registered turn', async () => {
    const supervisorId = '/tmp/avenor-provider.sock'
    for (const id of ['alias-old', 'alias-new']) fs.mkdirSync(path.join(home, 'runs', id), { recursive: true })
    registerExternalRun({ supervisorId, runId: 'alias-old', label: 'shared', runtimeId: 'rt_shared', sentinelPath: '/old', eventLogPath: '' })
    registerExternalRun({ supervisorId, runId: 'alias-new', label: 'shared', runtimeId: 'rt_shared', sentinelPath: path.join(home, 'runs', 'alias-new', 'sentinel.done'), eventLogPath: '' })
    const client = fakeClient({ status: mock(async () => ({ status: 'running', sentinel_file: path.join(home, 'runs', 'alias-new', 'sentinel.done') })), messagePeers: mock(async () => ({ peers: [{ run_id: 'rt_shared', session: { run_id: 'rt_shared', label: 'shared', status: 'running' } }] })) })
    try {
      expect(await provider(client).resolve('shared')).toMatchObject({ publicRunId: 'alias-new', runId: 'rt_shared' })
    } finally {
      forgetExternalRuns(supervisorId)
    }
  })

  it('does not route an old public turn to a newer live turn sharing its runtime', async () => {
    const supervisorId = '/tmp/avenor-provider.sock'
    const sentinel = path.join(home, 'old-turn.done')
    fs.writeFileSync(sentinel, 'DONE\nSESSION=old-session\n')
    fs.mkdirSync(path.join(home, 'runs', 'old-turn'), { recursive: true })
    registerExternalRun({ supervisorId, runId: 'old-turn', label: 'old', runtimeId: 'rt_shared', sentinelPath: sentinel, eventLogPath: '' })
    const client = fakeClient({ status: mock(async () => ({ status: 'running', sentinel_file: '/tmp/new-turn.done', session_id: 'new-session' })) })
    try {
      await expect(executeMessage(provider(client), { action: 'tell', target: 'old-turn', message: 'hello' })).rejects.toThrow()
      expect(client.send).not.toHaveBeenCalled()
      await expect(executePeers(provider(client), { action: 'last', target: 'old-turn' }))
        .rejects.toMatchObject({ code: 'refused', message: 'turn no longer current for runtime rt_shared' })
      expect(client.sessionLast).not.toHaveBeenCalled()
    } finally {
      forgetExternalRuns(supervisorId)
      fs.rmSync(sentinel, { force: true })
    }
  })

  it('reports a registered turn whose sentinel moved as not live and refuses its resume', async () => {
    const supervisorId = '/tmp/avenor-provider.sock'
    const sentinel = path.join(home, 'moved-turn.done')
    fs.writeFileSync(sentinel, 'DONE\nSESSION=old-session\n')
    fs.mkdirSync(path.join(home, 'runs', 'moved-turn'), { recursive: true })
    registerExternalRun({ supervisorId, runId: 'moved-turn', label: 'moved', runtimeId: 'rt_moved', sentinelPath: sentinel, eventLogPath: '' })
    const client = fakeClient({ status: mock(async () => ({ status: 'running', sentinel_file: '/tmp/newer-turn.done', session_id: 'newer-session' })) })
    try {
      expect(await provider(client).state('rt_moved', 'moved-turn')).toMatchObject({ live: false, resumable: false, status: 'done' })
      await expect(executeMessage(provider(client), { action: 'resume', target: 'moved-turn', message: 'continue' }))
        .rejects.toMatchObject({ code: 'not_resumable' })
    } finally {
      forgetExternalRuns(supervisorId)
      fs.rmSync(sentinel, { force: true })
    }
  })

  it('keeps a moved-sentinel report as unknown when the turn sentinel is unreadable', async () => {
    const supervisorId = '/tmp/avenor-provider.sock'
    const sentinel = path.join(home, 'gone-turn.done')
    fs.mkdirSync(path.join(home, 'runs', 'gone-turn'), { recursive: true })
    registerExternalRun({ supervisorId, runId: 'gone-turn', label: 'gone', runtimeId: 'rt_gone', sentinelPath: sentinel, eventLogPath: '' })
    const client = fakeClient({ status: mock(async () => ({ status: 'running', sentinel_file: '/tmp/newer-turn.done', session_id: 'newer-session' })) })
    try {
      expect(await provider(client).state('rt_gone', 'gone-turn')).toMatchObject({ live: false, resumable: false, status: 'unknown' })
    } finally {
      forgetExternalRuns(supervisorId)
    }
  })

  it('reports a historical turn by the terminal status its sentinel recorded', async () => {
    const supervisorId = '/tmp/avenor-provider.sock'
    for (const [runId, firstLine, expected] of [
      ['failed-turn', 'FAILED', 'failed'],
      ['timeout-turn', 'TIMEOUT', 'timeout'],
      ['killed-turn', 'KILLED', 'killed'],
    ] as const) {
      const sentinel = path.join(home, `${runId}.done`)
      fs.writeFileSync(sentinel, `${firstLine}\nSESSION=old-session\n`)
      fs.mkdirSync(path.join(home, 'runs', runId), { recursive: true })
      registerExternalRun({ supervisorId, runId, label: runId, runtimeId: `rt_${runId}`, sentinelPath: sentinel, eventLogPath: '' })
      const client = fakeClient({ status: mock(async () => ({ status: 'running', sentinel_file: '/tmp/newer-turn.done', session_id: 'newer-session' })) })
      try {
        expect(await provider(client).state(`rt_${runId}`, runId)).toMatchObject({ live: false, resumable: false, status: expected })
      } finally {
        forgetExternalRuns(supervisorId)
        fs.rmSync(sentinel, { force: true })
      }
    }
  })

  it('resolves a shared local runtime to the turn owning the runtime sentinel, not the last inserted', async () => {
    const supervisorId = '/tmp/avenor-provider.sock'
    const oldSentinel = path.join(home, 'local-old.done')
    const newSentinel = path.join(home, 'local-new.done')
    fs.mkdirSync(path.join(home, 'runs', 'local-old'), { recursive: true })
    fs.mkdirSync(path.join(home, 'runs', 'local-new'), { recursive: true })
    const sup = Object.create(Supervisor.prototype) as Supervisor
    ;(sup as any).socketPath = supervisorId
    ;(sup as any).runs = new Map()
    ;(sup as any).aliases = new Map()
    sup.registerResumed({ runId: 'local-old', label: 'lo', runtimeId: 'rt_local', sentinelPath: oldSentinel, eventLogPath: '' })
    sup.registerResumed({ runId: 'local-new', label: 'ln', runtimeId: 'rt_local', sentinelPath: newSentinel, eventLogPath: '' })
    const previousInstance = (Supervisor as any).instance
    ;(Supervisor as any).instance = sup
    const client = fakeClient({
      status: mock(async () => ({ status: 'running', sentinel_file: oldSentinel })),
      messagePeers: mock(async () => ({ peers: [{ run_id: 'rt_local', session: { run_id: 'rt_local', label: 'lo', status: 'running' } }] })),
    })
    try {
      expect(await provider(client).resolve('lo')).toMatchObject({ publicRunId: 'local-old', runId: 'rt_local' })
      const clientMoved = fakeClient({
        status: mock(async () => ({ status: 'running', sentinel_file: '/tmp/nobody-owns-this.done' })),
        messagePeers: mock(async () => ({ peers: [{ run_id: 'rt_local', session: { run_id: 'rt_local', label: 'lo', status: 'running' } }] })),
      })
      await expect(provider(clientMoved).resolve('lo')).rejects.toThrow('turn identity unavailable')
    } finally {
      ;(Supervisor as any).instance = previousInstance
      fs.rmSync(oldSentinel, { force: true })
    }
  })

  it('pins send and last to the resolved turn even if the runtime changes after status', async () => {
    const supervisorId = '/tmp/avenor-provider.sock'
    const sentinel = path.join(home, 'guarded-turn.done')
    fs.mkdirSync(path.join(home, 'runs', 'guarded-turn'), { recursive: true })
    registerExternalRun({ supervisorId, runId: 'guarded-turn', label: 'guarded', runtimeId: 'rt_shared', sentinelPath: sentinel, eventLogPath: '' })
    const sentSentinels: Array<string | undefined> = []
    const send = mock(async (params: any) => {
      sentSentinels.push(params.expected_sentinel_file)
      throw new Error('send refused: turn changed')
    })
    const lastSentinels: Array<string | undefined> = []
    const last = mock(async (_runtime: string, expected?: string) => {
      lastSentinels.push(expected)
      throw new Error('last refused: turn changed')
    })
    const client = fakeClient({ status: mock(async () => ({ status: 'running', sentinel_file: sentinel })), messageSend: send, sessionLast: last })
    try {
      await expect(executeMessage(provider(client), { action: 'tell', target: 'guarded-turn', message: 'hello' })).rejects.toThrow('send refused: turn changed')
      await expect(executeMessage(provider(client), { action: 'ask', target: 'guarded-turn', message: 'hello' })).rejects.toThrow('send refused: turn changed')
      await expect(executePeers(provider(client), { action: 'last', target: 'guarded-turn' })).rejects.toThrow('last refused: turn changed')
      expect(sentSentinels).toEqual([sentinel, sentinel])
      expect(lastSentinels).toEqual([sentinel])
    } finally {
      forgetExternalRuns(supervisorId)
    }
  })

  it('sends a tell as the supervisor with no reply expectation', async () => {
    const client = fakeClient()
    const result = await executeMessage(provider(client), { action: 'tell', target: 'supervisor', message: 'hi' })
    expect(result.outcome).toBe('sent')
    const params = client.send.mock.calls[0][0] as any
    expect(params).toMatchObject({ to_run_id: 'supervisor', generation: 'gen-1', no_reply: true })
    expect(JSON.parse(params.body)).toMatchObject({ from: 'supervisor', from_run_id: 'supervisor', message: 'hi' })
  })

  it('asks with the reply expectation and renders the reply body', async () => {
    const client = fakeClient()
    const result = await executeMessage(provider(client), {
      action: 'ask',
      target: 'supervisor',
      message: 'question',
      timeout_ms: 1000,
    })
    expect(result.outcome).toBe('replied')
    expect(result.reply).toBe('OK')
    const send = client.send.mock.calls[0][0] as any
    expect(JSON.parse(send.body)).toMatchObject({ expects_reply: true, message: 'question' })
    expect(client.wait.mock.calls[0][0]).toMatchObject({ timeout_ms: 1000, generation: 'gen-1' })
  })

  it('exposes the reply route key so the asker can answer the answer', async () => {
    const client = fakeClient({
      messageWait: mock(async () => ({
        outcome: 'replied',
        reply: {
          message_id: 'm',
          from_run_id: 'rt_7',
          payload: { id: 'm.reply', reply_to: 'm', message: 'OK' },
        },
      })),
    })
    const result = await executeMessage(provider(client), {
      action: 'ask',
      target: 'supervisor',
      message: 'question',
    })
    expect(result.replyId).toBe('m.reply')
    expect(result.reply).toBe('OK')
  })

  it('mints the resume id and paths and forwards the idempotency key verbatim', async () => {
    const client = fakeClient()
    const result = await executeMessage(provider(client), {
      action: 'resume',
      target: 'rt_7',
      message: 'again',
      idempotency_key: 'k1',
    })
    expect(result.outcome).toBe('resumed')
    const params = client.resume.mock.calls[0][0] as any
    expect(params.idempotency_key).toBe('k1')
    expect(params.sentinel_file).toContain('sentinel.done')
    expect(params.on_event).toContain('events.log')
    expect(result.sentinelFile).toBe(params.sentinel_file)
    expect(result.onEvent).toBe(params.on_event)
  })

  it('publishes the host turn to the supervisor session', async () => {
    const client = fakeClient()
    const host = provider(client)
    await host.recordLastTurn?.('the answer', 'end_turn', false)
    expect(client.lastSet).toHaveBeenCalledWith('supervisor', 'the answer', 'end_turn', false)
  })

  it('resolves the new label after a rename, and an old-label-shaped public id by ID only', async () => {
    const supervisorId = '/tmp/avenor-provider.sock'
    const client = fakeClient({
      messagePeers: mock(async () => ({
        peers: [{ run_id: 'rt_1', session: { run_id: 'rt_1', label: 'new-name', status: 'done' } }],
      })),
    })
    process.env.AVENOR_HOME = home
    fs.mkdirSync(path.join(home, 'runs', 'old-name'), { recursive: true, mode: 0o700 })
    const host = provider(client)
    expect(await host.resolve('new-name')).toMatchObject({ runId: 'rt_1', label: 'new-name' })
    expect((await host.resolve('old-name')).match).toBe('none')

    registerExternalRun({
      runId: 'old-name',
      label: 'another-run',
      supervisorId,
      sentinelPath: path.join(home, 'runs', 'old-name', 'sentinel.done'),
      eventLogPath: path.join(home, 'runs', 'old-name', 'events.log'),
      runtimeId: 'rt_9',
    })
    try {
      expect(await host.resolve('old-name')).toMatchObject({ runId: 'rt_9', publicRunId: 'old-name' })
    } finally {
      forgetExternalRuns(supervisorId)
    }
  })

  it('lists the peers the broker reports', async () => {
    const client = fakeClient()
    const result = await executePeers(provider(client), { action: 'list' })
    expect(result.text).toBe('')
    expect(result.peers.map(peer => peer.run_id)).toEqual(['supervisor', 'rt_7'])
  })

  it('carries the broker identity of a listing beside the peers', async () => {
    const client = fakeClient({
      messagePeers: mock(async () => ({
        generation: 'gen-host',
        parent_generation: 'gen-parent',
        peers: [
          { run_id: 'rt_1', parent_key: 'rt_1@b1', session: { run_id: 'rt_1', label: 'scout' } },
          { run_id: 'rt_2', session: { run_id: 'rt_2' } },
          // The wire id and the session's id differ here: a key filed under the
          // wire id would attach to a run this listing does not contain.
          { run_id: 'rt_3@b2', parent_key: 'rt_3@b2', session: { run_id: 'rt_3', label: 'scout-b' } },
        ],
      })),
    })
    const listed = await provider(client).peers()
    expect(listed.generation).toBe('gen-host')
    expect(listed.parentGeneration).toBe('gen-parent')
    expect(listed.peers.map(peer => peer.run_id)).toEqual(['rt_1', 'rt_2', 'rt_3'])
    expect(listed.parentKeys).toEqual({ rt_1: 'rt_1@b1', rt_3: 'rt_3@b2' })
  })

  it('refuses resolution when the listing is incomplete, even for a peer it read', async () => {
    const client = fakeClient({
      messagePeers: mock(async () => ({
        peers: [{ run_id: 'rt_7', session: { run_id: 'rt_7', label: 'mesh-a', status: 'done' } }],
        peers_error: 'the broker could not read every peer',
      })),
    })
    const host = provider(client)
    await expect(host.resolve('rt_7')).rejects.toThrow('the peer listing is incomplete')
    await expect(host.resolve('rt_missing')).rejects.toThrow('the peer listing is incomplete')
    const listed = await host.peers()
    expect(listed.peers.map(peer => peer.run_id)).toEqual(['rt_7'])
    expect(listed.detail).toBe('the broker could not read every peer')
  })

  it('refuses a run state read from an incomplete listing, even for a peer it read', async () => {
    const client = fakeClient({
      messagePeers: mock(async () => ({
        peers: [
          { run_id: 'supervisor', session: { run_id: 'supervisor', status: 'running' } },
          { run_id: 'rt_7', session: { run_id: 'rt_7', label: 'mesh-a', status: 'done' } },
        ],
        peers_error: 'the broker could not read every peer',
      })),
    })
    const host = provider(client)
    await expect(host.state('supervisor')).rejects.toThrow('the peer listing is incomplete')
  })

  it('addresses a run a registered branch registered, which has no runtime here', async () => {
    // A hub's control store holds no runtime for a branch's run, so the status
    // verb answers as the real socket does: no such runtime. The broker that
    // adopted the claim is the run's only authority.
    const peerRunId = 'rt_branch@avenor-mcp-42-ab12cd'
    const client = fakeClient({
      status: mock(async (runtimeId?: string) => {
        // The real supervisor writes this sentence with Go's %q. The branch id
        // stays in plain-printable range, where interpolation matches it; ids
        // Go escapes are covered with their wire spellings below.
        throw new RpcError(-32000, `runtime "${runtimeId ?? ''}" not found`)
      }),
      messagePeers: mock(async () => ({
        peers: [
          { run_id: 'supervisor', session: { run_id: 'supervisor', status: 'running' } },
          { run_id: peerRunId, session: { run_id: peerRunId, label: 'branch-target', status: 'running' } },
        ],
      })),
    })
    const host = provider(client)
    expect(await host.state(peerRunId)).toMatchObject({ live: true, resumable: false, status: 'running' })
    expect(await host.resolve(peerRunId)).toMatchObject({ runId: peerRunId, label: 'branch-target' })

    const result = await executeMessage(host, { action: 'tell', target: peerRunId, message: 'hub ping' })
    expect(result.outcome).toBe('sent')
    expect((client.send.mock.calls[0][0] as any).to_run_id).toBe(peerRunId)
  })

  it('keeps a status failure for a run the listing does not hold', async () => {
    const client = fakeClient({
      status: mock(async () => {
        throw new RpcError(-32000, 'runtime "rt_ghost" not found')
      }),
    })
    await expect(provider(client).state('rt_ghost')).rejects.toThrow('runtime "rt_ghost" not found')
  })

  it('reports a registry run\'s terminal sentinel as resumable from its session, whatever the terminal word', async () => {
    // A run that finished before a supervisor restart has no runtime left for
    // the status verb to find, but the registry keeps its terminal sentinel,
    // so the terminal facts answer the call instead of the listing's
    // never-resumable peer facts for the same run id. Resumable follows the
    // session the registry entry carries, the same condition the Go rung
    // reads from the sentinel's session: a supervisor-imposed termination
    // (TIMEOUT, KILLED) with a session is just as resumable as DONE, so the
    // status word never gates it here.
    const supervisorId = '/tmp/avenor-provider.sock'
    const runDir = path.join(home, 'runs', 'run-461')
    fs.mkdirSync(runDir, { recursive: true, mode: 0o700 })
    registerExternalRun({
      runId: 'run-461',
      label: 'mesh-a',
      supervisorId,
      sentinelPath: path.join(runDir, 'sentinel.done'),
      eventLogPath: path.join(runDir, 'events.log'),
      runtimeId: 'rt_9',
      sessionId: 'ses_9',
    })
    try {
      const client = fakeClient({
        status: mock(async () => {
          throw new RpcError(-32000, 'runtime "run-461" not found')
        }),
        messagePeers: mock(async () => ({
          peers: [{ run_id: 'run-461', session: { run_id: 'run-461', label: 'mesh-a', status: 'running' } }],
        })),
      })
      const host = provider(client)
      fs.writeFileSync(path.join(runDir, 'sentinel.done'), 'DONE\n')
      expect(await host.state('run-461')).toMatchObject({ live: false, resumable: true, status: 'done' })
      fs.writeFileSync(path.join(runDir, 'sentinel.done'), 'TIMEOUT\n')
      expect(await host.state('run-461')).toMatchObject({ live: false, resumable: true, status: 'timeout' })
      fs.writeFileSync(path.join(runDir, 'sentinel.done'), 'FAILED\n')
      expect(await host.state('run-461')).toMatchObject({ live: false, resumable: true, status: 'failed' })
      fs.writeFileSync(path.join(runDir, 'sentinel.done'), 'BLOCKED\n')
      expect(await host.state('run-461')).toMatchObject({ live: false, resumable: true, status: 'failed' })
    } finally {
      forgetExternalRuns(supervisorId)
      fs.rmSync(runDir, { recursive: true, force: true })
    }
  })

  it('reports a registry run\'s terminal sentinel as not resumable without a session', async () => {
    // A terminal word alone is not a resume: the Go rung answers resumable
    // only from a non-empty session, so a registry entry without one stays
    // not resumable even when its sentinel settled DONE or KILLED.
    const supervisorId = '/tmp/avenor-provider.sock'
    const runDir = path.join(home, 'runs', 'run-463')
    fs.mkdirSync(runDir, { recursive: true, mode: 0o700 })
    registerExternalRun({
      runId: 'run-463',
      label: 'mesh-c',
      supervisorId,
      sentinelPath: path.join(runDir, 'sentinel.done'),
      eventLogPath: path.join(runDir, 'events.log'),
      runtimeId: 'rt_11',
    })
    try {
      const client = fakeClient({
        status: mock(async () => {
          throw new RpcError(-32000, 'runtime "run-463" not found')
        }),
        messagePeers: mock(async () => ({
          peers: [{ run_id: 'run-463', session: { run_id: 'run-463', label: 'mesh-c', status: 'running' } }],
        })),
      })
      const host = provider(client)
      fs.writeFileSync(path.join(runDir, 'sentinel.done'), 'DONE\n')
      expect(await host.state('run-463')).toMatchObject({ live: false, resumable: false, status: 'done' })
      fs.writeFileSync(path.join(runDir, 'sentinel.done'), 'KILLED\n')
      expect(await host.state('run-463')).toMatchObject({ live: false, resumable: false, status: 'killed' })
    } finally {
      forgetExternalRuns(supervisorId)
      fs.rmSync(runDir, { recursive: true, force: true })
    }
  })

  it('reports an in-process resumed run\'s terminal sentinel after its runtime is reaped', async () => {
    // A run resumed through this provider registers into the in-process
    // Supervisor instance, never the persisted external registry, so the
    // state fallback must read the instance's run the same way resolve does.
    // Once the runtime is reaped, the status verb answers only its absence
    // failure and the run's terminal sentinel answers instead of the
    // listing's never-resumable peer facts for the same run id.
    const supervisorId = '/tmp/avenor-provider.sock'
    const runDir = path.join(home, 'runs', 'run-465')
    fs.mkdirSync(runDir, { recursive: true, mode: 0o700 })
    const adopted = Supervisor.adoptTestInstance('avenor', supervisorId)
    const sup = adopted.supervisor
    sup.registerResumed({
      runId: 'run-465',
      label: 'mesh-r',
      sentinelPath: path.join(runDir, 'sentinel.done'),
      eventLogPath: path.join(runDir, 'events.log'),
      runtimeId: 'rt_465',
      sessionId: 'ses_465',
    })
    try {
      const client = fakeClient({
        status: mock(async () => {
          throw new RpcError(-32000, 'runtime "run-465" not found')
        }),
        messagePeers: mock(async () => ({
          peers: [{ run_id: 'run-465', session: { run_id: 'run-465', label: 'mesh-r', status: 'running' } }],
        })),
      })
      const host = provider(client)
      fs.writeFileSync(path.join(runDir, 'sentinel.done'), 'DONE\n')
      expect(await host.state('run-465')).toMatchObject({ live: false, resumable: true, status: 'done' })
      fs.writeFileSync(path.join(runDir, 'sentinel.done'), 'TIMEOUT\n')
      expect(await host.state('run-465')).toMatchObject({ live: false, resumable: true, status: 'timeout' })
    } finally {
      adopted.restore()
      fs.rmSync(runDir, { recursive: true, force: true })
    }
  })

  it('keeps the absence error when a registry run holds no terminal sentinel', async () => {
    // The registry entry alone is not an answer: a sentinel the call cannot
    // read, or one that has not reached a terminal status, leaves the run's
    // absence error standing rather than inventing terminal facts — even when
    // the entry carries a session, since a session never makes a non-terminal
    // rung an answer.
    const supervisorId = '/tmp/avenor-provider.sock'
    const runDir = path.join(home, 'runs', 'run-462')
    fs.mkdirSync(runDir, { recursive: true, mode: 0o700 })
    registerExternalRun({
      runId: 'run-462',
      label: 'mesh-b',
      supervisorId,
      sentinelPath: path.join(runDir, 'sentinel.done'),
      eventLogPath: path.join(runDir, 'events.log'),
      runtimeId: 'rt_10',
      sessionId: 'ses_10',
    })
    try {
      const client = fakeClient({
        status: mock(async () => {
          throw new RpcError(-32000, 'runtime "run-462" not found')
        }),
        // The listing holds no such run, so the fall-through has nothing to
        // answer with and the original error survives.
        messagePeers: mock(async () => ({
          peers: [
            { run_id: 'supervisor', session: { run_id: 'supervisor', status: 'running' } },
            { run_id: 'rt_7', session: { run_id: 'rt_7', label: 'mesh-a', status: 'done' } },
          ],
        })),
      })
      await expect(provider(client).state('run-462')).rejects.toThrow('runtime "run-462" not found')
      fs.writeFileSync(path.join(runDir, 'sentinel.done'), 'RUNNING\n')
      await expect(provider(client).state('run-462')).rejects.toThrow('runtime "run-462" not found')
      fs.writeFileSync(path.join(runDir, 'sentinel.done'), '')
      await expect(provider(client).state('run-462')).rejects.toThrow('runtime "run-462" not found')
    } finally {
      forgetExternalRuns(supervisorId)
      fs.rmSync(runDir, { recursive: true, force: true })
    }
  })

  it('keeps the status error when the listing read fails on a genuine absence answer', async () => {
    // The listing's own failure is never the answer either: the call keeps the
    // absence error it started with instead of trading it for a transport one.
    const client = fakeClient({
      status: mock(async () => {
        throw new RpcError(-32000, 'runtime "rt_ghost" not found')
      }),
      messagePeers: mock(async () => {
        throw new Error('connect ENOENT /tmp/avenor.sock')
      }),
    })
    await expect(provider(client).state('rt_ghost')).rejects.toThrow('runtime "rt_ghost" not found')
  })

  it('keeps the status error when a partial listing holds the run', async () => {
    // A partial listing is not an answer either: even a peer it did read may be
    // shadowed by one it missed, so the absence error the call started with is
    // the outcome rather than facts from the partial set.
    const peerRunId = 'rt_branch@avenor-mcp-42-ab12cd'
    const client = fakeClient({
      status: mock(async () => {
        throw new RpcError(-32000, `runtime "${peerRunId}" not found`)
      }),
      messagePeers: mock(async () => ({
        peers: [{ run_id: peerRunId, session: { run_id: peerRunId, label: 'branch-target', status: 'running' } }],
        peers_error: 'the broker could not read every peer',
      })),
    })
    await expect(provider(client).state(peerRunId)).rejects.toThrow('runtime "rt_branch@avenor-mcp-42-ab12cd" not found')
  })

  it('keeps a status failure that is not the absence answer, even when the listing holds the run', async () => {
    const peerRunId = 'rt_branch@avenor-mcp-42-ab12cd'
    const listing = mock(async () => ({
      peers: [
        { run_id: 'supervisor', session: { run_id: 'supervisor', status: 'running' } },
        { run_id: peerRunId, session: { run_id: peerRunId, label: 'branch-target', status: 'running' } },
      ],
    }))
    // A denial is the supervisor's own refusal, not an absence: answering it
    // from the listing would report a run the supervisor declined to describe.
    const denied = fakeClient({
      status: mock(async () => {
        throw new RpcError(-32000, 'permission denied', { code: 'not_permitted' })
      }),
      messagePeers: listing,
    })
    await expect(provider(denied).state(peerRunId)).rejects.toThrow('permission denied')

    // A transport failure carries no control verb answer at all.
    const transport = fakeClient({
      status: mock(async () => {
        throw new Error('connect ENOENT /tmp/avenor.sock')
      }),
      messagePeers: listing,
    })
    await expect(provider(transport).state(peerRunId)).rejects.toThrow('connect ENOENT /tmp/avenor.sock')

    // An absence answer naming another runtime is not this run's answer.
    const other = fakeClient({
      status: mock(async () => {
        throw new RpcError(-32000, 'runtime "rt_someone_else" not found')
      }),
      messagePeers: listing,
    })
    await expect(provider(other).state(peerRunId)).rejects.toThrow('rt_someone_else')

    // A sentence that matches the absence answer but carries a different wire
    // code is not the absence answer: only the supervisor's server failure is.
    const wrongCode = fakeClient({
      status: mock(async () => {
        throw new RpcError(-32601, 'runtime "rt_branch@avenor-mcp-42-ab12cd" not found')
      }),
      messagePeers: listing,
    })
    await expect(provider(wrongCode).state(peerRunId)).rejects.toThrow('runtime "rt_branch@avenor-mcp-42-ab12cd" not found')
  })

  it('recognizes the absence answer Go renders with %q for an id carrying quotes and a backslash', async () => {
    const peerRunId = 'rt_a"b\\c'
    const client = fakeClient({
      // The supervisor builds this sentence with fmt.Errorf("runtime %q not found"),
      // so the id arrives Go-quoted rather than interpolated.
      status: mock(async () => {
        throw new RpcError(-32000, 'runtime "rt_a\\"b\\\\c" not found')
      }),
      messagePeers: mock(async () => ({
        peers: [{ run_id: peerRunId, session: { run_id: peerRunId, label: 'branch-target', status: 'running' } }],
      })),
    })
    expect(await provider(client).state(peerRunId)).toMatchObject({ live: true, resumable: false, status: 'running' })
  })

  // Ids a broker permits that Go's %q escapes differently from admission.Quote.
  // The wire spelling is what the supervisor's fmt.Errorf("runtime %q not found")
  // produces, character for character.
  const goQuotedIds: Array<[name: string, runId: string, wireMessage: string]> = [
    ['a C0 control', 'rt_\u0001ctl', 'runtime "rt_\\x01ctl" not found'],
    ['a bell and a vertical tab', 'rt_\u0007bel\u000bvt', 'runtime "rt_\\abel\\vvt" not found'],
    ['an escape and a delete', 'rt_\u001b\u007f', 'runtime "rt_\\x1b\\x7f" not found'],
    ['a no-break space', 'rt_\u00a0nbsp', 'runtime "rt_\\u00a0nbsp" not found'],
    ['an astral format character', 'rt_\u{e0021}tag', 'runtime "rt_\\U000e0021tag" not found'],
  ]
  for (const [name, runId, wireMessage] of goQuotedIds) {
    it(`recognizes the absence answer Go renders for ${name}`, async () => {
      const client = fakeClient({
        status: mock(async () => {
          throw new RpcError(-32000, wireMessage)
        }),
        messagePeers: mock(async () => ({
          peers: [{ run_id: runId, session: { run_id: runId, label: 'branch-target', status: 'running' } }],
        })),
      })
      expect(await provider(client).state(runId)).toMatchObject({ live: true, resumable: false, status: 'running' })
    })
  }

  it('keeps a status failure whose id is escaped some other way than Go renders it', async () => {
    // The admission Quote spelling of a C0 control is `\u0001`; Go's %q writes
    // `\x01`. Only the sentence the supervisor actually produces is the
    // absence answer, so the escaped-any-other-way text stays this call's error.
    const runId = 'rt_\u0001ctl'
    const client = fakeClient({
      status: mock(async () => {
        throw new RpcError(-32000, 'runtime "rt_\\u0001ctl" not found')
      }),
      messagePeers: mock(async () => ({
        peers: [{ run_id: runId, session: { run_id: runId, label: 'branch-target', status: 'running' } }],
      })),
    })
    await expect(provider(client).state(runId)).rejects.toThrow('rt_\\u0001ctl')
  })

  it('lets a stale generation from the listing read out, so the surface can retry with a fresh one', async () => {
    const peerRunId = 'rt_branch@avenor-mcp-42-ab12cd'
    const client = fakeClient({
      status: mock(async (runtimeId?: string) => {
        throw new RpcError(-32000, `runtime "${runtimeId ?? ''}" not found`)
      }),
      messagePeers: mock(async () => {
        throw new RpcError(-32000, 'messaging: generation mismatch', {
          code: 'generation-mismatch',
          wire_code: 'generation-mismatch',
        })
      }),
    })
    const error = await provider(client).state(peerRunId).catch(err => err)
    expect(isGenerationMismatchError(error)).toBe(true)
  })

  it('refuses resolution on an incomplete listing and preserves the transport detail', async () => {
    const client = fakeClient({
      messagePeers: mock(async () => ({
        peers: [{ run_id: 'rt_7', session: { run_id: 'rt_7', label: 'mesh-a', status: 'done' } }],
        peers_error: 'the broker could not read every peer: dial http://10.0.0.1:9/private/endpoint failed',
      })),
    })
    const host = provider(client)
    await expect(host.resolve('rt_7')).rejects.toThrow(
      'the peer listing is incomplete: the broker could not read every peer: dial http://10.0.0.1:9/private/endpoint failed',
    )
    const listed = await host.peers()
    expect(listed.detail).toBe('the broker could not read every peer: dial http://10.0.0.1:9/private/endpoint failed')
  })

  it('returns a rejected host send as the transport outcome, not a refusal', async () => {
    const client = fakeClient({
      messageSend: mock(async () => {
        throw new RpcError(-32000, 'messaging: generation mismatch', {
          code: 'generation-mismatch',
          outcome: 'not-sent',
          wire_code: 'generation-mismatch',
        })
      }),
    })
    const result = await executeMessage(provider(client), { action: 'tell', target: 'supervisor', message: 'hi' })
    expect(result.outcome).toBe('not-sent')
    expect(result.text).toBe('message "av1.test.1" not sent to "supervisor"; nothing is pending'.replace('av1.test.1', result.messageId ?? ''))
  })

  it('reports a reply transport failure as not-sent and leaves the ask claimable', async () => {
    const pending = new Map([['ask-1', { from_run_id: 'rt_7', message_id: 'ask-1' }]])
    const client = fakeClient({
      messageReply: mock(async () => {
        throw new RpcError(-32000, 'messaging: target unavailable', {
          code: 'target-unavailable',
          outcome: 'not-sent',
          wire_code: 'target-unavailable',
        })
      }),
    })
    const host = createHostMessageProvider({
      surface: 'pi-host',
      supervisorId: '/tmp/avenor-provider.sock',
      generation: 'gen-1',
      client,
      pendingAsks: pending,
      pollGeneration: () => 1,
    })
    const result = await executeMessage(host, { action: 'reply', reply_to: 'ask-1', message: 'OK' })
    expect(result.outcome).toBe('not-sent')
    expect(result.text).toBe('reply to "ask-1" was not sent; nothing is pending')
    expect(pending.has('ask-1')).toBe(true)
  })

  it('sends an unclaimed reply with an empty to_run_id for the broker to resolve', async () => {
    const client = fakeClient({
      messageReply: mock(async () => ({ outcome: 'sent' })),
    })
    const host = createHostMessageProvider({
      surface: 'pi-host',
      supervisorId: '/tmp/avenor-provider.sock',
      generation: 'gen-1',
      client,
    })
    const result = await executeMessage(host, { action: 'reply', reply_to: 'tell-1', message: 'OK' })
    expect(result.outcome).toBe('sent')
    expect(client.messageReply).toHaveBeenCalledWith(
      expect.objectContaining({ to_run_id: '', message_id: 'tell-1', correlation_id: 'tell-1' }),
    )
  })

  it('reports a fence-capacity withdrawal as possibly-pending', async () => {
    const client = fakeClient({
      messageWithdraw: mock(async () => {
        throw new RpcError(-32000, 'messaging: fence capacity', {
          code: 'edge-absent',
          outcome: 'edge-absent',
          wire_code: 'fence-capacity',
        })
      }),
    })
    const result = await executeMessage(provider(client), { action: 'withdraw', message_id: 'av1.w.1' })
    expect(result.outcome).toBe('possibly-pending')
    expect(result.text).toBe('ask "av1.w.1" may still be pending; retry avenor_message action="withdraw" message_id="av1.w.1"')
  })

  it('lets the broker decide whether the inbox can take a busy reply', async () => {
    for (const outcome of ['sent', 'timed-out', 'replied']) {
      const client = fakeClient({
        messageWait: mock(async () => ({ outcome, message_id: 'm', picked_up: true, target_status: 'running' })),
      })
      const result = await executeMessage(provider(client), {
        action: 'ask', target: 'supervisor', message: 'question', timeout_ms: 5000, return_if_busy: true,
      })
      expect(client.wait.mock.calls[0][0]).toMatchObject({ timeout_ms: 5000, return_if_busy: true })
      expect(result.outcome).toBe(outcome)
      if (outcome === 'sent') expect(result.text).toMatch(/busy.*message.*withdraw/)
      if (outcome === 'timed-out') expect(result.text).toMatch(/picked up.*running/)
      expect(client.withdraw).not.toHaveBeenCalled()
    }
  })

  it('keeps the ask open when the wait ends without a reply', async () => {
    const client = fakeClient({
      messageWait: mock(async () => ({ outcome: 'timed-out', message_id: 'm' })),
    })
    const result = await executeMessage(provider(client), {
      action: 'ask',
      target: 'supervisor',
      message: 'question',
      timeout_ms: 50,
    })
    expect(result.outcome).toBe('timed-out')
    expect(client.withdraw).not.toHaveBeenCalled()
  })

  it('keeps the ask open when the tool call aborts', async () => {
    const client = fakeClient({
      messageWait: mock((_params: Parameters<MessageClient['messageWait']>[0]) => new Promise<never>(() => {})),
    })
    const controller = new AbortController()
    const pending = executeMessage(provider(client), {
      action: 'ask',
      target: 'supervisor',
      message: 'question',
      timeout_ms: 10_000,
    }, { signal: controller.signal })
    controller.abort(new Error('cancelled'))
    const result = await pending
    expect(result.outcome).toBe('possibly-pending')
    expect(client.withdraw).not.toHaveBeenCalled()
  })

  it('renders a reply payload without message as the full envelope', async () => {
    const client = fakeClient({
      messageWait: mock(async () => ({
        outcome: 'replied',
        message_id: 'm',
        reply: { message_id: 'm', from_run_id: 'rt_7', payload: { result: 'opaque' } },
      })),
    })
    const result = await executeMessage(provider(client), { action: 'ask', target: 'supervisor', message: 'question' })
    expect(result.reply).toBe('{"from_run_id":"rt_7","message_id":"m","payload":{"result":"opaque"}}')
  })

  it('renders a null or empty payload as the full envelope, not as an empty reply', async () => {
    for (const [payload, rendered] of [
      [null, '{"from_run_id":"rt_7","message_id":"m","payload":null}'],
      ['', '{"from_run_id":"rt_7","message_id":"m","payload":""}'],
    ] as const) {
      const client = fakeClient({
        messageWait: mock(async () => ({
          outcome: 'replied',
          message_id: 'm',
          reply: { message_id: 'm', from_run_id: 'rt_7', payload },
        })),
      })
      const result = await executeMessage(provider(client), { action: 'ask', target: 'supervisor', message: 'question' })
      expect(result.reply).toBe(rendered)
    }
  })

  it('fills the public run id when a label resolves by runtime id', async () => {
    const supervisorId = '/tmp/avenor-provider.sock'
    fs.mkdirSync(path.join(home, 'runs', 'run-42'), { recursive: true, mode: 0o700 })
    registerExternalRun({
      runId: 'run-42',
      label: 'mesh-a',
      supervisorId,
      sentinelPath: path.join(home, 'runs', 'run-42', 'sentinel.done'),
      eventLogPath: path.join(home, 'runs', 'run-42', 'events.log'),
      runtimeId: 'rt_7',
    })
    try {
      const host = provider(fakeClient())
      expect(await host.resolve('mesh-a')).toMatchObject({ runId: 'rt_7', publicRunId: 'run-42', label: 'mesh-a' })
      const last = await executePeers(host, { action: 'last', target: 'mesh-a' })
      expect(last.last?.run_id).toBe('run-42')
      expect(last.last?.runtime_id).toBe('rt_7')
    } finally {
      forgetExternalRuns(supervisorId)
    }
  })

  it('reports a finished sentinel as resumable when there is no session', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'avenor-sentinel-'))
    try {
      const sentinelFile = path.join(dir, 'sentinel.done')
      fs.writeFileSync(sentinelFile, 'DONE\nSESSION_ID=ses_1\n')
      const client = fakeClient({
        status: mock(async () => ({ status: 'ended', sentinel_file: sentinelFile })),
      })
      expect(await provider(client).state('run-1')).toMatchObject({ live: false, resumable: true, status: 'done' })
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })

  it('refuses a finished sentinel whose status is not resumable', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'avenor-sentinel-'))
    try {
      const sentinelFile = path.join(dir, 'sentinel.done')
      fs.writeFileSync(sentinelFile, 'TIMEOUT\nSESSION_ID=ses_1\n')
      const client = fakeClient({
        status: mock(async () => ({ status: 'ended', sentinel_file: sentinelFile })),
      })
      expect(await provider(client).state('run-1')).toMatchObject({ live: false, resumable: false, status: 'done' })
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })

  it('keeps a resumed registration when the status read fails', async () => {
    const supervisorId = '/tmp/avenor-provider.sock'
    const runDir = path.join(home, 'runs', 'resumed-1')
    fs.mkdirSync(runDir, { recursive: true, mode: 0o700 })
    const client = fakeClient({
      status: mock(async () => {
        throw new Error('status unavailable')
      }),
    })
    const host = provider(client)
    try {
      await host.registerResumed?.({
        outcome: 'resumed',
        runId: 'resumed-1',
        label: 'again',
        runtimeId: 'rt_9',
        sentinelFile: path.join(runDir, 'sentinel.done'),
        onEvent: path.join(runDir, 'events.log'),
      })
      expect(findExternalRunById(supervisorId, 'resumed-1')).toBeDefined()
    } finally {
      forgetExternalRuns(supervisorId)
      fs.rmSync(runDir, { recursive: true, force: true })
    }
  })

  it('restores an ask only under the poll generation that claimed it', async () => {
    let generation = 1
    const pending = new Map([['ask-1', { from_run_id: 'rt_7', message_id: 'ask-1' }]])
    const host = createHostMessageProvider({
      surface: 'pi-host',
      supervisorId: '/tmp/avenor-provider.sock',
      generation: 'gen-1',
      client: fakeClient(),
      pendingAsks: pending,
      pollGeneration: () => generation,
    })
    expect(host.claimAsk?.('ask-1')).toBe('rt_7')
    host.restoreAsk?.('ask-1', 'rt_7')
    expect(pending.has('ask-1')).toBe(true)
    expect(host.claimAsk?.('ask-1')).toBe('rt_7')
    generation = 2
    host.restoreAsk?.('ask-1', 'rt_7')
    expect(pending.has('ask-1')).toBe(false)
  })

  it('releases a claim the surface owns once the reply is accepted', async () => {
    const pending = new Map([['ask-1', { from_run_id: 'rt_7', message_id: 'ask-1' }]])
    // A surface that keeps claims across provider rebuilds installs its own map.
    const surfaceClaims: Map<string, { asker: string, generation: number }> = new Map()
    let claimedWhileSending = -1
    const client = fakeClient({
      messageReply: mock(async () => {
        claimedWhileSending = surfaceClaims.size
        return { outcome: 'replied' }
      }),
    })
    const host = createHostMessageProvider({
      surface: 'pi-host',
      supervisorId: '/tmp/avenor-provider.sock',
      generation: 'gen-1',
      client,
      pendingAsks: pending,
      pollGeneration: () => 0,
    })
    installAskClaims(host, surfaceClaims, pending, () => 0)

    const result = await executeMessage(host, { action: 'reply', reply_to: 'ask-1', message: 'answer' })

    expect(result.outcome).toBe('replied')
    expect(claimedWhileSending).toBe(1)
    expect(surfaceClaims.size).toBe(0)
  })

  it('releases the claim when a late reply reports sent', async () => {
    // The fallback path delivered the answer even though the edge was gone, so
    // the claim must still be released on `sent`: a retained claim would make
    // a retry re-send the answer.
    const pending = new Map([['ask-1', { from_run_id: 'rt_7', message_id: 'ask-1' }]])
    const surfaceClaims: Map<string, { asker: string, generation: number }> = new Map()
    const client = fakeClient({
      messageReply: mock(async () => ({ outcome: 'sent' })),
    })
    const host = createHostMessageProvider({
      surface: 'pi-host',
      supervisorId: '/tmp/avenor-provider.sock',
      generation: 'gen-1',
      client,
      pendingAsks: pending,
      pollGeneration: () => 0,
    })
    installAskClaims(host, surfaceClaims, pending, () => 0)

    const result = await executeMessage(host, { action: 'reply', reply_to: 'ask-1', message: 'answer' })

    expect(result.outcome).toBe('sent')
    expect(surfaceClaims.size).toBe(0)
  })

  it('reads a plain error naming a generation mismatch as stale', () => {
    expect(isGenerationMismatchError(new Error('messaging: generation mismatch'))).toBe(true)
    expect(isGenerationMismatchError(new Error('some other error'))).toBe(false)
  })

  it('removes the run directory a failed resume created', async () => {
    const freshHome = fs.mkdtempSync(path.join(os.tmpdir(), 'avenor-resume-fail-'))
    process.env.AVENOR_HOME = freshHome
    try {
      const client = fakeClient({
        resume: mock(async () => {
          throw new Error('resume refused')
        }),
      })
      await expect(
        executeMessage(provider(client), { action: 'resume', target: 'rt_7', message: 'again' }),
      ).rejects.toThrow()
      expect(directoryEntries(path.join(freshHome, 'runs'))).toEqual([])
    } finally {
      process.env.AVENOR_HOME = home
      fs.rmSync(freshHome, { recursive: true, force: true })
    }
  })

  it('registers a successful resume and runs the surface hook', async () => {
    const supervisorId = '/tmp/avenor-provider.sock'
    const onResumed = mock((_result: ProviderResult) => {})
    const host = createHostMessageProvider({
      surface: 'pi-host',
      supervisorId,
      generation: 'gen-1',
      client: fakeClient(),
      onResumed,
    })
    let runId: string | undefined
    try {
      const result = await executeMessage(host, { action: 'resume', target: 'rt_7', message: 'again' })
      runId = result.runId
      expect(onResumed).toHaveBeenCalledTimes(1)
      const resumed = onResumed.mock.calls[0][0]
      expect(resumed).toMatchObject({ outcome: 'resumed', runId: result.runId })
      expect(findExternalRunById(supervisorId, result.runId ?? '')).toBeDefined()
    } finally {
      forgetExternalRuns(supervisorId)
      if (runId) fs.rmSync(path.join(home, 'runs', runId), { recursive: true, force: true })
    }
  })
})

describe('child message provider', () => {
  function childBroker(overrides: Record<string, unknown> = {}) {
    return {
      tell: mock(async () => ({ outcome: 'sent', messageId: 'm' })),
      ask: mock(async () => ({ outcome: 'replied', messageId: 'm', reply: 'OK' })),
      reply: mock(async () => ({ outcome: 'replied', messageId: 'm' })),
      withdraw: mock(async () => ({ outcome: 'withdrawn' })),
      peers: mock(async () => ({
        peers: [
          { run_id: 'supervisor', label: 'main', status: 'running' },
          { run_id: 'rt_2', label: 'mesh-a', status: 'done' },
        ],
      })),
      rename: mock(async () => ({ outcome: 'renamed', runId: 'rt_2', label: 'new', previousLabel: 'mesh-a' })),
      last: mock(async () => ({ outcome: 'sent', label: 'mesh-a', hasRecord: true, finalOutput: 'OK', stopReason: 'end_turn' })),
      ...overrides,
    } as any
  }

  it('delivers once to a live parent inbox despite a more recent ended sibling', async () => {
    const broker = childBroker({
      peers: async () => ({ projected: true, peers: [
        { run_id: 'child', conversation_id: 'child', run_ids: ['rt_child'], spawn_parents: { rt_child: { conversation_id: 'host' } } },
        { run_id: 'host', conversation_id: 'host', run_ids: ['hub', 'ended-sibling'], tell_target: 'hub', status: 'ended' },
      ] }),
    })
    const child = createChildMessageProvider({ surface: 'pi-child', runId: 'rt_child', broker })
    await executeMessage(child, { action: 'tell', target: 'parent', message: 'update' })
    expect(broker.tell).toHaveBeenCalledTimes(1)
    expect(broker.tell).toHaveBeenCalledWith('hub', 'update', expect.any(String))
  })

  it('reports a parent that ends between resolution and the state read as unavailable', async () => {
    const caller = { run_id: 'child', conversation_id: 'child', run_ids: ['rt_child'], spawn_parents: { rt_child: { conversation_id: 'host' } } }
    const host = { run_id: 'host', conversation_id: 'host', run_ids: ['hub'], status: 'running' }
    const broker = childBroker({
      peers: async (target?: string) => ({ projected: true, peers: [caller, target ? { ...host, status: 'ended' } : { ...host, tell_target: 'hub' }] }),
    })
    const child = createChildMessageProvider({ surface: 'pi-child', runId: 'rt_child', broker })
    await expect(executeMessage(child, { action: 'tell', target: 'parent', message: 'update' }))
      .rejects.toMatchObject({ code: 'target_unavailable' })
    expect(broker.tell).not.toHaveBeenCalled()
  })

  it('resolves a peer by runtime id and by label', async () => {
    const child = createChildMessageProvider({ surface: 'pi-child', runId: 'rt_child', broker: childBroker() })
    expect((await child.resolve('rt_2'))).toMatchObject({ runId: 'rt_2', label: 'mesh-a', match: 'unique' })
    expect((await child.resolve('mesh-a'))).toMatchObject({ runId: 'rt_2', match: 'unique' })
    expect((await child.resolve('ghost')).match).toBe('none')
  })

  it('is never resumable and denies a resume defensively', async () => {
    const child = createChildMessageProvider({ surface: 'pi-child', runId: 'rt_child', broker: childBroker() })
    expect((await child.state('rt_2')).resumable).toBe(false)
    await expect(child.resume({ target: 'rt_2', message: 'x' })).rejects.toMatchObject({ code: 'not_permitted' })
  })

  it('classifies a peer row through the shared peer facts translation', async () => {
    // The classification is the shared one (Go's messaging.PeerRunFacts), so a
    // blocked peer reports failed and not live, and the terminal statuses fold
    // the same way here as on the host path.
    const broker = childBroker({
      peers: async () => ({
        peers: [
          { run_id: 'rt_2', label: 'mesh-a', status: 'blocked' },
          { run_id: 'rt_3', label: 'mesh-b', status: 'ended' },
        ],
      }),
    })
    const child = createChildMessageProvider({ surface: 'pi-child', runId: 'rt_child', broker })
    expect(await child.state('rt_2')).toEqual({ live: false, resumable: false, status: 'failed' })
    expect(await child.state('rt_3')).toEqual({ live: false, resumable: false, status: 'done' })
  })

  it('the child provider publishes through its inherited broker', async () => {
    const broker = childBroker({
      updateWorkingOn: mock(async (workingOn: string) => ({ outcome: 'updated', runId: 'rt_child', workingOn })),
    })
    const child = createChildMessageProvider({ surface: 'pi-child', runId: 'rt_child', broker })
    const result = await child.updateWorkingOn('Wiring the dsh parity')
    expect(result).toMatchObject({ outcome: 'updated', runId: 'rt_child', workingOn: 'Wiring the dsh parity' })
    expect(broker.updateWorkingOn).toHaveBeenCalledWith('Wiring the dsh parity')
  })

  it('claims a pending ask once and passes the asker to the broker', async () => {
    const pending = new Map([['ask-1', { from_run_id: 'supervisor', message_id: 'ask-1' }]])
    const broker = childBroker()
    const child = createChildMessageProvider({
      surface: 'pi-child',
      runId: 'rt_child',
      broker,
      pendingAsks: pending,
    })
    const result = await executeMessage(child, { action: 'reply', reply_to: 'ask-1', message: 'answer' })
    expect(result.outcome).toBe('replied')
    expect(broker.reply).toHaveBeenCalledWith('supervisor', 'ask-1', 'answer')
    expect(pending.has('ask-1')).toBe(false)
  })

  it('releases the surface claim when the child reply reports sent', async () => {
    // Observing the claims map, not pendingAsks: claimAsk already removed the
    // row from pendingAsks, so only the release on `sent` proves the claim
    // path consumed the late delivery.
    const pending = new Map([['ask-1', { from_run_id: 'supervisor', message_id: 'ask-1' }]])
    const claims = new Map<string, { asker: string, generation: number }>()
    const broker = childBroker({ reply: mock(async () => ({ outcome: 'sent', messageId: 'ask-1' })) })
    const child = createChildMessageProvider({
      surface: 'pi-child',
      runId: 'rt_child',
      broker,
      pendingAsks: pending,
    })
    installAskClaims(child, claims, pending, () => 0)

    const result = await executeMessage(child, { action: 'reply', reply_to: 'ask-1', message: 'answer' })

    expect(result.outcome).toBe('sent')
    expect(claims.size).toBe(0)
  })

  it('refuses resolution and state when the listing is incomplete, even for a peer it read', async () => {
    const child = createChildMessageProvider({
      surface: 'pi-child',
      runId: 'rt_child',
      broker: childBroker({
        peers: mock(async () => ({
          peers: [{ run_id: 'rt_2', label: 'mesh-a', status: 'done' }],
          detail: 'the broker could not read every peer',
        })),
      }),
    })
    await expect(child.resolve('rt_2')).rejects.toThrow('the peer listing is incomplete')
    await expect(child.resolve('ghost')).rejects.toThrow('the peer listing is incomplete')
    await expect(child.state('rt_2')).rejects.toThrow('the peer listing is incomplete')
    await expect(child.state('ghost')).rejects.toThrow('the peer listing is incomplete')
  })
})

describe('working-on blurb writes', () => {
  it('the host provider publishes the supervisor blurb through the owner connection', async () => {
    const client = fakeClient()
    const host = createHostMessageProvider({ surface: 'pi-host', supervisorId: '/tmp/avenor-provider.sock', generation: 'gen-1', client })
    const result = await host.updateWorkingOn('Verifying the peers feed')
    expect(result).toMatchObject({ outcome: 'updated', runId: 'supervisor', workingOn: 'Verifying the peers feed' })
    expect(client.sessionWorkingOn).toHaveBeenCalledWith('', 'Verifying the peers feed')
  })

  it('an empty blurb reports cleared with no stamp', async () => {
    const client = fakeClient({
      sessionWorkingOn: mock(async () => ({ run_id: 'supervisor', working_on: '', working_on_updated_at: 0 })),
    })
    const host = createHostMessageProvider({ surface: 'pi-host', supervisorId: '/tmp/avenor-provider.sock', generation: 'gen-1', client })
    const result = await host.updateWorkingOn('')
    expect(result).toMatchObject({ outcome: 'cleared', runId: 'supervisor', workingOn: '' })
  })

  it('an authority refusal keeps its typed code', async () => {
    const client = fakeClient({
      sessionWorkingOn: mock(async () => {
        throw new RpcError(-32000, 'the control owner may publish only the supervisor session\u2019s working-on blurb', { code: 'not_permitted' })
      }),
    })
    const host = createHostMessageProvider({ surface: 'pi-host', supervisorId: '/tmp/avenor-provider.sock', generation: 'gen-1', client })
    await expect(host.updateWorkingOn('x')).rejects.toMatchObject({ code: 'not_permitted' })
  })

})
