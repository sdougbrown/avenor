import * as fs from 'node:fs'
import { randomUUID } from 'node:crypto'

import type {
  Client,
  MessageInbound,
  MessagePeersParams,
  MessagePeersResult,
  MessageSendResult,
  MessageWaitResult,
  MessageWithdrawResult,
  ResumeResult,
  SessionLastResult,
  SessionRenameResult,
  SessionWorkingOnResult,
} from '../client.js'
import { RpcError } from '../client.js'
import { decodePeerRecords } from '../broker-http.js'
import { ensureRunPaths } from '../paths.js'
import { Supervisor, retainLiveIdentity, type RunInfo } from '../supervisor.js'
import { goQuote, newMsgID, type MessageOutcome } from '../messaging-text.js'
import { peersOnNode, sameNode, TargetUnavailableError, ToolError } from '../message.js'
import { isResumableSentinel, isTerminalSentinel, sentinelStatus, translate } from '../run-state.js'
import { findExternalRunById, listExternalRuns, registerExternalRun } from './run-registry.js'
import { resumableFromSession } from './sentinel-status.js'
import type {
  MessageProvider,
  MessageSurface,
  PeerRecord,
  PeersProviderResult,
  ProviderResult,
  RenameRequest,
  Resolution,
  RunFacts,
} from './message.js'

/** The control-client surface a host provider needs, narrowed for testability. */
export interface MessageClient {
  messageSend(params: {
    to_run_id: string
    message_id: string
    generation: string
    body: string
    no_reply?: boolean
    expected_sentinel_file?: string
  }): Promise<MessageSendResult>
  messageWait(params: {
    message_id: string
    generation: string
    timeout_ms?: number
    return_if_busy?: boolean
  }): Promise<MessageWaitResult>
  messageReply(params: {
    to_run_id: string
    message_id: string
    correlation_id?: string
    body: string
  }): Promise<MessageSendResult>
  messageWithdraw(params: { message_id: string; generation: string }): Promise<MessageWithdrawResult>
  messagePeers(params: MessagePeersParams): Promise<MessagePeersResult>
  resume(params: {
    run_id: string
    target: string
    message: string
    label?: string
    idempotency_key?: string
    sentinel_file?: string
    on_event?: string
  }): Promise<ResumeResult>
  sessionRename(sessionId: string, name: string): Promise<SessionRenameResult>
  sessionWorkingOn(sessionId: string, workingOn: string): Promise<SessionWorkingOnResult>
  sessionLast(runtimeId: string, expectedSentinelFile?: string): Promise<SessionLastResult>
  sessionLastSet(
    runtimeId: string,
    finalOutput: string,
    stopReason: string,
    truncated: boolean,
  ): Promise<void>
  status(runtimeId?: string): Promise<Record<string, unknown>>
}

/** One route's answer from a child surface's inherited broker. */
export interface ChildBroker extends Partial<import('../group.js').GroupProvider> {
  tell(targetRunId: string, message: string, messageId: string): Promise<ProviderResult>
  ask(
    targetRunId: string,
    message: string,
    messageId: string,
    timeoutMs?: number,
    signal?: AbortSignal,
    returnIfBusy?: boolean,
  ): Promise<ProviderResult>
  reply(askerRunId: string | undefined, inboundAskId: string, message: string): Promise<ProviderResult>
  withdraw(messageId: string): Promise<ProviderResult>
  peers(target?: string): Promise<PeersProviderResult>
  rename(req: RenameRequest): Promise<ProviderResult>
  updateWorkingOn(workingOn: string): Promise<ProviderResult>
  last(runId: string): Promise<ProviderResult>
}

export interface PendingAsk {
  from_run_id: string
  message_id: string
}

export const SUPERVISOR_RUN_ID = 'supervisor'

function firstNonEmpty(...values: Array<string | undefined>): string {
  for (const value of values) {
    if (value) return value
  }
  return ''
}

/**
 * Exact identity wins over a route target, which wins over a display label.
 * Historical run IDs identify self but are not addresses for other peers.
 *
 * A row unit is the run id plus the label a caller may have typed. Two rows
 * carrying the same run id are ambiguous, never first-wins: two authorities can
 * mint the same id, and equal ids do not prove equal identity.
 *
 * `row` is the row the resolution names, and it is the only way a caller holding
 * rows from several authorities learns which one matched: two of them can list
 * the same run id, so the id alone does not say.
 */
export function matchPeerRows<T extends PeerRecord>(
  records: readonly T[], ref: string, operation?: 'tell' | 'last' | 'resume', self = false,
  { node, callerRunId }: { node?: string; callerRunId?: string } = {},
): { resolution: Resolution; row?: T } {
  const rows = node ? peersOnNode(records, node) : records
  const exact = rows.filter(row => row.run_id === ref || (self && row.run_ids?.includes(ref)))
  const targets = exact.length ? exact : rows.filter(row => row.tell_target === ref || row.last_message_target === ref)
  let matches = targets.length || self ? targets : rows.filter(row => row.label === ref)
  if (!node && !targets.length && matches.length > 1) {
    const caller: Pick<PeerRecord, 'node_id' | 'node'> = {}
    for (const row of rows) {
      if (!row.self && !(callerRunId && (row.run_id === callerRunId || row.run_ids?.includes(callerRunId)))) continue
      caller.node_id ||= row.node_id
      caller.node ||= row.node
    }
    const local = matches.filter(row => sameNode(caller, row))
    if (local.length === 1) matches = local
  }
  if (matches.length > 1) {
    const candidates = matches.map(row => row.node ? `${row.run_id} (${row.node})` : row.run_id)
    return { resolution: { runId: '', match: 'ambiguous', candidates } }
  }
  const row = matches[0]
  if (!row) return { resolution: { runId: '', match: 'none' } }
  let runId = row.run_id
  if (row.conversation_id && operation) {
    const target = operation === 'last'
      ? row.last_message_target
      : operation === 'resume'
        ? row.tell_target || row.last_message_target || (row.run_ids?.length === 1 ? row.run_ids[0] : null)
        : row.tell_target
    if (!target) return { row, resolution: { runId: '', match: 'none' } }
    runId = target
  }
  return { row, resolution: { runId, label: firstNonEmpty(row.label, ref), match: 'unique', ...(row.conversation_id && operation ? { publicRunId: row.conversation_id } : {}) } }
}

/** Strip the RPC framing so a model sees the control server's own sentence. */
function rpcText(error: RpcError): string {
  return error.message.replace(/^rpc error \[-?\d+\]: /, '')
}

function controlCode(error: unknown): string | undefined {
  if (!(error instanceof RpcError) || error.data === null || typeof error.data !== 'object') return undefined
  const code = (error.data as Record<string, unknown>).code
  return typeof code === 'string' && code ? code : undefined
}

function controlOutcome(error: unknown): string | undefined {
  if (!(error instanceof RpcError) || error.data === null || typeof error.data !== 'object') return undefined
  const outcome = (error.data as Record<string, unknown>).outcome
  return typeof outcome === 'string' && outcome ? outcome : undefined
}

function controlWireCode(error: unknown): string | undefined {
  if (!(error instanceof RpcError) || error.data === null || typeof error.data !== 'object') return undefined
  const code = (error.data as Record<string, unknown>).wire_code
  return typeof code === 'string' && code ? code : undefined
}

/** The broker rejected a receive because the caller's generation is stale. */
export function isGenerationMismatchError(error: unknown): boolean {
  if (error instanceof RpcError) {
    const data = error.data as Record<string, unknown> | null | undefined
    if (data?.code === 'generation-mismatch' || data?.wire_code === 'generation-mismatch') return true
  }
  return error instanceof Error && /generation mismatch/i.test(error.message)
}

/**
 * Matches Go's `statusReportsNoRuntime`: true only for the supervisor's absence
 * answer for this exact runtime, so a refusal or a transport failure stays the
 * caller's error. The sentence is rendered with `goQuote` because the
 * supervisor formats the id with Go's `%q`.
 */
export function statusReportsNoRuntime(error: unknown, runId: string): boolean {
  if (!(error instanceof RpcError) || error.code !== -32000) return false
  // The code answers the question the sentence was standing in for, so a
  // supervisor that sends it is believed whatever its message says.
  if (controlCode(error) === 'runtime_not_found') {
    const runtimeId = (error.data as Record<string, unknown>).runtime_id
    return typeof runtimeId !== 'string' || runtimeId === runId
  }
  // An older supervisor sends only the sentence, and stays matched until both
  // sides are released together.
  return rpcText(error) === runtimeNotFoundMessage(runId)
}

/** The sentence the supervisor answers for a runtime it does not run. */
export function runtimeNotFoundMessage(runId: string): string {
  return `runtime ${goQuote(runId)} not found`
}


/** Reject an abort exactly the way fetch does, so the ask cleanup path runs. */
function raceAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return promise
  if (signal.aborted) return Promise.reject(signal.reason ?? new Error('aborted'))
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(signal.reason ?? new Error('aborted'))
    signal.addEventListener('abort', onAbort, { once: true })
    promise.then(
      value => {
        signal.removeEventListener('abort', onAbort)
        resolve(value)
      },
      error => {
        signal.removeEventListener('abort', onAbort)
        reject(error)
      },
    )
  })
}

const ROUTER_CODES = new Set([
  'ambiguous_name',
  'invalid_action',
  'invalid_name',
  'invalid_request',
  'invalid_working_on',
  'not_permitted',
  'not_resumable',
  'refused',
  'target_not_terminal',
  'unknown_target',
  'unsupported_action',
  'wrong_action_for_state',
])

/** Map an authority failure onto the router's typed code, or a refusal. */
function authorityError(error: unknown): Error {
  if (error instanceof RpcError) {
    const code = controlCode(error)
    if (code && ROUTER_CODES.has(code)) return new ToolError(code, rpcText(error))
    return new ToolError('refused', rpcText(error))
  }
  return error instanceof Error ? error : new Error(String(error))
}

/**
 * Classify one broker peer row into the facts the router gates on. The Go
 * providers share this translation through `messaging.PeerRunFacts`: a peer row
 * carries no session and no sentinel, so the run is never resumable from here —
 * the supervisor that spawned it owns a resume.
 */
export function peerFacts(peer: PeerRecord | undefined): RunFacts {
  const translation = translate(peer?.status ?? '', '')
  return { live: !translation.turnComplete, resumable: false, status: translation.status }
}

/** Read one sentinel file's status word, or undefined when the file is unreadable. */
async function readSentinelStatus(filePath: string): Promise<string | undefined> {
  try {
    const content = (await fs.promises.readFile(filePath, 'utf-8')).trim()
    return (content.split('\n')[0] ?? '').trim().toUpperCase()
  } catch {
    return undefined
  }
}

/**
 * Read one sentinel file's terminal result word, or undefined when the file is
 * unreadable or holds a status that is not terminal. The mapping is
 * `sentinelStatus`, the one the status surface answers from too.
 */
async function terminalSentinelStatus(filePath: string): Promise<string | undefined> {
  const status = await readSentinelStatus(filePath)
  if (!status || !isTerminalSentinel(status)) return undefined
  return sentinelStatus(status)
}

async function sentinelResumable(filePath: string): Promise<boolean> {
  const status = await readSentinelStatus(filePath)
  return status !== undefined && isResumableSentinel(status)
}

export function peerRecords(peers: MessagePeersResult): PeerRecord[] {
  return peerListing(peers).peers
}

// peerListing maps the wire rows and collects the parent keys in the same pass, so
// a key travels with the row it belongs to instead of with that row's index.
// `parent_key` stays off PeerRecord: that record is the peers tool result, which
// mirrors the Go contract field for field.
function peerListing(peers: MessagePeersResult): PeersProviderResult {
  const parentKeys: Record<string, string> = {}
  for (const peer of peers.peers ?? []) {
    const session = peer.session
    const decoded = session !== null && typeof session === 'object'
      ? (session as Record<string, unknown>)
      : undefined
    const runId = typeof decoded?.run_id === 'string' && decoded.run_id ? decoded.run_id : peer.run_id
    if (peer.parent_key) parentKeys[runId] = peer.parent_key
  }
  const withParentKeys = Object.keys(parentKeys).length > 0 ? { parentKeys } : {}
  if (peers.conversations !== undefined) {
    return { peers: decodePeerRecords(peers.conversations, true, true), projected: true, ...withParentKeys }
  }
  const rows: PeerRecord[] = []
  for (const peer of peers.peers ?? []) {
    const session = peer.session
    const decoded = session !== null && typeof session === 'object'
      ? (session as Record<string, unknown>)
      : undefined
    const record: PeerRecord = {
      run_id: typeof decoded?.run_id === 'string' && decoded.run_id ? decoded.run_id : peer.run_id,
    }
    for (const key of ['label', 'kind', 'status', 'backend', 'model', 'dir', 'repo', 'session_id', 'parent_run_id'] as const) {
      const value = decoded?.[key]
      if (typeof value === 'string' && value) record[key] = value
    }
    if (decoded?.pending_permission === true) record.pending_permission = true
    if (Array.isArray(decoded?.groups) && decoded.groups.every(g => typeof g === 'string')) record.groups = decoded.groups
    if (typeof decoded?.working_on === 'string' && decoded.working_on) record.working_on = decoded.working_on
    if (typeof decoded?.working_on_updated_at === 'number' && decoded.working_on_updated_at > 0) {
      record.working_on_updated_at = decoded.working_on_updated_at
    }
    rows.push(record)
  }
  return { peers: rows, ...withParentKeys }
}

export interface HostProviderOptions {
  surface: MessageSurface
  supervisorId: string
  generation: string
  client: MessageClient
  /** The pending inbound asks the surface's poll fills; absent = no inbound. */
  pendingAsks?: Map<string, PendingAsk>
  /** The poll generation a restore is scoped to, so a restart cannot resurrect an ask. */
  pollGeneration?: () => number
  /** Runs after a successful resume registration; the surface's own tracking. */
  onResumed?: (result: ProviderResult) => void | Promise<void>
}

export type AskClaims = Map<string, { asker: string, generation: number }>

/** Install the claim/restore pair both factories share, so a restart cannot resurrect a stale ask. */
export function installAskClaims(
  provider: MessageProvider,
  claims: AskClaims,
  pendingAsks: Map<string, PendingAsk>,
  pollGeneration: (() => number) | undefined,
): void {
  provider.claimAsk = (messageId: string) => {
    const ask = pendingAsks.get(messageId)
    if (!ask) return undefined
    pendingAsks.delete(messageId)
    claims.set(messageId, { asker: ask.from_run_id, generation: pollGeneration?.() ?? 0 })
    return ask.from_run_id
  }
  provider.restoreAsk = (messageId: string, askerRunId: string) => {
    const claim = claims.get(messageId)
    claims.delete(messageId)
    if (claim && claim.generation === (pollGeneration?.() ?? 0)) {
      pendingAsks.set(messageId, { from_run_id: askerRunId, message_id: messageId })
    }
  }
  // A surface may own the claim map and install it after the factory did, so
  // the reply path releases through the pair rather than its local map.
  provider.releaseAsk = (messageId: string) => {
    claims.delete(messageId)
  }
}

/**
 * Build the bound host provider: one supervisor, one generation, one control
 * client. It never reads an ambient singleton or retargets, and it never
 * preflights per call. Listing-backed lookups fail fast: an incomplete
 * listing refuses every resolution and state read, even for a peer the
 * partial set contains, so a wire `peers_error` resolves the same way the Go
 * providers do. Self and public-ID resolution bypass the listing.
 */
export function createHostMessageProvider(options: HostProviderOptions): MessageProvider {
  const { surface, supervisorId, generation, client, pendingAsks, pollGeneration } = options
  const claims: AskClaims = new Map()

  async function listedPeers(target?: string): Promise<PeersProviderResult> {
    const result = await client.messagePeers({ generation, target })
    return {
      ...peerListing(result),
      detail: result.peers_error || undefined,
      ...(result.generation ? { generation: result.generation } : {}),
      ...(result.parent_generation ? { parentGeneration: result.parent_generation } : {}),
    }
  }

  async function publicRunIdFor(runId: string): Promise<string | undefined> {
    const instance = Supervisor.getInstance(supervisorId)
    if (instance && instance.getRunsByRuntimeId(runId).length > 0) {
      const unique = instance.getRunByRuntimeId(runId)
      if (unique) return unique.runId
      // Several registered turns can share a runtime id (a warm resume, or a
      // restart that re-minted one while the pre-restart entry stays
      // registered). The current turn is the one whose sentinel the runtime
      // currently holds; a sentinel no registered turn owns refuses the
      // lookup rather than answering with an entry the map iteration
      // reached.
      const status = await client.status(runId)
      const match = typeof status.sentinel_file === 'string'
        ? instance.getRunByRuntimeTurn(runId, status.sentinel_file)
        : undefined
      if (!match) throw new Error(`turn identity unavailable for ${runId}`)
      return match.runId
    }
    const matches = listExternalRuns(supervisorId).filter(info => info.runtimeId === runId)
    if (matches.length <= 1) return matches[0]?.runId
    const status = await client.status(runId)
    const match = matches.find(info => info.sentinelPath === status.sentinel_file)
    if (!match) throw new Error(`turn identity unavailable for ${runId}`)
    return match.runId
  }

  function publicRunInfo(publicRunId?: string): RunInfo | undefined {
    if (!publicRunId) return undefined
    const instance = Supervisor.getInstance(supervisorId)
    return instance ? instance.getRunById(publicRunId) : findExternalRunById(supervisorId, publicRunId)
  }

  function expectedSentinel(publicRunId?: string): string | undefined {
    if (!publicRunId) return undefined
    const info = publicRunInfo(publicRunId)
    if (!info?.sentinelPath) throw new Error(`turn identity unavailable for ${publicRunId}`)
    return info.sentinelPath
  }

  function unique(info: RunInfo): Resolution {
    return {
      runId: info.runtimeId ?? '',
      publicRunId: info.runId,
      label: firstNonEmpty(info.label, info.runId),
      match: 'unique',
    }
  }

  // peerRunState reads one target's state from the broker's peer listing, which
  // is the only authority for a run this supervisor does not run. It answers
  // nothing for a listing that could not be read completely or that does not
  // hold the run, so the caller keeps the failure it already had. A stale
  // generation is not the listing's answer: the MCP surface retries the whole
  // call once after a re-preflight, and a mismatch swallowed here would report
  // the status failure instead of letting that retry run.
  async function peerRunState(runId: string): Promise<RunFacts | undefined> {
    let listed: PeersProviderResult
    try {
      listed = await listedPeers(runId)
    } catch (error) {
      if (isGenerationMismatchError(error)) throw error
      return undefined
    }
    if (listed.detail) return undefined
    const peer = listed.peers.find(entry => entry.run_id === runId || entry.tell_target === runId)
    return peer ? peerFacts(peer) : undefined
  }

  const provider: MessageProvider = {
    caller: () => ({ kind: 'owner', runId: SUPERVISOR_RUN_ID }),
    surface: () => surface,
    role: () => 'host',

    async resolve(ref: string, operation = 'tell', node?: string): Promise<Resolution> {
      if (ref === '') return { runId: '', match: 'none' }
      if (!node) {
        if (ref === SUPERVISOR_RUN_ID) return { runId: ref, label: ref, match: 'unique' }
        // The public-id plane is ID-only: never an alias map or a label.
        const instance = Supervisor.getInstance(supervisorId)
        const local = instance ? instance.getRunById(ref) : findExternalRunById(supervisorId, ref)
        if (local?.runtimeId) return unique(local)
      }
      const { peers, detail } = await listedPeers()
      if (detail) {
        // The listing was incomplete, so any match it holds may be shadowed by
        // a peer it missed. Refuse the whole lookup the way the Go providers
        // refuse an incomplete listing, and carry the transport's detail.
        throw new Error(`the peer listing is incomplete: ${detail}`)
      }
      const { resolution: matched } = matchPeerRows(peers, ref, operation, ref === SUPERVISOR_RUN_ID, { node, callerRunId: SUPERVISOR_RUN_ID })
      if (matched.match !== 'unique') return matched
      return { ...matched, publicRunId: await publicRunIdFor(matched.runId) }
    },

    async state(runId: string, publicRunId?: string): Promise<RunFacts> {
      if (runId === SUPERVISOR_RUN_ID) {
        const { peers, detail } = await listedPeers(runId)
        if (detail) {
          // The listing was incomplete, so the status it holds may be stale or
          // shadowed. Refuse the read the way the Go providers do.
          throw new Error(`the peer listing is incomplete: ${detail}`)
        }
        const peer = peers.find(entry => entry.run_id === SUPERVISOR_RUN_ID)
        return peerFacts(peer)
      }
      let status: Record<string, unknown>
      try {
        status = await client.status(runId)
      } catch (error) {
        // The status verb answers only for the runs this supervisor runs, so a
        // run a registered child broker owns has no runtime here and reports
        // from the broker's listing instead. Only that absence answer is read
        // through the listing: a denial or a transport failure is this call's
        // outcome and stays the caller's error.
        if (!statusReportsNoRuntime(error, runId)) throw error
        // Mirrors the Go rung ahead of the listing: a run that settled before
        // a supervisor restart keeps its outcome discoverable by run id. The
        // fallback stays narrow — a run neither plane holds, an unreadable
        // sentinel, or a non-terminal one keeps the absence answer.
        const instance = Supervisor.getInstance(supervisorId)
        const registered = instance?.getRunById(runId) ?? findExternalRunById(supervisorId, runId)
        if (registered) {
          const terminal = await terminalSentinelStatus(registered.sentinelPath)
          if (terminal) {
            return {
              live: false,
              resumable: resumableFromSession(registered.sessionId),
              status: terminal,
            }
          }
        }
        const listed = await peerRunState(runId)
        if (listed) return listed
        throw error
      }
      const info = publicRunInfo(publicRunId)
      if (info && typeof status.sentinel_file === 'string' && status.sentinel_file !== info.sentinelPath) {
        // The runtime's current turn owns the live sentinel; this turn is over
        // and not resumable through the shared runtime. Its final status is
        // the terminal status its own sentinel recorded, mapped the way the
        // status surface maps it; an unreadable sentinel leaves it unknown.
        const terminal = await terminalSentinelStatus(info.sentinelPath)
        return { live: false, resumable: false, status: terminal ?? 'unknown' }
      }
      const translation = translate(
        typeof status.status === 'string' ? status.status : '',
        typeof status.phase === 'string' ? status.phase : '',
      )
      let resumable = resumableFromSession(status.session_id)
      if (!resumable && typeof status.sentinel_file === 'string') {
        resumable = await sentinelResumable(status.sentinel_file)
      }
      return { live: !translation.turnComplete, resumable, status: translation.status }
    },

    async tell(targetRunId: string, message: string, publicRunId?: string): Promise<ProviderResult> {
      const expected = expectedSentinel(publicRunId)
      const messageId = newMsgID()
      const body = JSON.stringify({
        from: SUPERVISOR_RUN_ID,
        from_run_id: SUPERVISOR_RUN_ID,
        to_run_id: targetRunId,
        message,
        role: 'host',
      })
      let result: MessageSendResult
      try {
        result = await client.messageSend({
          to_run_id: targetRunId,
          message_id: messageId,
          generation,
          body,
          no_reply: true,
          ...(expected ? { expected_sentinel_file: expected } : {}),
        })
      } catch (error) {
        const outcome = controlOutcome(error)
        if (outcome) return { outcome: outcome as MessageOutcome, messageId }
        throw authorityError(error)
      }
      return {
        outcome: result.outcome as MessageOutcome,
        messageId: firstNonEmpty(result.message_id, messageId),
      }
    },

    async ask(
      targetRunId: string,
      message: string,
      timeoutMs?: number,
      signal?: AbortSignal,
      publicRunId?: string,
      returnIfBusy?: boolean,
    ): Promise<ProviderResult> {
      const expected = expectedSentinel(publicRunId)
      const messageId = newMsgID()
      const body = JSON.stringify({
        id: messageId,
        from: SUPERVISOR_RUN_ID,
        from_run_id: SUPERVISOR_RUN_ID,
        to_run_id: targetRunId,
        message,
        role: 'host',
        expects_reply: true,
      })
      let sent: MessageSendResult
      try {
        sent = await client.messageSend({
          to_run_id: targetRunId,
          message_id: messageId,
          generation,
          body,
          ...(expected ? { expected_sentinel_file: expected } : {}),
        })
      } catch (error) {
        const outcome = controlOutcome(error)
        if (outcome) return { outcome: outcome as MessageOutcome, messageId }
        throw authorityError(error)
      }
      if (sent.outcome === 'not-sent' || sent.outcome === 'auth-rejected') {
        return { outcome: sent.outcome as MessageOutcome, messageId: firstNonEmpty(sent.message_id, messageId) }
      }
      let waited: MessageWaitResult
      try {
        waited = await raceAbort(client.messageWait({
          message_id: messageId,
          generation,
          ...(timeoutMs !== undefined ? { timeout_ms: timeoutMs } : {}),
          ...(returnIfBusy ? { return_if_busy: true } : {}),
        }), signal)
      } catch (error) {
        if (signal?.aborted) return { outcome: 'possibly-pending', messageId }
        const outcome = controlOutcome(error)
        if (!outcome) throw authorityError(error)
        const carried = error instanceof RpcError && error.data && typeof error.data === 'object'
          ? (error.data as Record<string, unknown>).message_id
          : undefined
        return {
          outcome: outcome as MessageOutcome,
          messageId: typeof carried === 'string' && carried ? carried : messageId,
        }
      }
      // A wait that ended without a reply leaves the ask open: its edge lives
      // until it is answered, withdrawn, or its deadline passes, so a later
      // answer still arrives as an ordinary inbound message.
      const result: ProviderResult = {
        outcome: waited.outcome as MessageOutcome,
        messageId: firstNonEmpty(waited.message_id, messageId),
      }
      if (waited.outcome === 'timed-out') {
        result.pickedUp = waited.picked_up
        result.targetStatus = waited.target_status
      }
      if (waited.outcome === 'replied') {
        result.reply = renderReply(waited.reply)
        const replyId = replyIdOf(waited.reply)
        if (replyId) result.replyId = replyId
      }
      return result
    },

    async reply(inboundAskId: string, message: string, askerRunId?: string): Promise<ProviderResult> {
      const body = JSON.stringify({ message, role: 'host' })
      let sent: MessageSendResult
      try {
        sent = await client.messageReply({
          to_run_id: askerRunId ?? '',
          message_id: inboundAskId,
          correlation_id: inboundAskId,
          body,
        })
      } catch (error) {
        const outcome = controlOutcome(error)
        if (outcome) return { outcome: outcome as MessageOutcome, messageId: inboundAskId }
        throw authorityError(error)
      }
      if (sent.outcome === 'replied' || sent.outcome === 'sent') provider.releaseAsk?.(inboundAskId)
      return { outcome: sent.outcome as MessageOutcome, messageId: inboundAskId }
    },

    async withdraw(messageId: string): Promise<ProviderResult> {
      try {
        const withdrawn = await client.messageWithdraw({ message_id: messageId, generation })
        return { outcome: withdrawn.outcome as MessageOutcome }
      } catch (error) {
        const outcome = controlOutcome(error)
        if (outcome) {
          // An absence fence that could not be installed leaves a delayed send
          // admissible; claiming nothing is pending would be a lie.
          if (controlWireCode(error) === 'fence-capacity' && outcome === 'edge-absent') {
            return { outcome: 'possibly-pending' }
          }
          return { outcome: outcome as MessageOutcome }
        }
        throw authorityError(error)
      }
    },

    async resume(req): Promise<ProviderResult> {
      const runId = randomUUID()
      const paths = ensureRunPaths(runId)
      let resumed: ResumeResult
      try {
        resumed = await client.resume({
          run_id: runId,
          target: req.target,
          message: req.message,
          ...(req.label !== undefined ? { label: req.label } : {}),
          ...(req.idempotencyKey !== undefined ? { idempotency_key: req.idempotencyKey } : {}),
          sentinel_file: paths.sentinelPath,
          on_event: paths.eventLogPath,
        })
      } catch (error) {
        // A resume that never published a run leaves nothing but the directory it
        // needed; remove it, but only while it is still empty, so a call whose reply
        // was lost cannot delete a live run's artifacts.
        try {
          if (fs.readdirSync(paths.runDir).length === 0) fs.rmdirSync(paths.runDir)
        } catch {
          // Best effort: the directory is the only thing at stake.
        }
        throw error
      }
      return {
        outcome: 'resumed',
        runId: resumed.run_id,
        runtimeId: resumed.runtime_id,
        label: resumed.label,
        sessionId: resumed.session_id,
        sentinelFile: resumed.sentinel_file,
        onEvent: resumed.on_event,
      }
    },

    async rename(req): Promise<ProviderResult> {
      let renamed: SessionRenameResult
      try {
        renamed = await client.sessionRename(req.sessionId ?? '', req.name)
      } catch (error) {
        throw authorityError(error)
      }
      return {
        outcome: 'renamed',
        runId: renamed.run_id,
        label: renamed.label,
        previousLabel: renamed.previous_label,
      }
    },

    async updateWorkingOn(workingOn: string): Promise<ProviderResult> {
      // A blurb is the one field a peer publishes only about itself, so the
      // owner connection publishes the supervisor session's blurb and names
      // no other target.
      let updated: SessionWorkingOnResult
      try {
        updated = await client.sessionWorkingOn('', workingOn)
      } catch (error) {
        throw authorityError(error)
      }
      return {
        outcome: updated.working_on === '' ? 'cleared' : 'updated',
        runId: updated.run_id,
        workingOn: updated.working_on,
      }
    },

    async last(runId: string, publicRunId?: string): Promise<ProviderResult> {
      const expected = expectedSentinel(publicRunId)
      if (expected) {
        let status: Record<string, unknown>
        try {
          status = await client.status(runId)
        } catch (error) {
          throw authorityError(error)
        }
        if (typeof status.sentinel_file === 'string' && status.sentinel_file !== expected) {
          // The runtime no longer owns this turn. The control guard refuses
          // the turn-bound read; classify the mismatch the same way the Go
          // provider classifies the guard's own refusal.
          throw authorityError(new RpcError(-32000, `turn no longer current for runtime ${runId}`, { code: 'invalid-request' }))
        }
      }
      let last: SessionLastResult
      try {
        last = await client.sessionLast(runId, expected)
      } catch (error) {
        throw authorityError(error)
      }
      return {
        outcome: 'sent',
        label: last.label,
        hasRecord: last.has_record,
        finalOutput: last.final_output,
        stopReason: last.stop_reason,
        truncated: last.final_output_truncated,
      }
    },

    peers: listedPeers,

    async recordLastTurn(text: string, stopReason: string, truncated: boolean): Promise<void> {
      await client.sessionLastSet(SUPERVISOR_RUN_ID, text, stopReason, truncated)
    },

    async registerResumed(result: ProviderResult): Promise<void> {
      const instance = Supervisor.getInstance(supervisorId)
      const info: RunInfo = {
        runId: result.runId ?? '',
        label: result.label ?? '',
        sentinelPath: result.sentinelFile ?? '',
        eventLogPath: result.onEvent ?? '',
        runtimeId: result.runtimeId,
        sessionId: result.sessionId,
      }
      // The resumed runtime reports the identity the authority carried over;
      // a status failure keeps the resume but leaves those fields unset.
      if (result.runtimeId) {
        try {
          const status = await client.status(result.runtimeId)
          retainLiveIdentity(info, status)
          const value = (key: string) => (typeof status[key] === 'string' && status[key] ? status[key] as string : undefined)
          info.dir = value('dir')
          info.repo = value('repo')
          info.thinking = value('thinking') as RunInfo['thinking']
          if (typeof status.auto_approve === 'boolean') info.autoApprove = status.auto_approve
        } catch {
          // Registration still keeps the run resolvable by id and label.
        }
      }
      if (instance) {
        instance.registerResumed(info)
        return
      }
      registerExternalRun({ ...info, supervisorId })
    },

    onResumed: options.onResumed,
  }

  if (pendingAsks) installAskClaims(provider, claims, pendingAsks, pollGeneration)

  return provider
}

/**
 * Render a wait result's reply body the way askclient.RenderReply does: a
 * `{message}` payload is the text, a payload the wire left out is
 * `(empty reply)`, and anything else is the full envelope with the payload
 * passed through. A payload that is JSON `null` or an empty string is present,
 * so it renders the envelope rather than claiming the reply was empty.
 */
function renderReply(reply: MessageInbound | undefined): string {
  if (!reply) return ''
  let payload = reply.payload
  if (typeof payload === 'string') {
    try {
      payload = JSON.parse(payload)
    } catch {
      payload = undefined
      return JSON.stringify({
        from_run_id: reply.from_run_id,
        message_id: reply.message_id,
        payload: reply.payload,
      })
    }
  }
  if (payload === undefined) return '(empty reply)'
  if (payload !== null && typeof payload === 'object') {
    const message = (payload as Record<string, unknown>).message
    if (typeof message === 'string' && message) return message
  }
  return JSON.stringify({
    from_run_id: reply.from_run_id,
    message_id: reply.message_id,
    payload,
  })
}

/** The reply's own route key, so an asker can answer the answer. */
function replyIdOf(reply: MessageInbound | undefined): string {
  if (!reply) return ''
  let payload = reply.payload
  if (typeof payload === 'string') {
    try {
      payload = JSON.parse(payload)
    } catch {
      return ''
    }
  }
  if (payload && typeof payload === 'object') {
    const id = (payload as Record<string, unknown>).id
    if (typeof id === 'string') return id
  }
  return ''
}

export interface ChildProviderOptions {
  surface: MessageSurface
  runId: string
  broker: ChildBroker
  /** The pending inbound asks the child's poll fills. */
  pendingAsks?: Map<string, PendingAsk>
  /** The poll generation a restore is scoped to, so a restart cannot resurrect an ask. */
  pollGeneration?: () => number
}

/**
 * Build a child provider over the surface's inherited broker. A child never
 * learns a public run id, and it cannot read a sentinel, so it is never
 * resumable from here: the supervisor owns a resume. Listing-backed lookups
 * fail fast: an incomplete listing refuses every resolution and state read,
 * even for a peer the partial set contains, so a wire `peers_error` resolves
 * the same way the Go providers do.
 */
export function createChildMessageProvider(options: ChildProviderOptions): MessageProvider {
  const { surface, runId, broker, pendingAsks, pollGeneration } = options
  const claims: AskClaims = new Map()

  const provider: MessageProvider = {
    caller: () => ({ kind: 'broker', runId }),
    surface: () => surface,
    role: () => 'agent',

    async resolve(ref, operation = 'tell', node): Promise<Resolution> {
      if (ref === '') return { runId: '', match: 'none' }
      if (!node && ref === SUPERVISOR_RUN_ID) return { runId: ref, label: ref, match: 'unique' }
      const { peers, detail, projected } = await broker.peers()
      if (!node && !projected && ref === runId) return { runId, label: ref, match: 'unique' }
      if (detail) {
        // The listing was incomplete, so any match it holds may be shadowed by
        // a peer it missed. Refuse the whole lookup the way the Go providers
        // refuse an incomplete listing, and carry the transport's detail.
        throw new Error(`the peer listing is incomplete: ${detail}`)
      }
      return matchPeerRows(peers, ref, operation, ref === runId, { node, callerRunId: runId }).resolution
    },

    async state(targetRunId, conversationId): Promise<RunFacts> {
      // A run-ID probe can be answered locally when the hub is offline.
      // Still require the selected conversation and inbox to agree below.
      const { peers, detail } = await broker.peers(targetRunId)
      if (detail) {
        // The listing was incomplete, so the status it holds may be stale or
        // shadowed. Refuse the read the way the Go providers do.
        throw new Error(`the peer listing is incomplete: ${detail}`)
      }
      const peer = conversationId
        ? peers.find(entry => entry.conversation_id === conversationId && entry.tell_target === targetRunId)
        : peers.find(entry => entry.run_id === targetRunId && !entry.conversation_id)
      if (!peer) {
        throw new TargetUnavailableError(`run ${targetRunId} is not visible`)
      }
      // In a merged conversation the status can belong to a different run.
      // The broker publishes a tell target only for a live inbox.
      if (conversationId && peer.run_ids?.length !== 1) {
        return { live: true, resumable: false, status: 'unknown' }
      }
      return peerFacts(peer)
    },

    tell: (targetRunId, message) => broker.tell(targetRunId, message, newMsgID()),
    ask: (targetRunId, message, timeoutMs, signal, _publicRunId, returnIfBusy) =>
      broker.ask(targetRunId, message, newMsgID(), timeoutMs, signal, returnIfBusy),
    reply: async (inboundAskId, message, askerRunId) => {
      const result = await broker.reply(askerRunId, inboundAskId, message)
      if (result.outcome === 'replied' || result.outcome === 'sent') provider.releaseAsk?.(inboundAskId)
      return result
    },
    withdraw: messageId => broker.withdraw(messageId),
    resume: async () => {
      throw new ToolError(
        'not_permitted',
        'a broker-authenticated run may resume only a run it spawned, which a child cannot own',
      )
    },
    rename: req => broker.rename(req),
    group: broker.group?.bind(broker),
    updateWorkingOn: workingOn => broker.updateWorkingOn(workingOn),
    last: runIdToRead => broker.last(runIdToRead),
    peers: () => broker.peers(),
  }

  if (pendingAsks) installAskClaims(provider, claims, pendingAsks, pollGeneration)

  return provider
}
