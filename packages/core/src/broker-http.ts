// Shared HTTP broker adapter.
//
// The inherited-broker child implementation below carries a host's message,
// peers, and ask-cleanup actions to the broker over authenticated HTTP. The
// request, generation-pinning, and error-classification policy is kept free of
// extension-context dependencies so any host surface — and unit tests — can
// reuse it. Host-specific identity, registration, and inbound-message framing
// stay with each host surface.

import { extractReplyId, extractReplyMessage, normalizeAskTimeoutMs, type MessageOutcome } from './messaging-text.js'
import type { PeerRecord, ProviderResult } from './tools/message.js'
import { validGroupName, type GroupProvider } from './group.js'
import { ToolError } from './message.js'
import type { ChildBroker } from './tools/message-provider.js'

/** Deadline for a cleanup call whose caller's own deadline has already expired. */
const ASK_CLEANUP_TIMEOUT_MS = 5000

/** The broker credentials a host run inherits for broker-backed messaging. */
export interface SubAgentEnv {
  brokerUrl: string
  runId: string
  token: string
  /** Node enrollment credential for top-level peer registration, when the hub requires one. */
  nodeToken?: string
}

/** A broker HTTP response error, so callers can classify by status instead of
 * matching digits in the request text. */
export class BrokerHttpError extends Error {
  readonly status: number
  readonly code: string
  readonly body: string

  envelope(): Record<string, unknown> | undefined {
    try {
      return JSON.parse(this.body)
    } catch {
      return undefined
    }
  }

  constructor(path: string, status: number, body: string, code = '') {
    super(`broker ${path}: ${status} ${body}`)
    this.name = 'BrokerHttpError'
    this.status = status
    this.code = code
    this.body = body
  }
}

interface AgentMessageFields {
  fromRunId: string
  /** Absent on a reply to a tell, whose sender the broker resolves from the message id. */
  toRunId?: string
  messageId: string
  message: string
  role: string
  /** Ask message id being answered; set only on a reply. */
  replyTo?: string
  /** Set only on an ask, so the broker tracks the waiting reply. */
  expectsReply?: boolean
  /** The pinned broker generation a versioned message id was minted for. */
  generation?: string
}

/** Build the `/send` body for one agent_message, as the broker child tools do. */
function buildAgentMessage(fields: AgentMessageFields): Record<string, unknown> {
  return {
    ...(fields.generation !== undefined ? { generation: fields.generation } : {}),
    from_run_id: fields.fromRunId,
    ...(fields.toRunId !== undefined ? { to_run_id: fields.toRunId } : {}),
    type: 'agent_message',
    payload: {
      id: fields.messageId,
      from: fields.fromRunId,
      from_run_id: fields.fromRunId,
      ...(fields.toRunId !== undefined ? { to_run_id: fields.toRunId } : {}),
      message: fields.message,
      role: fields.role,
      ...(fields.expectsReply ? { expects_reply: true } : {}),
      ...(fields.replyTo !== undefined ? { reply_to: fields.replyTo } : {}),
    },
  }
}

async function codedError(path: string, response: Response): Promise<BrokerHttpError> {
  const body = (await response.text()).trim()
  let code = ''
  try {
    const parsed = JSON.parse(body) as Record<string, unknown>
    if (typeof parsed.code === 'string') code = parsed.code
  } catch {
    // A non-JSON body carries no wire code.
  }
  return new BrokerHttpError(path, response.status, body, code)
}

function brokerRequest(env: SubAgentEnv, body?: Record<string, unknown>): RequestInit {
  return body === undefined ? {
    method: 'GET',
    headers: { 'X-Avenor-Run-Id': env.runId, 'X-Avenor-Run-Token': env.token },
  } : {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ ...body, run_id: env.runId, token: env.token }),
  }
}

export async function postBroker(
  env: SubAgentEnv,
  path: string,
  body: Record<string, unknown>,
  fetchImpl: typeof fetch = fetch,
  signal?: AbortSignal,
): Promise<unknown> {
  const res = await fetchImpl(`${env.brokerUrl}${path}`, {
    ...brokerRequest(env, body),
    ...(signal ? { signal } : {}),
  })
  if (!res.ok) throw await codedError(path, res)
  // The heartbeat route acknowledges success with plain text ("ok").
  return path === '/heartbeat' ? res.text() : res.json()
}

const MAX_BROKER_SESSION_ID_BYTES = 200
const DISALLOWED_SESSION_ID_RUNES = /[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/u

/** Mirrors internal/messaging.ValidSessionID: 1-200 UTF-8 bytes, single path component, no disallowed runes. */
export function isValidBrokerSessionId(id: string): boolean {
  if (id === '' || id === '.' || id === '..' || /[/\\]/.test(id)) return false
  if (Buffer.byteLength(id, 'utf8') > MAX_BROKER_SESSION_ID_BYTES) return false
  if (typeof id.isWellFormed === 'function' && !id.isWellFormed()) return false
  return !DISALLOWED_SESSION_ID_RUNES.test(id)
}

export interface BrokerActivity {
  backend: string
  session_id: string
  dir?: string
  repo?: string
  status: 'idle' | 'running' | 'ended'
  pending_permission?: boolean
}

export async function publishBrokerActivity(
  env: SubAgentEnv,
  activity: BrokerActivity,
  fetchImpl: typeof fetch = fetch,
  signal?: AbortSignal,
): Promise<void> {
  const body = { ...activity }
  if (!body.repo || /[\0\r\n]/.test(body.repo) || Buffer.byteLength(body.repo) > 256) delete body.repo
  if (body.dir && (/[\0\r\n]/.test(body.dir) || Buffer.byteLength(body.dir) > 4096)) delete body.dir
  await postBroker(env, '/heartbeat', body, fetchImpl, combineSignals(signal, AbortSignal.timeout(5000)))
}

/**
 * Publish the harness's own user-defined session name for this run, or clear it
 * with an empty name. The broker stores this name apart from any name the model
 * set for itself and prefers it, so a peer sees the name the human gave the
 * session. The POST is bounded: a broker that stops answering must leave the
 * caller's publish chain able to run the next name rather than hang it forever.
 */
export async function publishHarnessName(
  env: SubAgentEnv,
  name: string | undefined,
  fetchImpl: typeof fetch = fetch,
): Promise<void> {
  await postBroker(env, '/session_name', { name: name ?? '' }, fetchImpl, AbortSignal.timeout(5000))
}

/** One last-turn record a host publishes for its bound conversation. */
export interface LastTurnRecord {
  sequence: number
  final_output: string
  stop_reason: string
  truncated: boolean
}

/**
 * Publish the conversation's newest settled turn. Both hosts write the same
 * `/last_message` body, so a change to that contract lands in one place instead
 * of leaving one host's peers reading a stale turn. The POST is bounded unless
 * the caller supplies its own signal, which a host uses to abandon a publish
 * its session has already left.
 */
export async function publishLastTurn(
  env: SubAgentEnv,
  record: LastTurnRecord,
  fetchImpl: typeof fetch = fetch,
  signal?: AbortSignal,
): Promise<void> {
  await postBroker(
    env,
    '/last_message',
    { sequence: record.sequence, final_output: record.final_output, stop_reason: record.stop_reason, truncated: record.truncated },
    fetchImpl,
    signal ? AbortSignal.any([signal, AbortSignal.timeout(5000)]) : AbortSignal.timeout(5000),
  )
}

/**
 * A name the broker refused as invalid can never be accepted, so a host
 * remembers it instead of re-sending it on every rename. One predicate answers
 * that question for every host, so a change to the broker's refusal code does
 * not silently start a failing POST per event on one surface only.
 */
export function isInvalidNameRefusal(error: unknown): boolean {
  return error instanceof BrokerHttpError && error.status === 400 && error.code === 'invalid-name'
}

/** Authenticated GET; broker credentials travel in headers, never the URL. */
async function getBroker(
  env: SubAgentEnv,
  path: string,
  fetchImpl: typeof fetch,
  signal?: AbortSignal,
): Promise<unknown> {
  const res = await fetchImpl(`${env.brokerUrl}${path}`, {
    ...brokerRequest(env),
    ...(signal ? { signal } : {}),
  })
  if (!res.ok) throw await codedError(path, res)
  return res.json()
}

/** The broker generation a child pins once, read the way the Go child's Prepare reads it. */
type BrokerGenerationPin = () => Promise<string>

/** Read the ask generation `/sessions` advertises, or empty for none. */
async function readGeneration(env: SubAgentEnv, fetchImpl: typeof fetch): Promise<string> {
  const body = await getBroker(env, '/sessions?preflight=1', fetchImpl) as Record<string, unknown> | null
  return typeof body?.generation === 'string' ? body.generation : ''
}

/**
 * Pin the generation on first use and reuse it, so one child binds to one broker
 * generation. The broker rotates it when its ask store resets; a pinned child is
 * then refused instead of being retargeted. A broker that advertises no
 * generation is not pinned, so the next call reads it again.
 */
function pinGeneration(env: SubAgentEnv, fetchImpl: typeof fetch): BrokerGenerationPin {
  let pinned: Promise<string> | undefined
  return () => {
    pinned ??= readGeneration(env, fetchImpl).then(
      generation => {
        if (!generation) pinned = undefined
        return generation
      },
      error => {
        pinned = undefined
        throw error
      },
    )
    return pinned
  }
}

interface BrokerAskArgs {
  returnIfBusy?: boolean
  toRunId: string
  message: string
  /** Bound on the wait for a reply; ignores a non-positive or non-finite value. */
  timeoutMs?: number
  /** Caller cancellation; the ask keeps its edge so a late answer still arrives. */
  signal?: AbortSignal
}

function combineSignals(...signals: Array<AbortSignal | undefined>): AbortSignal | undefined {
  const active = signals.filter((signal): signal is AbortSignal => signal !== undefined)
  if (active.length === 0) return undefined
  if (active.length === 1) return active[0]
  return AbortSignal.any(active)
}

/**
 * Withdraw a pending ask through the broker as this run. The broker's own error
 * propagates so a caller reporting to a model shows its exact text.
 */
async function withdrawPendingAsk(
  env: SubAgentEnv,
  messageId: string,
  generation: string,
  fetchImpl: typeof fetch,
): Promise<{ outcome: MessageOutcome }> {
  // A fresh deadline: the caller's own signal may already have aborted the
  // wait this cleanup follows, and abandoning cleanup would lose the ask.
  const body = await postBroker(
    env,
    '/cancel_message',
    { cancel_message_id: messageId, generation },
    fetchImpl,
    AbortSignal.timeout(ASK_CLEANUP_TIMEOUT_MS),
  ) as Record<string, unknown> | null
  if (typeof body?.outcome === 'string' && body.outcome) {
    return { outcome: body.outcome as MessageOutcome }
  }
  return { outcome: 'withdrawn' }
}

/**
 * Withdraw a pending ask and classify whether the edge may still exist on the
 * broker: true means the cleanup could not be confirmed, false means it is gone.
 */
async function withdrawAsk(
  env: SubAgentEnv,
  messageId: string,
  generation: string,
  fetchImpl: typeof fetch,
): Promise<{ pending: boolean; outcome: MessageOutcome }> {
  try {
    const withdrawn = await withdrawPendingAsk(env, messageId, generation, fetchImpl)
    return { pending: false, outcome: withdrawn.outcome }
  } catch (error) {
    // The broker clears the edge itself when a cancelled wait_reply request
    // disconnects, so a 404 from /cancel_message means the ask is already gone.
    // A fence-capacity failure means a delayed send can still be admitted.
    if (error instanceof BrokerHttpError) {
      if (error.code === 'fence-capacity') return { pending: true, outcome: 'possibly-pending' }
      if (error.status === 404) return { pending: false, outcome: 'edge-absent' }
      return { pending: true, outcome: 'possibly-pending' }
    }
    return { pending: true, outcome: 'possibly-pending' }
  }
}

/** Fetch causes for a dial that never opened, so no request reached the broker. */
const NEVER_REACHED_CODES = new Set([
  'ECONNREFUSED',
  'ConnectionRefused',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'UND_ERR_CONNECT_TIMEOUT',
  'ERR_INVALID_URL',
])

/**
 * Whether a fetch failure carries only dial-level causes, so no request was
 * carried to the broker and no ask edge can exist. Undici aggregates one error
 * per dialled address, so every attempt must have failed at the dial.
 */
function dialNeverOpened(error: unknown, depth = 0): boolean {
  if (depth > 5 || error === null || error === undefined) return false
  const node = error as { code?: unknown; cause?: unknown; errors?: unknown }
  if (typeof node.code === 'string' && NEVER_REACHED_CODES.has(node.code)) return true
  if (Array.isArray(node.errors) && node.errors.length > 0) {
    return node.errors.every(cause => dialNeverOpened(cause, depth + 1))
  }
  return dialNeverOpened(node.cause, depth + 1)
}

/** Whether the failure came from a caller or timeout abort, not from the wire. */
function abortedBeforeResponse(error: unknown, depth = 0): boolean {
  if (depth > 5 || error === null || error === undefined) return false
  const node = error as { name?: unknown; cause?: unknown; errors?: unknown }
  if (node.name === 'AbortError' || node.name === 'TimeoutError') return true
  if (Array.isArray(node.errors) && node.errors.some(cause => abortedBeforeResponse(cause, depth + 1))) return true
  return abortedBeforeResponse(node.cause, depth + 1)
}

/** Deadline for the reachability probe, short enough to precede a cleanup. */
const BROKER_PROBE_TIMEOUT_MS = 250

/**
 * Whether the broker still answers HTTP at all. The endpoint is unauthenticated
 * and any response counts, so a live broker that rejects the request is still
 * reachable. Only a dial that never opened means the broker is gone: the
 * probe's own deadline, a reset, and every other transport failure are
 * inconclusive, so a slow broker that already processed the send still counts
 * as reachable and the caller withdraws rather than calling the ask gone.
 */
async function brokerReachable(env: SubAgentEnv, fetchImpl: typeof fetch): Promise<boolean> {
  try {
    await fetchImpl(`${env.brokerUrl}/health`, { signal: AbortSignal.timeout(BROKER_PROBE_TIMEOUT_MS) })
    return true
  } catch (error) {
    return !dialNeverOpened(error)
  }
}

/**
 * Whether a failed send provably never reached the broker: a dial that never
 * opened or an unusable broker address carries no request, and a send that drew
 * no HTTP response while the broker no longer accepts a dial cannot have left
 * its edge in a broker that is gone.
 */
async function sendNeverReachedBroker(
  error: unknown,
  env: SubAgentEnv,
  fetchImpl: typeof fetch,
): Promise<boolean> {
  if (error instanceof BrokerHttpError) return false
  if (dialNeverOpened(error)) return true
  if (abortedBeforeResponse(error)) return false
  return !(await brokerReachable(env, fetchImpl))
}

function brokerOutcome(body: unknown): MessageOutcome {
  const record = body !== null && typeof body === 'object' ? body as Record<string, unknown> : {}
  return typeof record.outcome === 'string' && record.outcome
    ? record.outcome as MessageOutcome
    : 'sent'
}

/**
 * The outcome the wire contract documents for a known code, or undefined for a
 * code outside it. This mirrors the Go transport's wireErrorClasses table: a
 * code whose documented outcome is a credential or edge refusal keeps it, and
 * every other code names a request that was never admitted.
 */
function knownCodeOutcome(code: string): MessageOutcome | undefined {
  switch (code) {
    case 'auth-rejected':
    case 'sender-mismatch':
      return 'auth-rejected'
    case 'not-ask-sender':
    case 'not-ask-target':
      return 'edge-absent'
    case 'invalid-request':
    case 'generation-mismatch':
    case 'unsupported-protocol':
    case 'malformed-message-id':
    case 'message-id-expired':
    case 'message-id-horizon':
    case 'duplicate-message-id':
    case 'mutual-ask':
    case 'fence-capacity':
    case 'target-unavailable':
    case 'transport-closed':
    case 'unsupported-operation':
      return 'not-sent'
    default:
      return undefined
  }
}

/**
 * The outcome of a response the messaging envelope does not describe, as the Go
 * local transport classifies it: only a 401 there is a credential rejection, a
 * code-less 403 is the router's not-ask-target refusal, and every other status
 * leaves transmission uncertain.
 */
function unenvelopedOutcome(status: number): MessageOutcome {
  if (status === 401) return 'auth-rejected'
  if (status === 403) return 'edge-absent'
  return 'possibly-pending'
}

/**
 * Classify a broker HTTP rejection the way the Go local transport does: the
 * body's outcome wins, then a known wire code, then the status. A rejection that
 * names neither leaves transmission uncertain, so it is never reported
 * `not-sent`; only a send that provably never left the surface is.
 */
function brokerErrorOutcome(error: unknown): MessageOutcome | undefined {
  if (!(error instanceof BrokerHttpError)) return undefined
  const parsed = error.envelope()
  if (typeof parsed?.outcome === 'string' && parsed.outcome) return parsed.outcome as MessageOutcome
  if (error.code) return knownCodeOutcome(error.code) ?? 'possibly-pending'
  return unenvelopedOutcome(error.status)
}

/**
 * The outcome of a generation pin that failed before any message was sent: no
 * request reached the send route, so only a credential refusal keeps its own
 * outcome and everything else is a message that was never sent.
 */
function pinFailureOutcome(error: unknown): MessageOutcome {
  return brokerErrorOutcome(error) === 'auth-rejected' ? 'auth-rejected' : 'not-sent'
}

async function brokerAsk(
  env: SubAgentEnv,
  args: BrokerAskArgs,
  messageId: string,
  fetchImpl: typeof fetch,
  pin: BrokerGenerationPin,
): Promise<ProviderResult> {
  const role = 'agent'
  const timeoutMs = normalizeAskTimeoutMs(args.timeoutMs)
  const signal = combineSignals(args.signal, timeoutMs !== undefined ? AbortSignal.timeout(timeoutMs) : undefined)

  let generation: string
  try {
    generation = await pin()
  } catch (error) {
    return { outcome: pinFailureOutcome(error), messageId }
  }

  try {
    await postBroker(
      env,
      '/send',
      buildAgentMessage({
        fromRunId: env.runId,
        toRunId: args.toRunId,
        messageId,
        message: args.message,
        role,
        expectsReply: true,
        generation,
      }),
      fetchImpl,
      signal,
    )
  } catch (error) {
    // A send that never reached the broker cannot have registered an edge, so
    // report it not-sent instead of spending a cancel on it.
    if (await sendNeverReachedBroker(error, env, fetchImpl)) {
      return { outcome: 'not-sent', messageId }
    }
    // A broker that rejected the send classified it itself; Go's ask client
    // reports that rejection rather than the outcome of withdrawing an edge
    // the rejected send never created.
    const rejected = brokerErrorOutcome(error)
    if (rejected) return { outcome: rejected, messageId }
    const cleaned = await withdrawAsk(env, messageId, generation, fetchImpl)
    return { outcome: cleaned.outcome, messageId }
  }

  let reply: unknown
  try {
    reply = await postBroker(env, '/wait_reply', {
      waiting_for: messageId, generation, timeout_ms: timeoutMs,
      ...(args.returnIfBusy ? { return_if_busy: true } : {}),
    }, fetchImpl, combineSignals(args.signal, timeoutMs !== undefined ? AbortSignal.timeout(timeoutMs + ASK_CLEANUP_TIMEOUT_MS) : undefined))
  } catch (error) {
    const timedOut = (error instanceof Error && error.name === 'TimeoutError')
      || brokerErrorOutcome(error) === 'timed-out'
    // The wait ended, but the ask did not: its edge stays open so a late answer
    // still reaches the asker. An aborted wait keeps it open the same way.
    if (timedOut) {
      const facts = error instanceof BrokerHttpError ? error.envelope() : undefined
      return {
        outcome: 'timed-out', messageId,
        ...(typeof facts?.picked_up === 'boolean' ? { pickedUp: facts.picked_up } : {}),
        ...(typeof facts?.target_status === 'string' ? { targetStatus: facts.target_status } : {}),
      }
    }
    if (signal?.aborted) return { outcome: 'possibly-pending', messageId }
    const outcome = brokerErrorOutcome(error)
    if (outcome) return { outcome, messageId }
    return { outcome: 'possibly-pending', messageId }
  }

  const record = reply !== null && typeof reply === 'object' ? reply as Record<string, unknown> : {}
  const outcome = brokerOutcome(record)
  const result: ProviderResult = { outcome, messageId }
  if (outcome === 'replied') {
    result.reply = extractReplyMessage(record)
    const replyId = extractReplyId(record)
    if (replyId) result.replyId = replyId
  }
  return result
}

export function decodePeerRecords(rows: unknown, projected: boolean, strict: boolean): PeerRecord[] {
  const records: PeerRecord[] = []
  const seen = new Set<string>()
  const idKey = projected ? 'conversation_id' : 'run_id'
  const malformed = () => new Error('the central peer listing is incomplete or malformed')
  if (!Array.isArray(rows)) {
    if (strict) throw malformed()
    return records
  }
  for (const raw of rows) {
    const session = raw !== null && typeof raw === 'object' ? raw as Record<string, unknown> : {}
    const id = session[idKey]
    if (typeof id !== 'string' || !id) {
      if (strict) throw malformed()
      continue
    }
    if (projected && seen.has(id)) continue
    const record: PeerRecord = { run_id: id }
    for (const key of ['label', 'kind', 'status', 'backend', 'model', 'dir', 'repo', 'session_id', 'parent_run_id', 'node_id', 'node', 'parent_conversation_id'] as const) {
      const value = session[key]
      if (typeof value === 'string' && value) record[key] = value
    }
    if (Array.isArray(session.groups) && session.groups.every(g => typeof g === 'string')) record.groups = session.groups
    if (session.pending_permission === true) record.pending_permission = true
    if (typeof session.working_on === 'string' && session.working_on) record.working_on = session.working_on
    if (typeof session.working_on_updated_at === 'number' && session.working_on_updated_at > 0) {
      record.working_on_updated_at = session.working_on_updated_at
    }
    if (projected) {
      seen.add(id)
      record.conversation_id = id
      if (session.has_parent === true) record.has_parent = true
      record.run_ids = Array.isArray(session.run_ids) ? session.run_ids.filter((runId): runId is string => typeof runId === 'string' && !!runId) : []
      const parents = session.spawn_parents
      if (parents && typeof parents === 'object') {
        const edges: NonNullable<PeerRecord['spawn_parents']> = Object.create(null)
        for (const [run, edge] of Object.entries(parents)) {
          if (typeof edge?.conversation_id !== 'string' || !record.run_ids.includes(run)) continue
          edges[run] = { conversation_id: edge.conversation_id, local: edge.local === true }
        }
        record.spawn_parents = edges
      }
      for (const key of ['tell_target', 'last_message_target'] as const) {
        const value = session[key]
        record[key] = typeof value === 'string' && value ? value : null
      }
      for (const key of ['activity_at', 'last_seen'] as const) {
        const value = session[key]
        if (typeof value === 'number' && value > 0) record[key] = value
      }
    }
    records.push(record)
  }
  return records
}

function wireCode(code: string): string | undefined {
  switch (code) {
    case 'not-permitted':
      return 'not_permitted'
    case 'invalid-name':
      return 'invalid_name'
    case 'invalid-working-on':
      return 'invalid_working_on'
    case 'unknown-target':
      return 'unknown_target'
    case 'ambiguous-name':
      return 'ambiguous_name'
    default:
      return undefined
  }
}

/** A broker refusal as the router's typed tool error. */
function brokerToolError(error: unknown): Error {
  if (error instanceof BrokerHttpError) {
    const code = wireCode(error.code)
      ?? (error.status === 403 ? 'not_permitted' : error.status === 404 ? 'unknown_target' : error.status === 409 ? 'ambiguous_name' : 'refused')
    const text = (() => {
      try {
        const parsed = JSON.parse(error.body) as Record<string, unknown>
        if (typeof parsed.error === 'string') return parsed.error
      } catch {
        // Fall through to the raw body.
      }
      return error.body || error.message
    })()
    const typed = new Error(text) as Error & { code: string; facts: Record<string, string> }
    typed.name = 'ToolError'
    typed.code = code
    typed.facts = {}
    return typed
  }
  return error instanceof Error ? error : new Error(String(error))
}

/**
 * The inherited-broker implementation of the core ChildBroker contract. Every
 * request authenticates as this run; a transport failure keeps its own text and
 * becomes a refusal at the router boundary.
 */
export function createBrokerChildBroker(
  env: SubAgentEnv,
  fetchImpl: typeof fetch = fetch,
  options: { strictPeers?: boolean; requestTimeoutMs?: number } = {},
): ChildBroker & GroupProvider {
  const requestTimeoutMs = options.requestTimeoutMs
  const transport: typeof fetch = requestTimeoutMs === undefined ? fetchImpl : Object.assign(
    (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
      const requestUrl = input instanceof Request ? input.url : String(input)
      if (requestUrl === `${env.brokerUrl}/wait_reply`) return fetchImpl(input, init)
      const deadline = AbortSignal.timeout(requestTimeoutMs)
      const signal = init?.signal ? AbortSignal.any([init.signal, deadline]) : deadline
      return fetchImpl(input, { ...init, signal })
    },
    { preconnect: fetchImpl.preconnect },
  )
  const pin = pinGeneration(env, transport)
  return {
    async tell(targetRunId, message, messageId) {
      let generation: string
      try {
        generation = await pin()
      } catch (error) {
        return { outcome: pinFailureOutcome(error), messageId }
      }
      let body: Record<string, unknown> | null
      try {
        body = await postBroker(
          env,
          '/send',
          buildAgentMessage({
            fromRunId: env.runId,
            toRunId: targetRunId,
            messageId,
            message,
            role: 'agent',
            generation,
          }),
          transport,
        ) as Record<string, unknown> | null
      } catch (error) {
        const outcome = brokerErrorOutcome(error)
          ?? (await sendNeverReachedBroker(error, env, transport) ? 'not-sent' : 'possibly-pending')
        return { outcome, messageId }
      }
      return {
        outcome: brokerOutcome(body),
        messageId: typeof body?.message_id === 'string' && body.message_id ? body.message_id : messageId,
      }
    },

    ask(targetRunId, message, messageId, timeoutMs, signal, returnIfBusy) {
      return brokerAsk(env, { toRunId: targetRunId, message, timeoutMs, signal, returnIfBusy }, messageId, transport, pin)
    },

    // A reply carries no generation: the broker completes the edge by looking it
    // up in its own current generation, exactly as the Go transport's Reply does.
    async reply(askerRunId, inboundAskId, message) {
      let body: Record<string, unknown> | null
      try {
        body = await postBroker(
          env,
          '/send',
          buildAgentMessage({
            fromRunId: env.runId,
            toRunId: askerRunId,
            messageId: `${inboundAskId}.reply`,
            message,
            role: 'agent',
            replyTo: inboundAskId,
          }),
          transport,
        ) as Record<string, unknown> | null
      } catch (error) {
        const outcome = brokerErrorOutcome(error)
          ?? (await sendNeverReachedBroker(error, env, transport) ? 'not-sent' : 'possibly-pending')
        return { outcome, messageId: inboundAskId }
      }
      return { outcome: brokerOutcome(body), messageId: inboundAskId }
    },

    async withdraw(messageId) {
      let generation: string
      try {
        generation = await pin()
      } catch (error) {
        throw brokerToolError(error)
      }
      try {
        const body = await postBroker(
          env,
          '/cancel_message',
          { cancel_message_id: messageId, generation },
          transport,
        ) as Record<string, unknown> | null
        return { outcome: brokerOutcome(body) }
      } catch (error) {
        if (error instanceof BrokerHttpError) {
          if (error.code === 'fence-capacity') return { outcome: 'possibly-pending' }
          if (error.status === 404) {
            try {
              const parsed = JSON.parse(error.body) as Record<string, unknown>
              if (typeof parsed.outcome === 'string' && parsed.outcome) {
                return { outcome: parsed.outcome as MessageOutcome }
              }
            } catch {
              // A 404 without a body is still an absent edge.
            }
            return { outcome: 'edge-absent' }
          }
        }
        throw brokerToolError(error)
      }
    },

    async group({ action, group, ...fields }) {
      if (action !== 'list' && (!group || !validGroupName(group))) throw new ToolError('invalid_request', 'Invalid group name.')
      const read = action === 'list' || action === 'read'
      let path = `/groups/${group}/${action}`
      if (read) {
        const query = new URLSearchParams({ scope: fields.scope ?? '' })
        if (fields.limit) query.set('limit', String(fields.limit))
        if (action === 'list') {
          query.set('cursor', fields.cursor ?? '')
          query.set('include_closed', String(fields.include_closed ?? false))
        } else {
          query.set('after_seq', String(fields.after_seq ?? 0))
          if (fields.before_seq !== undefined && fields.before_seq > 0) query.set('before_seq', String(fields.before_seq))
          if (fields.from) query.set('from', fields.from)
          if (fields.query) query.set('query', fields.query)
          if (fields.tail) query.set('tail', 'true')
          if (fields.omit_posts) query.set('omit_posts', 'true')
        }
        query.sort()
        path = `${action === 'list' ? '/groups' : `/groups/${group}/posts`}?${query}`
      }
      const init = brokerRequest(env, read ? undefined : fields)
      const response = await transport(`${env.brokerUrl}${path}`, {
        ...init, redirect: 'error', headers: { ...init.headers, Accept: 'application/json' },
      })
      return { status: response.status, body: await response.json() }
    },

    async peers(target) {
      const path = target ? `/sessions?target=${encodeURIComponent(target)}` : '/sessions'
      const body = await getBroker(env, path, transport) as Record<string, unknown> | null
      const projected = body != null && Object.hasOwn(body, 'conversations')
      const peers = decodePeerRecords(projected ? body.conversations : body?.sessions, projected, options.strictPeers === true)
      const detail = body?.peers_error
      // A partial listing still arrives with peers; the error rides along so
      // the router can say the list is incomplete instead of dropping it.
      const generation = body?.generation
      return {
        peers,
        ...(projected ? { projected } : {}),
        ...(typeof detail === 'string' && detail ? { detail } : {}),
        ...(typeof generation === 'string' && generation ? { generation } : {}),
      }
    },

    async rename(req) {
      try {
        const body = await postBroker(
          env,
          '/rename',
          // Only a derived label carries the flag; an explicit rename sends the
          // body it always sent, so older brokers see nothing new.
          { session_id: req.sessionId ?? '', name: req.name, ...(req.default === true ? { default: true } : {}) },
          transport,
        ) as Record<string, unknown> | null
        return {
          outcome: 'renamed',
          runId: typeof body?.run_id === 'string' ? body.run_id : '',
          label: typeof body?.label === 'string' ? body.label : '',
          previousLabel: typeof body?.previous_label === 'string' ? body.previous_label : '',
        }
      } catch (error) {
        throw brokerToolError(error)
      }
    },

    async updateWorkingOn(workingOn) {
      // A blurb is the one field a run publishes only about itself, so the
      // request carries no target: the broker refuses any other run.
      try {
        const body = await postBroker(env, '/working_on', { working_on: workingOn }, transport) as Record<string, unknown> | null
        const stored = typeof body?.working_on === 'string' ? body.working_on : ''
        return {
          outcome: stored === '' ? 'cleared' : 'updated',
          runId: typeof body?.run_id === 'string' ? body.run_id : '',
          workingOn: stored,
        }
      } catch (error) {
        throw brokerToolError(error)
      }
    },

    async last(runId) {
      try {
        const body = await getBroker(env, `/last_message?target=${encodeURIComponent(runId)}`, transport) as Record<string, unknown> | null
        return {
          outcome: 'sent',
          label: typeof body?.label === 'string' ? body.label : undefined,
          hasRecord: body?.has_record === true,
          finalOutput: typeof body?.final_output === 'string' ? body.final_output : '',
          stopReason: typeof body?.stop_reason === 'string' ? body.stop_reason : undefined,
          truncated: body?.final_output_truncated === true,
        }
      } catch (error) {
        throw brokerToolError(error)
      }
    },
  }
}
