import type { ExtensionAPI, ExtensionContext, Theme } from '@earendil-works/pi-coding-agent'
import { randomUUID } from 'node:crypto'
import { combinePeerProviders } from './peer-provider.js'
import { Box, Text } from '@earendil-works/pi-tui'
import groupFlat from '../../../schemas/group.input.flat.json'
import { Type } from 'typebox'
import {
  BrokerHttpError,
  createBrokerChildBroker,
  createTopLevelPeerEnv,
  readClientConfig,
  registerTopLevelPeer,
  formatInboundAskBody,
  inboundAskDisplay,
  isInvalidNameRefusal,
  isValidBrokerSessionId,
  parseControlMessage,
  PEER_MESSAGE_CUSTOM_TYPE,
  postBroker,
  createActivityPublisher,
  publishHarnessName,
  publishLastTurn,
  readSubAgentEnv,
  type InboundAsk,
  type InboundAskBodyOptions,
  type InboundAskDisplay,
  type SubAgentEnv,
} from './subagent-broker.js'
import {
  answerPermissionTool,
  attachOwner,
  brokerReceiveTool,
  boundFinalOutput,
  codeFence,
  createChildMessageProvider,
  createHostMessageProvider,
  dial,
  eventsTool,
  extractTurnText,
  getSupervisorClient,
  parseLifecycleNotice,
  defaultHostLabel,
  gitToplevel,
  inspectTool,
  installAskClaims,
  isClosedSocketError,
  isTerminalStatus,
  isGenerationMismatchError,
  killTool,
  messageTool,
  normalizeTurnStopReason,
  noticeOutput,
  parsePromptMode,
  observeRun,
  peersDetails,
  peersTool,
  groupTool,
  prepareGroupArguments,
  promptTool,
  renderPeerList,
  renderPeerMatches,
  resultOutput,
  resultTool,
  shutdownTool,
  spawnTool,
  statusTool,
  Supervisor,
  SUPERVISOR_RUN_ID,
  THINKING_LEVELS,
  spawnFieldDescription,
  spawnFieldEnum,
  validateSpawnSelection,
  runWorkflowTool,
  takenLabelsFromListing,
  type AskClaims,
  type Client,
  type InspectResult,
  type LifecycleNotice,
  type MessageProvider,
  type ProviderResult,
  type ResultResult,
  type RunObserver,
  type RunSnapshot,
  type StatusListResult,
  type StatusResult,
} from '@dougbots/avenor-core'
import {
  clipText,
  finalOutputPreview,
  openRunInspector,
  renderTranscriptLines,
  sanitizeText,
  type WatchDeps,
  type WatchRunRef,
} from './watch.js'
import type { TrackedRun, RunStatusEntry, CompletionNotice } from './types.js'
import { findLiveStatusForTrackedRun, formatRunLine, statusEmoji } from './types.js'
import { countNestedRuns } from './nested-count.js'
import { resolveAgentProfile } from './agent-profile.js'
import {
  CHANNEL_DELIVERY_ERROR,
  CHANNEL_PEER_ERROR,
  CHANNEL_POLL_COMPLETED,
  CHANNEL_POLL_ERROR,
  CHANNEL_RUN_TERMINAL,
  createDeliveryErrorPayload,
  createLastTurnErrorPayload,
  createPeerErrorPayload,
  createPollCompletedPayload,
  createPollErrorPayload,
  createRunTerminalPayload,
  emitAvenorEvent,
  CHANNEL_LAST_TURN_ERROR,
} from './events.js'
import type { PeerErrorOperation, PollErrorPayload } from './events.js'
import {
  renderAnswerPermissionCall,
  renderAnswerPermissionResult,
  renderEventsCall,
  renderEventsResult,
  renderMessageResumeCall,
  renderMessageResumeResult,
  renderInspectCall,
  renderInspectResult,
  renderResultCall,
  renderResultResult,
  renderShutdownCall,
  renderShutdownResult,
  formatGroupOutput,
  renderGroupCall,
  renderGroupResult,
  renderStatusCall,
  renderStatusResult,
  renderWorkflowCall,
  renderWorkflowResult,
} from './render.js'

// statusTool returns a single StatusResult whenever the call passes runId; the
// { runs, count } list form is only possible without one.
function asStatusResult(raw: StatusResult | StatusListResult): StatusResult {
  return raw as StatusResult
}

const POLL_INTERVAL_MS = 3_000
// A peer frame's send is void — Pi swallows rejections into host-private error
// listeners — so delivery is confirmed by the frame's own message_end. An
// attempt unconfirmed this long rejects, and the queue holding the frame tries
// again.
const PEER_DELIVERY_CONFIRM_TIMEOUT_MS = 30_000
// How many attempts one inbound frame is worth. A frame that never confirms is
// held in the queue that sent it, and an unbounded retry spends a visible turn
// on every attempt, so the frame is given up on and its loss reported instead.
const MAX_PEER_FRAME_ATTEMPTS = 3
// How many confirmation windows an attempt waits out while a run is in flight
// before it is treated as unlanded. One window each: half an hour at the default.
// A run that never reaches a turn boundary must not hold the poll loop open.
const MAX_PEER_FRAME_DEFERRALS = 60
// Settled frame ids only suppress a repeat, so the ledger keeps the recent ones.
const MAX_SETTLED_PEER_FRAMES = 256
// Pi's sendUserMessage returns void and swallows async rejections, so an
// accepted prompt may never come back through message_end. Re-arm delivery
// after this long instead of leaving the run skipped with its notice unread.
const IDLE_SEND_TIMEOUT_MS = 10_000
// How long an unbounded wait holds the turn before it stops blocking and
// goes to the background; the run keeps going and the completion is
// delivered by polling.
const BACKGROUND_AFTER_MS = 120_000
// An unconfirmable send is retried at most this many times before the notice is
// left for settlement and the failure is recorded.
const MAX_IDLE_SEND_ATTEMPTS = 3
const INSPECT_LIMIT = 128
const COMPLETION_OUTPUT_CHARS = 600
const INSPECT_JSON_STRING_CHARS = 600
const INSPECT_JSON_ARRAY_ITEMS = 24
const INSPECT_JSON_OBJECT_KEYS = 24
const INSPECT_JSON_DEPTH = 8
const MAX_POLL_ERRORS = 100

export interface ExtensionDeps {
  spawnTool: typeof spawnTool
  statusTool: typeof statusTool
  eventsTool: typeof eventsTool
  answerPermissionTool: typeof answerPermissionTool
  messageTool: typeof messageTool
  promptTool: typeof promptTool
  inspectTool: typeof inspectTool
  resultTool: typeof resultTool
  brokerReceiveTool: typeof brokerReceiveTool
  shutdownTool: typeof shutdownTool
  killTool: typeof killTool
  runWorkflowTool: typeof runWorkflowTool
  /** Resolve the bound provider for one supervisor, creating it on demand. */
  hostProviderFor?: (supervisorId: string | undefined) => Promise<MessageProvider>
  /** Dial a supervisor for the default host provider; tests inject a fake client. */
  getSupervisorClient?: typeof getSupervisorClient
  /** A watch transport may decline to observe (no runtime id yet), so a test
   * double that only asserts the call can answer null. */
  observeRun: (
    client: Parameters<typeof observeRun>[0],
    options?: Parameters<typeof observeRun>[1],
  ) => RunObserver | null
  dial: typeof dial
  attachOwner: typeof attachOwner
  Supervisor: typeof Supervisor
}

const defaultDeps: ExtensionDeps = {
  spawnTool,
  statusTool,
  eventsTool,
  answerPermissionTool,
  messageTool,
  promptTool,
  inspectTool,
  resultTool,
  brokerReceiveTool,
  shutdownTool,
  killTool,
  runWorkflowTool,
  // A surface that supplies its own provider sets hostProviderFor; the default
  // is the provider cache below, bound to the singleton.
  getSupervisorClient,
  observeRun,
  dial,
  attachOwner,
  Supervisor,
}

export function statusSupervisorId(
  requestedSupervisorId: string | undefined,
  spawnedSupervisorId: string,
): string | undefined {
  return requestedSupervisorId ? spawnedSupervisorId : undefined
}

type SpawnHostParams = {
  agent?: string
  model?: string
  backend?: string
  roster_file?: string
  roster_entry?: string
}

/** Project shared spawn identity into Pi tool metadata without resolving rosters here. */
export function spawnIdentityMetadata(
  params: SpawnHostParams,
  status?: Pick<StatusResult, 'roster_file' | 'roster_entry' | 'agent' | 'model' | 'backend' | 'effective_agent' | 'effective_model' | 'effective_backend'>,
): Record<string, unknown> {
  const metadata: Record<string, unknown> = {}
  const add = (key: string, value: unknown) => {
    if (typeof value === 'string' && value.length > 0) metadata[key] = value
  }

  add('roster_file', status?.roster_file ?? params.roster_file)
  add('roster_entry', status?.roster_entry ?? params.roster_entry)
  add('effective_agent', status?.effective_agent ?? status?.agent ?? params.agent)
  add('effective_model', status?.effective_model ?? status?.model ?? params.model)
  add('effective_backend', status?.effective_backend ?? status?.backend ?? params.backend)
  return metadata
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms))
}

/** The text of a tool result's first text part; image parts carry none. */
function firstTextPart(content: Array<{ type: string; text?: string }> | undefined): string {
  return content?.find(part => part.type === 'text')?.text ?? ''
}

/** The status a tool result records; a stored transcript record may carry no details. */
function resultStatus(details: unknown): string {
  return details && typeof details === 'object' && 'status' in details ? String(details.status ?? '') : ''
}

/** Close an observer a concurrent watch assigned, ignoring a close failure. */
async function closeObserverQuietly(observer: RunObserver | null): Promise<void> {
  await observer?.close().catch(() => {})
}

function normalizeMultilinePreview(text: string | undefined, limit = COMPLETION_OUTPUT_CHARS): string | undefined {
  if (!text) return undefined
  const clean = sanitizeText(text).trim()
  if (!clean) return undefined
  const clipped = clean.length <= limit ? clean : `${clean.slice(0, Math.max(0, limit - 1))}…`
  return clipped
}

/**
 * A child's own words inside the completion's quote framing, between a fence
 * longer than any run of backticks in them: the quote marks the text as the
 * child's, and the fence keeps a code block it wrote from ending early.
 */
function quotedFencedBlock(text: string): string[] {
  const fence = codeFence(text)
  return [`> ${fence}text`, ...text.split('\n').map(line => `> ${line}`), `> ${fence}`]
}

function quotedLines(text: string | undefined): string[] {
  const preview = normalizeMultilinePreview(text)
  if (!preview) return []
  return preview.split('\n').slice(0, 8).map(line => `> ${line}`)
}

export function buildCompletionText(
  run: { runId: string; label: string },
  result: StatusResult,
  finalOutput?: string,
  noticeBody?: string,
): string {
  const lines = [
    `Sub-agent "${run.label}" finished with status **${result.status}**.`,
  ]
  // A pushed notice holds the child's whole result, so the completion shows it
  // as it stands instead of the clipped preview the status carries. Without
  // one the polled preview is all there is.
  const notice = noticeOutput(noticeBody)
  if (notice) {
    lines.push('', 'Final output:', ...quotedFencedBlock(notice))
  } else {
    const output = normalizeMultilinePreview(finalOutput ?? result.final_output)
    if (output) {
      lines.push('', 'Final output:', ...quotedLines(output))
    }
  }
  if (result.stop_reason && result.stop_reason.toUpperCase() !== result.status.toUpperCase()) {
    lines.push(`Stop reason: ${result.stop_reason}`)
  }
  if (result.session_id) {
    lines.push(`Session: \`${result.session_id}\``)
  }
  lines.push(
    '',
    `Call \`avenor_inspect\` with \`run_id: "${run.runId}"\` for the bounded transcript/snapshot, or \`avenor_message\` with \`action: "resume"\` to iterate.`,
  )
  return lines.join('\n')
}

function buildWaitingText(run: { runId: string; label: string; agent?: string }, status: StatusResult): string {
  const perm = status.pending_permission
  const agent = run.agent ?? status.effective_agent ?? status.agent ?? 'roster'
  const lines = [
    `Sub-agent "${run.label}" (${agent}) is waiting for input.`,
  ]
  if (perm) {
    lines.push(
      `Permission request: ${perm.description}`,
      `To answer: call \`avenor_answer_permission\` with run_id "${run.runId}", option_id "allow_once" | "allow_always" | "deny"`,
    )
  } else if (status.phase_label) {
    lines.push(`Question: ${status.phase_label}`)
  }
  if (!perm) {
    lines.push(
      `Use \`avenor_message\` with \`action: "resume"\` and target "${run.runId}" to respond, or \`avenor_inspect\` to review context first.`,
    )
  }
  return lines.join('\n')
}

export { isTerminalStatus }

export function renderStatusLines(entries: RunStatusEntry[]): string[] {
  const active = entries.filter(e => !isTerminalStatus(e.status))
  if (active.length === 0) return []

  return active.map(e => {
    const emoji = statusEmoji(e.status)
    const perm = e.pendingPermission ? ' 🔒' : ''
    const phase = e.phaseLabel ? ` [${e.phaseLabel}]` : ''
    const nested = e.nestedCount ? ` +${e.nestedCount}` : ''
    return `${emoji} ${e.label} — ${e.status}${phase}${perm}${nested}`
  })
}

export function compactWhitespace(text: string | undefined, limit = 100): string | undefined {
  const clipped = clipText(text, limit)
  return clipped ? clipped.replace(/\s+/g, ' ').trim() : undefined
}

function snapshotProgressText(label: string, snapshot: RunSnapshot): string {
  if (snapshot.pending_permission) {
    return `[blocked] ${label} — permission: ${snapshot.pending_permission.description}`
  }

  const phase = snapshot.phase_label ? ` (${snapshot.phase_label})` : snapshot.phase ? ` (${snapshot.phase})` : ''
  const liveTool = snapshot.live_tools[snapshot.live_tools.length - 1]
  if (liveTool) {
    const toolName = liveTool.title ?? liveTool.kind ?? 'tool'
    const preview = compactWhitespace(liveTool.preview, 80)
    return `${label}${phase} — ${toolName}${preview ? `: ${preview}` : ''}`
  }

  const last = snapshot.transcript[snapshot.transcript.length - 1]
  const transcriptWidth = 160
  const rendered = last
    ? compactWhitespace(
        renderTranscriptLines(
          { ...snapshot, transcript: [last], live_tools: [], pending_permission: undefined },
          transcriptWidth,
          {
            fg: (_color: string, text: string) => text,
            bg: (_color: string, text: string) => text,
            bold: (text: string) => text,
            italic: (text: string) => text,
          } as Theme,
        )[0],
        80,
      )
    : undefined

  return `${label}${phase}${rendered ? ` — ${rendered}` : ''}`
}

function boundJsonValue(value: unknown, depth = 0): unknown {
  if (depth >= INSPECT_JSON_DEPTH) return '[truncated]'
  if (typeof value === 'string') {
    const clean = sanitizeText(value)
    return clean.length <= INSPECT_JSON_STRING_CHARS
      ? clean
      : `${clean.slice(0, INSPECT_JSON_STRING_CHARS - 1)}…`
  }
  if (Array.isArray(value)) {
    return value
      .slice(Math.max(0, value.length - INSPECT_JSON_ARRAY_ITEMS))
      .map(item => boundJsonValue(item, depth + 1))
  }
  if (!value || typeof value !== 'object') return value
  const result: Record<string, unknown> = {}
  for (const [key, item] of Object.entries(value).slice(0, INSPECT_JSON_OBJECT_KEYS)) {
    result[key] = boundJsonValue(item, depth + 1)
  }
  return result
}

export function buildInspectPayload(result: InspectResult): Record<string, unknown> {
  const finalOutput = finalOutputPreview(result.status, result.snapshot)
  return boundJsonValue({
    run_id: result.run_id,
    label: result.label,
    status: result.status,
    snapshot: result.snapshot,
    transcript: result.transcript,
    tools: result.tools,
    live_tools: result.live_tools,
    permissions: result.permissions,
    pending_permission: result.pending_permission,
    final_output: finalOutput,
  }) as Record<string, unknown>
}

function toWatchRunRef(run: TrackedRun): WatchRunRef {
  return {
    runId: run.runId,
    label: run.label,
    agent: run.agent,
    runtimeId: run.runtimeId,
    supervisorId: run.supervisorId,
  }
}

/**
 * Namespace a run id by its supervisor so runs on different supervisors can
 * never collide or be correlated, even when they share runtime ids (e.g.
 * `rt_1`). An undefined supervisorId denotes the singleton namespace. The
 * NUL separator cannot appear in socket paths or generated run ids, so the
 * singleton and each explicit supervisor stay disjoint.
 */
function trackedRunKey(supervisorId: string | undefined, runId: string): string {
  return `${supervisorId ?? ''}\u0000${runId}`
}

export interface ExtensionOptions {
  /** Polling cadence; injectable so tests can drive deterministic ticks. */
  pollIntervalMs?: number
  /** How long an unconfirmed idle completion send waits before re-arming;
   * injectable so tests can exercise the timeout without fixed sleeps. */
  idleSendTimeoutMs?: number
  /** How long an unconfirmed peer frame send waits before the queue retries;
   * injectable so tests can exercise the timeout without fixed sleeps. */
  peerDeliveryConfirmTimeoutMs?: number
  /** How long a blocking wait holds the turn before it backgrounds;
   * injectable so tests can exercise the boundary without fixed sleeps. */
  backgroundAfterMs?: number
  /** Overrides broker-credential autodetection for sub-agent broker mode (tests). */
  subAgentEnv?: SubAgentEnv | null
  /** Explicit central broker configuration; null disables top-level participation. */
  topLevelBrokerUrl?: string | null
}

export function createExtension(deps: ExtensionDeps = defaultDeps, options: ExtensionOptions = {}) {
  return async function (pi: ExtensionAPI) {
    const pollIntervalMs = options.pollIntervalMs ?? POLL_INTERVAL_MS
    const idleSendTimeoutMs = options.idleSendTimeoutMs ?? IDLE_SEND_TIMEOUT_MS
    const peerDeliveryConfirmTimeoutMs = options.peerDeliveryConfirmTimeoutMs ?? PEER_DELIVERY_CONFIRM_TIMEOUT_MS
    const backgroundAfterMs = options.backgroundAfterMs ?? BACKGROUND_AFTER_MS
    let telemetryGeneration = 0
    const trackedRuns = new Map<string, TrackedRun>()
    let pollingActive = false
    let pollingGeneration = 0
    let pollInFlight: Promise<RunStatusEntry[]> | null = null
    let sessionCtx: ExtensionContext | null = null
    let pollingErrorCount = 0
    const pollingErrors: PollErrorPayload[] = []
    let lastStatusEntries: RunStatusEntry[] = []
    let sessionGeneration = 0
    // True from session_before_compact until session_compact, session_start,
    // or the next before_agent_start — a cancelled compaction never fires
    // session_compact, so the turn boundary clears the gate defensively. An
    // idle completion sent during compaction can be rejected by the prompt
    // path, so delivery waits and leaves the notice unread.
    let compacting = false
    // A last-turn record failure is reported once per episode, keyed on the
    // supervisor instance object (supervisorId is the socket path, which is
    // constant across replacements within one process); null means no latch.
    // The latch clears when a record succeeds again, the host providers are
    // rebound wholesale, or a new session starts; the guard also clears it
    // when the supervisor instance changes, because a replacement supervisor
    // starts its own episode. Evicting one binding must not clear the latch,
    // or an unhealthy supervisor would be re-reported on every turn end.
    let lastTurnFailureReportedFor: unknown = null

    // Registry of in-flight blocking waits (avenor_result, spawn with
    // wait=true). When any run reaches a stopping point — a terminal state, a
    // pending permission, or an inbound ask — waits are interrupted so the
    // agent regains control instead of staying blocked until every parallel
    // run resolves (or until the ask it should answer is answered).
    interface StoppingPoint {
      runId: string
      label?: string
      status: string
      /** Set for non-sibling aborts (session shutdown) that must not take the
       * sibling-interrupt branch: no run stopped, and no auto-delivery can
       * follow once polling has stopped. */
      synthetic?: boolean
    }
    interface PendingWait {
      runKey: string
      interrupt: (stop: StoppingPoint) => void
    }
    const pendingWaits = new Set<PendingWait>()

    /** The agent-facing prose clause for a stopping point. A synthetic status
     * such as `asking` has no run-status spelling, so it must not appear raw in
     * this prose. Structured payloads still carry the raw status (the
     * avenor_result JSON reports it as `interrupted_by.status`) so consumers can
     * check it. */
    function describeStoppingPoint(stop: StoppingPoint): string {
      if (stop.status === 'waiting') return 'reached a permission request'
      if (stop.status === 'asking') return 'asked a question for you'
      return `reached ${stop.status}`
    }

    /** Snapshot-copy, delete before interrupt: one loop owns the registry
     * invariant, so a re-entrancy or ordering change lands in one place. */
    function interruptWaits(matches: (wait: PendingWait) => boolean, stop: StoppingPoint): void {
      for (const wait of [...pendingWaits]) {
        if (!matches(wait)) continue
        pendingWaits.delete(wait)
        wait.interrupt(stop)
      }
    }

    function interruptPendingWaits(stop: StoppingPoint, excludeRunKey?: string): void {
      interruptWaits(wait => wait.runKey !== excludeRunKey, stop)
    }

    /** Interrupt only the waits bound to one run. A wait that backgrounds
     * itself (or is backgrounded by command) must not wake siblings waiting
     * on other runs, unlike a run's own stopping point. */
    function interruptWaitsForRun(runKey: string, stop: StoppingPoint): void {
      interruptWaits(wait => wait.runKey === runKey, stop)
    }

    function registerPendingWait(runKey: string, interrupt: PendingWait['interrupt']): PendingWait {
      const wait: PendingWait = { runKey, interrupt }
      pendingWaits.add(wait)
      return wait
    }

    /** An inbound ask is a stopping point: the asker cannot finish until it is
     * answered, so every blocking wait returns, the asker's own wait included. */
    function interruptWaitsForAsk(ask: { from_run_id: string }): void {
      interruptPendingWaits({ runId: ask.from_run_id, status: 'asking' })
    }

    // Inbound frames keyed by the broker message id they arrive under. The
    // frame, not the attempt, is what a landing settles: the same id surfacing
    // twice would spend a turn repeating a message the session already showed,
    // and a landing that arrives after its own attempt timed out still settles
    // the frame, so the queued retry is dropped instead of sent.
    interface PeerFrame {
      /** No further send is worth making: the frame landed, or its budget is spent. */
      settled: boolean
      /** The session holds this frame: its body reached the transcript. */
      landed: boolean
      /** Attempts spent sending it. */
      attempts: number
      /** Attempts awaiting this frame's landing. */
      waiting: Array<() => void>
    }
    const peerFrames = new Map<string, PeerFrame>()

    function peerFrame(id: string): PeerFrame {
      const known = peerFrames.get(id)
      if (known) return known
      const frame: PeerFrame = { settled: false, landed: false, attempts: 0, waiting: [] }
      peerFrames.set(id, frame)
      return frame
    }

    /** Keep the ledger bounded. A settled id only suppresses a repeat, so the
     * oldest settled entries go once it grows past the cap; an id whose entry
     * is gone can surface once more, which is the price of not holding one
     * record per message for the life of the session. */
    function pruneSettledPeerFrames(): void {
      if (peerFrames.size <= MAX_SETTLED_PEER_FRAMES) return
      for (const [id, frame] of peerFrames) {
        if (peerFrames.size <= MAX_SETTLED_PEER_FRAMES) return
        if (frame.settled && frame.waiting.length === 0) peerFrames.delete(id)
      }
    }

    /** Surface one inbound peer message: hand the body to the session, and for
     * an ask remember it so a reply can reach the asker, then let every
     * blocking wait return. Delivery comes first so a throw leaves the waits
     * waiting on an ask the agent never saw, rather than reporting an ask it
     * cannot answer. A tell has no reply edge: expects_reply alone decides, so
     * a tell is delivered unregistered, uninterrupting, and without the reply
     * instruction — the same decision the hooks' frames make. */
    async function surfaceInboundAsk(
      pending: Map<string, { from_run_id: string; message_id: string }>,
      ask: InboundAsk,
      heading: string,
    ): Promise<void> {
      // No role: the wire carries none the broker stamps, so a payload's claim to
      // one is the sender's to make up.
      if (!ask.expects_reply) {
        // The heading parameter names the ask reader; a tell is always a
        // peer's message, so its heading is fixed here. The reply line is the
        // formatter's own decision, derived from expects_reply.
        await deliverPeerFrame(ask, { heading: 'Message from peer' })
        return
      }
      // A frame that never landed opened no edge: nothing was read, so nothing
      // is registered to answer and no wait is woken for an unreadable question.
      if (!await deliverPeerFrame(ask, { heading })) return
      pending.set(ask.message_id, { from_run_id: ask.from_run_id, message_id: ask.message_id })
      interruptWaitsForAsk(ask)
    }

    /** Deliver one inbound peer frame as a custom message. The model reads the
     * full body (notice and reply instruction included); the registered
     * 'avenor-peer-message' renderer shows the session log only the header and
     * the sender's text, so provenance framing stays model-only. A steer
     * reaches a streaming run mid-flight and triggerTurn starts one when idle,
     * matching sendUserMessage's delivery without pinning the frame to the
     * user-message transcript shape.
     *
     * Pi's sendMessage is void and swallows rejections into host-private error
     * listeners, so failure cannot be awaited. Delivery is tracked explicitly:
     * the send is confirmed by the frame's own message_end landing in the
     * transcript (every path that lands it — idle append or steering-queue
     * drain — emits that event with the same message), and an attempt
     * unconfirmed within the timeout rejects. The rejection is what the queues
     * act on: the sub-agent path leaves the frame queued and the host path
     * parks it for redelivery, and the loss reports under the deliver
     * operation. A frame the session already surfaced is dropped, and an
     * attempt budget stops a frame that never confirms from looping.
     *
     * Resolves true when the session holds the frame — landed in this attempt,
     * or already landed before — and false when the frame is gone without one:
     * budget spent, or a nameless send that timed out. A caller opening a reply
     * edge needs that distinction, not just "did this attempt send". */
    function deliverPeerFrame(ask: InboundAsk, options: InboundAskBodyOptions): Promise<boolean> {
      // The broker stamps an id on every row it queues, so a row without one was
      // hand-queued and nothing links its redeliveries. It gets an id for the
      // landing to settle, and a timeout reports its loss instead of rejecting:
      // the queue moves on, so this frame is never sent twice.
      const unaddressed = ask.message_id === ''
      const id = unaddressed ? `unaddressed:${randomUUID()}` : ask.message_id
      const frame = peerFrame(id)
      // A settled frame still answers for the session: a landing that arrived
      // after its attempt expired is what opens an ask's reply edge on the
      // queued retry.
      if (frame.settled) return Promise.resolve(frame.landed)
      if (frame.attempts >= MAX_PEER_FRAME_ATTEMPTS) {
        frame.settled = true
        pruneSettledPeerFrames()
        reportPeerFailure('deliver', new Error(`${describePeerFrame(ask)} was never confirmed after ${frame.attempts} attempts`))
        return Promise.resolve(false)
      }
      return new Promise<boolean>((resolve, reject) => {
        let timer: ReturnType<typeof setTimeout> | undefined
        let deferred = 0
        const settle = () => {
          clearTimeout(timer)
          frame.settled = true
          frame.landed = true
          frame.waiting = frame.waiting.filter(waiting => waiting !== settle)
          pruneSettledPeerFrames()
          // A delivered frame ends the delivery-failure episode, so a failure
          // after healthy delivery reports again instead of staying latched.
          clearPeerFailure('deliver')
          resolve(true)
        }
        const expire = () => {
          // A steered frame lands when the turn in flight reaches its next
          // boundary, so a session with a run in flight cannot confirm inside
          // any window this extension chooses. Waiting again spends no attempt:
          // only an idle session that lands nothing is a lost frame. The
          // deferral is bounded so a run that never reaches a boundary cannot
          // hold the poll loop open forever.
          if (sessionCtx?.isIdle() === false && deferred < MAX_PEER_FRAME_DEFERRALS) {
            deferred++
            return arm()
          }
          frame.waiting = frame.waiting.filter(waiting => waiting !== settle)
          if (!unaddressed) {
            // The queues report this rejection, and the episode latch lets only
            // the first report through, so it has to name the frame it lost.
            reject(new Error(`${describePeerFrame(ask)} was not confirmed`))
            return
          }
          frame.settled = true
          pruneSettledPeerFrames()
          reportPeerFailure('deliver', new Error(`${describePeerFrame(ask)} was never confirmed and stays unread`))
          resolve(false)
        }
        const arm = () => {
          timer = setTimeout(expire, peerDeliveryConfirmTimeoutMs)
          timer.unref?.()
        }
        arm()
        frame.attempts++
        frame.waiting.push(settle)
        sendPeerFrame(ask, options, id)
      })
    }

    /** A frame named for a person reading a loss report; a hand-queued row has
     * no id to quote. */
    function describePeerFrame(ask: InboundAsk): string {
      return ask.message_id === '' ? 'an unaddressed frame' : `message ${ask.message_id}`
    }

    /** Hand one peer frame to the session. `frameId` names the row the frame
     * settles, so a landing confirms the frame rather than the attempt that
     * sent it. */
    function sendPeerFrame(ask: InboundAsk, options: InboundAskBodyOptions, frameId: string): void {
      pi.sendMessage(
        {
          customType: PEER_MESSAGE_CUSTOM_TYPE,
          content: formatInboundAskBody(ask, options),
          display: true,
          details: { ...inboundAskDisplay(ask, options), frame_id: frameId },
        },
        { triggerTurn: true, deliverAs: 'steer' as const },
      )
    }

    interface InterruptibleWait {
      signal: AbortSignal
      readonly stopped: StoppingPoint | undefined
      dispose(): void
    }

    function createInterruptibleWait(runKey: string, signal: AbortSignal | undefined): InterruptibleWait {
      const controller = new AbortController()
      let stopped: StoppingPoint | undefined
      const onSignalAbort = () => controller.abort()
      if (signal?.aborted) controller.abort()
      else signal?.addEventListener('abort', onSignalAbort)
      const pending = registerPendingWait(runKey, (stop) => {
        if (controller.signal.aborted) return
        stopped = stop
        controller.abort()
      })
      return {
        signal: controller.signal,
        get stopped() {
          return stopped
        },
        dispose() {
          pendingWaits.delete(pending)
          signal?.removeEventListener('abort', onSignalAbort)
        },
      }
    }

    interface InterruptedBy {
      run_id: string
      label?: string
      status: string
    }

    /** Prose shown to the model when a wait gave the turn back before the run
     * finished. Delivery is armed, so the completion starts the next turn. */
    const BACKGROUND_NOTE =
      'The wait was moved to the background; this run keeps going and its final result is delivered automatically and starts your next turn, so end your turn instead of re-polling.'

    type InterruptedResult = ResultResult & { interrupted_by?: InterruptedBy }
    type BackgroundedResult = ResultResult & { backgrounded: true; note: string }

    /** Build the early return for a wait that stopped without its own result:
     * a sibling stopping point interrupted it, or it backgrounded itself at
     * the wait bound. When the awaited run itself has since reached a stopping
     * point, deliver its real state instead of an interruption notice. The
     * probe and redelivery use the caller's original run reference, matching
     * the non-interrupted path: a label can resolve canonically to a newer run
     * than the one this call first bound to, and the reconciliation below
     * handles that divergence the same way. A caller that omitted
     * supervisor_id still probes through the bound run's supervisor. */
    async function resultAfterInterrupt(
      params: { run_id: string; supervisor_id?: string; wait?: boolean; timeout?: string; signal?: AbortSignal },
      stop: StoppingPoint,
      tracked: TrackedRun | undefined,
      /** A pending permission is a stopping point for a sibling interrupt,
       * redelivered inline. A backgrounded wait must give the turn back even
       * when the probe shows the run waiting, so it passes false. */
      options: { redeliverWaiting?: boolean } = {},
    ): Promise<InterruptedResult> {
      const runId = params.run_id
      const supervisorId = params.supervisor_id ?? tracked?.supervisorId
      let current: StatusResult | undefined
      try {
        const raw = await deps.statusTool({ runId, supervisorId, view: 'full' })
        current = asStatusResult(raw)
      } catch {
        // Status unavailable; report the interruption without run state.
      }
      const stoppedItself = current !== undefined
        && (isTerminalStatus(current.status) || (options.redeliverWaiting !== false && current.status === 'waiting'))
      if (stoppedItself) {
        try {
          // Fresh signal: the wait's own controller is already aborted. The
          // caller's timeout still bounds the redelivery.
          const fresh = await deps.resultTool({ runId, supervisorId, wait: true, timeout: params.timeout, signal: params.signal })
          return { ...fresh, interrupted_by: { run_id: stop.runId, label: stop.label, status: stop.status } }
        } catch {
          // Fall through to the minimal shape below.
        }
      }
      return {
        run_id: current?.run_id ?? runId,
        label: current?.label ?? runId,
        status: current?.status ?? 'running',
        // Never claim ready without the output in hand: the caller drops
        // the run's tracking and suppresses the delivery that still owns
        // the result.
        ready: false,
        ...(current?.pending_permission && { pending_permission: current.pending_permission }),
        interrupted_by: { run_id: stop.runId, label: stop.label, status: stop.status },
      }
    }

    /** Build the early return for a wait that backgrounded itself: the same
     * probe and redelivery as a sibling interrupt, but the payload reports
     * the backgrounding instead of a sibling that caused it. When the
     * redelivery already holds the output, the plain result returns — the
     * backgrounding markers would claim work is pending that is in hand. */
    async function resultAfterBackground(
      params: { run_id: string; supervisor_id?: string; wait?: boolean; timeout?: string; signal?: AbortSignal },
      tracked: TrackedRun | undefined,
    ): Promise<InterruptedResult | BackgroundedResult> {
      const stop: StoppingPoint = { runId: tracked?.runId ?? params.run_id, status: 'backgrounded' }
      const { interrupted_by, ...result } = await resultAfterInterrupt(params, stop, tracked, { redeliverWaiting: false })
      void interrupted_by
      if (result.ready) return result
      return {
        ...result,
        backgrounded: true,
        note: result.pending_permission
          ? 'The wait was moved to the background; the run is waiting for a permission, which you can answer with avenor_answer_permission.'
          : BACKGROUND_NOTE,
      }
    }

    // Sub-agent broker mode: when the avenor pi provider launches a pi
    // sub-process it injects broker credentials via AVENOR_BROKER_URL /
    // AVENOR_RUN_ID / AVENOR_BROKER_TOKEN. In that mode this extension polls
    // its own run for inbound asks (a host calling the merged message tool on
    // it) and lets the sub-agent answer through the child broker, instead of
    // acting as a top-level host.
    const subAgentEnv = options.subAgentEnv !== undefined ? options.subAgentEnv : readSubAgentEnv()
    const isSubAgentBrokerMode = subAgentEnv !== null
    const hasChildBrokerEnv = Boolean(process.env.AVENOR_RUN_ID || process.env.AVENOR_BROKER_TOKEN || process.env.AVENOR_RUNTIME_ID)
    const clientConfig = options.subAgentEnv !== undefined || hasChildBrokerEnv ? null : readClientConfig(process.env)
    const topLevelBrokerUrl = options.topLevelBrokerUrl !== undefined ? options.topLevelBrokerUrl
      : options.subAgentEnv !== undefined ? null
        : process.env.AVENOR_BROKER_URL || clientConfig?.broker_url || null
    const sameBrokerURL = (a: string | null, b: string) => {
      if (typeof a !== 'string') return false
      try {
        const ua = new URL(a)
        const ub = new URL(b)
        if (ua.protocol !== ub.protocol) return false
        const norm = (u: URL) => {
          let host = u.hostname.toLowerCase()
          if (host === 'localhost' || host === '::1' || host === '[::1]' || host === '127.0.0.1') host = '127.0.0.1'
          let port = u.port
          if (port === '') port = u.protocol === 'https:' ? '443' : u.protocol === 'http:' ? '80' : ''
          return host + ':' + port
        }
        return norm(ua) === norm(ub)
      } catch {
        return false
      }
    }
    const topLevelNodeToken = process.env.AVENOR_NODE_TOKEN
      || (clientConfig !== null && sameBrokerURL(topLevelBrokerUrl, clientConfig.broker_url) ? clientConfig.node_token : '')
    let topLevelEnv: SubAgentEnv | null = null
    let topLevelSessionId = ''
    let topLevelStatus: 'idle' | 'running' = 'idle'
    let activityWrites = Promise.resolve()
    let centralSessionAbort: AbortController | null = null
    let centralTurnWrites: Promise<void> = Promise.resolve()
    let centralTurnSequence = 0
    let centralPendingTurn: { sequence: number; generation: number; final_output: string; stop_reason: string; truncated: boolean } | null = null
    let topLevelRegistered = false
    let defaultLabelPosted = false
    let topLevelError: Error | null = null
    let topLevelTerminal = false
    let peerPollAbort: AbortController | null = null
    /** Peer operations that have already raised their one notice this episode. */
    const peerFailureReported = new Set<string>()
    let subAgentPollTimer: ReturnType<typeof setTimeout> | null = null
    // Bumped on every start/stop so an in-flight tick cannot reschedule
    // itself after the poll was stopped.
    let subAgentPollGeneration = 0
    // pending inbound asks keyed by broker message_id so a reply can reach the asker.
    const subAgentPendingAsks = new Map<string, { from_run_id: string; message_id: string }>()

    function stopSubAgentPoll(): void {
      subAgentPollGeneration++
      peerPollAbort?.abort()
      peerPollAbort = null
      if (subAgentPollTimer) {
        clearTimeout(subAgentPollTimer)
        subAgentPollTimer = null
      }
    }

    // The harness owns the session's user-defined name, and the broker lets it
    // outrank any name the model set for itself. Pi reports renames that go
    // through the session API (RPC hosts, other extensions) as
    // `session_info_changed`, which publishes immediately. The manager is also
    // read before every turn. An unchanged name is not republished. `null`
    // means nothing has been published yet, so a failed publish is retried.
    let publishedSessionName: { name: string | undefined } | null = null

    // Publishes are serialized: the broker applies last-writer-wins, so an
    // older POST landing after a newer one would leave it holding a stale name.
    let publishChain: Promise<void> = Promise.resolve()
    // A name the broker refused as invalid can never be accepted, so it is
    // remembered and not republished; a different name is still sent.
    let refusedSessionName: string | null = null

    // The name the harness gives this session: Pi's own session name, then the
    // environment's for a top-level session.
    function harnessSessionName(manager: { getSessionName?: () => string | undefined }): string | undefined {
      return manager.getSessionName?.() ?? (topLevelEnv ? process.env.AVENOR_SESSION_NAME ?? process.env.AVENOR_LABEL : undefined)
    }

    function publishSessionName(ctx: ExtensionContext): Promise<void> {
      const env = subAgentEnv ?? (topLevelRegistered ? topLevelEnv : null)
      if (!env) return publishChain
      // The event context does not always carry a session manager. A manager
      // that is missing is not the same as a cleared name: with nothing to read
      // the publish is skipped, because sending an empty name would clobber the
      // broker's copy of a name the harness may still hold. A manager that is
      // present but reports undefined is a real clear and still publishes.
      const manager = (ctx as { sessionManager?: { getSessionName?: () => string | undefined } }).sessionManager
      if (!manager || typeof manager.getSessionName !== 'function') return publishChain
      const name = harnessSessionName(manager)
      if (publishedSessionName && publishedSessionName.name === name) return publishChain
      if (refusedSessionName === name) return publishChain
      // Record the attempt before it lands so a second read of the same name
      // while the first is in flight does not publish twice; a failed publish
      // forgets the attempt so the next turn retries.
      const attempt = { name }
      publishedSessionName = attempt
      publishChain = publishChain.then(async () => {
        try {
          await publishHarnessName(env, name)
          refusedSessionName = null
          clearPeerFailure('session-name')
        } catch (error) {
          if (isInvalidNameRefusal(error)) {
            // Retrying a name the broker refuses only costs a failed POST every
            // turn; a name that changes to a different value is sent again.
            refusedSessionName = name ?? null
            reportPeerFailure('session-name', error, { message: '[avenor] session_name_set refused' })
            return
          }
          // A later publish may already hold a newer record; only forget this
          // attempt's own record so that newer name is not re-published twice.
          if (publishedSessionName === attempt) publishedSessionName = null
          reportPeerFailure('session-name', error, { message: '[avenor] session_name_set failed' })
        }
      })
      return publishChain
    }

    async function startSubAgentPoll(): Promise<void> {
      const env = subAgentEnv ?? topLevelEnv
      if (!env) return
      stopSubAgentPoll()
      const abort = new AbortController()
      peerPollAbort = abort
      const generation = subAgentPollGeneration
      const intervalMs = options.pollIntervalMs ?? 2000
      let consecutiveFailures = 0
      // Whether this episode has already reported a refusal. A class flip
      // mid-episode reports immediately and once: transient failures spend
      // the 1/3 gate, but the refusal the broker will keep repeating must be
      // heard even when it arrives at tick four or later.
      let episodeReportedRefusal = false
      const queuedMessages: Array<Record<string, unknown>> = []
      async function deliverQueuedMessages(): Promise<void> {
        while (queuedMessages.length > 0) {
          const msg = queuedMessages[0]
          const ask = parseControlMessage(msg)
          if (ask) {
            // The tell branch lives inside surfaceInboundAsk: expects_reply
            // alone decides, in every mode. A delivery failure stops this
            // pass with the failed frame still queued — the next tick
            // retries it ahead of the frames that follow, and the failure
            // never touches the broker-health machinery in the tick's catch.
            try {
              await surfaceInboundAsk(subAgentPendingAsks, ask, 'Inbound ask')
            } catch (error) {
              reportPeerFailure('deliver', error, { deliver: notifyOrLog })
              return
            }
          }
          queuedMessages.shift()
        }
      }
      // Recursive setTimeout (not setInterval): a slow poll must not overlap
      // the next tick and surface asks out of order.
      // Which step the tick is on, so a failure is reported as the operation that
      // failed. A registration retried from here is still a registration, and a
      // companion keying on `operation` must not see it as a poll failure.
      let attemptedRegistration = false
      const tick = async (): Promise<void> => {
        try {
          if (topLevelEnv && !topLevelRegistered) {
            if (topLevelTerminal) return
            attemptedRegistration = true
            await registerCentralPeer(abort.signal)
            attemptedRegistration = false
          }
          await deliverQueuedMessages()
          // The broker encodes an empty queue as JSON null.
          const msgs = ((await postBroker(env, '/poll-control', {}, fetch, AbortSignal.any([abort.signal, AbortSignal.timeout(15000)]))) ?? []) as Array<Record<string, unknown>>
          if (generation !== subAgentPollGeneration) return
          if (consecutiveFailures >= 3) {
            if (topLevelEnv) sessionCtx?.ui.notify('[avenor] central broker poll recovered', 'info')
          }
          // Any clean poll ends the failure episode — a brief one-tick outage
          // clears the latch too, so the next episode still reports.
          if (consecutiveFailures > 0) clearPeerFailure('poll')
          episodeReportedRefusal = false
          consecutiveFailures = 0
          queuedMessages.push(...msgs)
          await deliverQueuedMessages()
          await publishCentralTurn()
        } catch (error) {
          // Broker unreachable while it is starting up is expected; persistent
          // failure (e.g. a rejected token) must not stay silent.
          if (generation !== subAgentPollGeneration) return
          const operation: PeerErrorOperation = attemptedRegistration ? 'register' : 'poll'
          attemptedRegistration = false
          if (topLevelEnv && peerFailureTerminal(operation, error)) {
            topLevelError = new Error('the central peer identity was refused; start a new session to register again')
            topLevelTerminal = true
            reportPeerFailure(operation, error, {
              terminal: true,
              message: '[avenor] the central peer identity is no longer accepted; start a new session',
            })
            return
          }
          consecutiveFailures++
          const refusal = peerFailureTerminal(operation, error)
          if (refusal && !episodeReportedRefusal) {
            episodeReportedRefusal = true
            reportPeerFailure(operation, error)
          } else if (consecutiveFailures === 1 || consecutiveFailures === 3) {
            reportPeerFailure(operation, error)
          }
        }
        if (generation !== subAgentPollGeneration) return
        subAgentPollTimer = setTimeout(() => void tick(), intervalMs)
        subAgentPollTimer.unref?.()
      }
      subAgentPollTimer = setTimeout(() => void tick(), intervalMs)
      subAgentPollTimer.unref?.()
    }

    // Host asks belong to this extension instance, not to other Pi sessions.
    let hostPollTimer: ReturnType<typeof setTimeout> | null = null
    // Bumped on every start/stop so an in-flight tick cannot deliver or
    // reschedule itself after the poll was invalidated.
    let hostPollGeneration = 0
    // The broker generation this poll is bound to. The first tick preflights
    // once, and a generation mismatch rebinds once instead of retrying the
    // dead binding forever.
    let hostReceiveGeneration: string | undefined
    // pending inbound asks keyed by broker message_id so a reply can reach the asker.
    const hostPendingAsks = new Map<string, { from_run_id: string; message_id: string }>()
    // Drained asks awaiting delivery. The receive consumes the broker queue,
    // so a failed delivery parks the ask here — the same redelivery contract
    // the sub-agent path honors with queuedMessages — instead of losing it.
    const hostDeliveryQueue: InboundAsk[] = []

    function stopHostAskPoll(): void {
      hostPollGeneration++
      if (hostPollTimer) {
        clearTimeout(hostPollTimer)
        hostPollTimer = null
      }
    }

    function startHostAskPoll(): void {
      stopHostAskPoll()
      const generation = hostPollGeneration
      const intervalMs = options.pollIntervalMs ?? 2000
      // Recursive setTimeout (not setInterval): a slow receive must not overlap
      // the next tick and surface asks out of order. The receive itself is
      // bounded by the interval, and the elapsed wait is subtracted from the
      // next delay so the cadence stays the same.
      const tick = async (): Promise<void> => {
        const startedAt = Date.now()
        try {
          const receive = () => {
            if (topLevelBrokerUrl && !deps.Supervisor.currentInstance?.()) {
              hostReceiveGeneration = undefined
              return Promise.resolve({ asks: [], generation: undefined })
            }
            return hostReceiveGeneration
              ? deps.brokerReceiveTool({ generation: hostReceiveGeneration, timeout_ms: intervalMs })
              : deps.brokerReceiveTool({ timeout_ms: intervalMs })
          }
          let received
          try {
            received = await receive()
          } catch (error) {
            if (!hostReceiveGeneration || !isGenerationMismatchError(error)) throw error
            // One rebind: the next call preflights and binds the new broker.
            hostReceiveGeneration = undefined
            // The cached providers carry the old generation, so a send through
            // them would be refused as not-sent; drop them and redial instead.
            disposeHostProviders()
            received = await receive()
          }
          if (generation !== hostPollGeneration) return
          if (received.generation) hostReceiveGeneration = received.generation
          for (const ask of received.asks) {
            // New asks line up behind the redeliveries they must not overtake.
            hostDeliveryQueue.push(ask)
          }
          while (hostDeliveryQueue.length > 0) {
            const ask = hostDeliveryQueue[0]
            // A lifecycle notice for a run this session tracks is the push
            // path's notification: it renders here with this host's own text
            // and never reaches the model as a peer frame. The notice's
            // header names the child run, and the lookup is scoped to the
            // supervisor the ask poll serves — a same-id run tracked from
            // another supervisor must never bind the push, and an ambiguous
            // id resolves to nothing rather than to a first hit. A notice
            // for an untracked run (a foreign child, or tracking the session
            // lost) falls through and is delivered verbatim, so the
            // transition is still heard.
            const notice = parseLifecycleNotice(ask.message)
            const pushRun = notice !== undefined ? resolveLifecyclePushRun(notice.childId) : undefined
            if (notice !== undefined) {
              if (pushRun) {
                try {
                  const handled = await deliverLifecyclePush(pushRun, notice)
                  if (!handled) {
                    // A blocking call owns this run's delivery right now; the
                    // notice stays queued and the next tick retries it after
                    // that call has rendered the transition itself.
                    break
                  }
                } catch (error) {
                  // Same redelivery contract as a failed ask: the notice stays
                  // queued ahead of the frames that follow.
                  reportPeerFailure('deliver', error, { deliver: notifyOrLog })
                  break
                }
                hostDeliveryQueue.shift()
                continue
              }
              if (suppressedLifecycle.has(ask.from_run_id) || suppressedLifecycle.has(notice.childId)) {
                // The transition was already reported by a blocking result or
                // spawn whose run has left tracking: the record is dropped
                // rather than delivered as a raw duplicate frame.
                suppressedLifecycle.delete(ask.from_run_id)
                suppressedLifecycle.delete(notice.childId)
                hostDeliveryQueue.shift()
                continue
              }
            }
            try {
              await surfaceInboundAsk(hostPendingAsks, ask, 'Ask from sub-agent')
            } catch (error) {
              // The failed ask stays queued — the next tick retries it ahead
              // of the asks that follow — and the loss reports under its own
              // operation rather than the broker's health.
              reportPeerFailure('deliver', error, { deliver: notifyOrLog })
              break
            }
            hostDeliveryQueue.shift()
          }
        } catch {
          // No supervisor/broker yet — this is expected until a supervisor starts a broker.
        }
        if (generation !== hostPollGeneration) return
        hostPollTimer = setTimeout(() => void tick(), Math.max(0, intervalMs - (Date.now() - startedAt)))
        hostPollTimer.unref?.()
      }
      hostPollTimer = setTimeout(() => void tick(), intervalMs)
      hostPollTimer.unref?.()
    }

    function recordPollingError(
      source: PollErrorPayload['source'],
      message: string,
      error: unknown,
      runId?: string,
    ): void {
      pollingErrorCount++
      const payload = createPollErrorPayload({
        source,
        runId,
        message,
        error,
        count: pollingErrorCount,
        timestamp: Date.now(),
      })
      pollingErrors.push(payload)
      if (pollingErrors.length > MAX_POLL_ERRORS) pollingErrors.shift()
      emitAvenorEvent(pi.events, CHANNEL_POLL_ERROR, payload)
    }

    /** A delivery that exhausted its retries is not a polling failure: emit
     * it on its own channel so `avenor:poll:error` consumers keep a pure
     * polling contract. The unread notice is the persistent user-facing
     * surface; this event is the companion-extension signal. */
    function recordDeliveryError(run: TrackedRun, attempts: number): void {
      emitAvenorEvent(
        pi.events,
        CHANNEL_DELIVERY_ERROR,
        createDeliveryErrorPayload({
          source: 'idle-send',
          runId: run.runId,
          label: run.label,
          message: 'idle completion send was never confirmed',
          error: new Error(`no message_end after ${attempts} attempts`),
          attempts,
          timestamp: Date.now(),
        }),
      )
      console.error(
        `[avenor] idle completion send for run "${run.label}" was never confirmed after ${attempts} attempts; the notice stays unread`,
      )
    }

    /** Latch the per-notice retry budget as spent and report the exhausted
     * delivery. Idempotent, so the timeout re-arm and the compaction
     * hand-back cannot double-report the same notice. */
    function capIdleSend(run: TrackedRun): void {
      if (!run.idleSend || run.idleSend.capped) return
      run.idleSend.capped = true
      recordDeliveryError(run, run.idleSend.attempts)
    }

    /** Hand an unconfirmed idle send back to the poll: clear the in-flight
     * mark and latch the budget when it is spent. Shared by the poll-tick
     * timeout and the compaction hand-back, which must stay in lockstep. */
    function rearmIdleSend(run: TrackedRun): void {
      const idle = run.idleSend
      if (!idle) return
      idle.inFlight = false
      idle.sentAt = undefined
      if (idle.attempts >= MAX_IDLE_SEND_ATTEMPTS) capIdleSend(run)
    }

    function clearPollingErrors(): void {
      pollingErrorCount = 0
      pollingErrors.length = 0
      updateWidget(lastStatusEntries)
    }

    function upsertTrackedRun(run: WatchRunRef, status?: StatusResult, blocking = false): void {
      const key = trackedRunKey(run.supervisorId, run.runId)
      const current = trackedRuns.get(key)
      // Mutate the existing entry in place: a fresh object would leave a result
      // call that bound to the previous object unable to recognize (and
      // release) its own claim when its wait resolves.
      const tracked: TrackedRun = current ?? {
        runId: run.runId,
        startTime: Date.now(),
        agent: 'unknown',
        label: run.label ?? run.runId,
      }
      tracked.runId = run.runId
      tracked.agent = run.agent ?? status?.agent ?? current?.agent ?? tracked.agent
      tracked.label = run.label ?? status?.label ?? current?.label ?? tracked.label
      tracked.supervisorId = run.supervisorId ?? current?.supervisorId
      tracked.runtimeId = run.runtimeId ?? status?.runtime_id ?? current?.runtimeId
      if (!current) tracked.startTime = Date.now()
      tracked.lastStatus = status ?? current?.lastStatus
      tracked.blocking = current?.blocking ?? blocking
      trackedRuns.set(key, tracked)
    }

    function findTrackedByLabel(label: string, supervisorId?: string): TrackedRun | undefined {
      let match: TrackedRun | undefined
      for (const run of trackedRuns.values()) {
        if (supervisorId !== undefined && run.supervisorId !== supervisorId) continue
        if (run.label !== label) continue
        if (match) return undefined // ambiguous label
        match = run
      }
      return match
    }

    /**
     * Resolve a canonical run id in the per-supervisor tracking namespace.
     * When a supervisor is supplied, resolve exactly. Without one, prefer the
     * singleton namespace and only fall back to a run id walk when it is
     * unambiguous across supervisors. Duplicate run ids across supervisors
     * without an explicit supervisor return undefined so callers never bind
     * flags or telemetry to the wrong supervisor's run.
     */
    function trackedRunsById(runId: string, supervisorId?: string): TrackedRun[] {
      if (supervisorId !== undefined) {
        const exact = trackedRuns.get(trackedRunKey(supervisorId, runId))
        return exact ? [exact] : []
      }
      const singleton = trackedRuns.get(trackedRunKey(undefined, runId))
      if (singleton) return [singleton]
      const matches: TrackedRun[] = []
      for (const run of trackedRuns.values()) {
        if (run.runId === runId) matches.push(run)
      }
      return matches
    }

    function getTrackedRunById(runId: string, supervisorId?: string): TrackedRun | undefined {
      const matches = trackedRunsById(runId, supervisorId)
      return matches.length === 1 ? matches[0] : undefined
    }

    /**
     * Resolve a user-supplied run reference. A canonical identity always wins;
     * a label is only a fallback, and an ambiguous canonical id never falls
     * through to a label.
     */
    function getTrackedRun(runId: string, supervisorId?: string): TrackedRun | undefined {
      const exact = getTrackedRunById(runId, supervisorId)
      if (exact) return exact
      if (trackedRunsById(runId, supervisorId).length > 1) return undefined
      return findTrackedByLabel(runId, supervisorId)
    }

    /** Resolve the tracked run a successful result belongs to from the
     * canonical run id the result tool reports, accepting a runtime-id alias
     * for the label-resolved run. */
    function reconcileResultRun(
      tracked: TrackedRun | undefined,
      result: { run_id?: string },
      supervisorId?: string,
    ): TrackedRun | undefined {
      const runId = result.run_id
      if (!runId) return tracked
      if (tracked && (tracked.runId === runId || tracked.runtimeId === runId)) return tracked
      const namespace = tracked?.supervisorId ?? supervisorId
      return trackedRuns.get(trackedRunKey(namespace, runId))
    }

    async function resolveFinalOutput(run: Pick<TrackedRun, 'runId' | 'supervisorId'>, status?: StatusResult): Promise<string | undefined> {
      const preview = finalOutputPreview(status)
      if (preview) return preview
      try {
        const inspected = await deps.inspectTool({
          runId: run.runId,
          supervisorId: run.supervisorId,
          limit: INSPECT_LIMIT,
        })
        return finalOutputPreview(inspected.status, inspected.snapshot)
      } catch {
        return undefined
      }
    }

    /**
     * Fire-and-forget delivery. Pi's extension-facing `sendUserMessage` returns
     * void and the runtime swallows async rejections, so a send is only known to
     * have landed when the user message comes back through `message_end`. Only a
     * synchronous throw is observable here.
     */
    function sendUserMessageLogged(text: string, failureLog: string): void {
      try {
        pi.sendUserMessage(text, { deliverAs: 'followUp' })
      } catch (err) {
        console.error(failureLog, err)
      }
    }

    function clearPendingNotices(): void {
      for (const run of trackedRuns.values()) {
        run.pendingNotice = undefined
        // The mark goes with the notice: handing delivery back to the poll
        // means the transition is untold again and the rebuilt notice is the
        // delivery, not a duplicate.
        run.notifiedTerminal = undefined
        // An in-flight send belongs to the session that was just replaced; its
        // confirmation can no longer match, so delivery is handed back to the
        // poll with a fresh retry budget.
        run.idleSend = undefined
      }
    }

    /**
     * Emit the single terminal event for a tracked run. Every terminal path
     * (poll, blocking spawn, avenor_result) goes through here so the event-once
     * guard and payload shape stay identical. A tracked run emits at most once;
     * an untracked run emits with the canonical result identity, unguarded.
     *
     * @returns whether the event was emitted, so callers can gate one-time
     *   side effects.
     */
    function emitRunTerminal(input: {
      run: TrackedRun | undefined
      /** Canonical result identity, used only when the run is untracked so a
       * result delivered for another session's run still emits telemetry. */
      runId?: string
      supervisorId?: string
      runtimeId?: string
      label: string
      agent: string
      status: string
      nestedCount?: number
      backend?: string
    }): boolean {
      const { run } = input
      if (!run) {
        // An untracked run has no once-guard to honor: the run was never
        // tracked here (or was already consumed), so every successful result
        // delivery emits its own terminal event with the caller's identity.
        if (!input.runId) return false
        emitAvenorEvent(
          pi.events,
          CHANNEL_RUN_TERMINAL,
          createRunTerminalPayload({
            runId: input.runId,
            supervisorId: input.supervisorId,
            runtimeId: input.runtimeId,
            label: input.label,
            agent: input.agent,
            status: input.status,
            nestedCount: input.nestedCount,
            backend: input.backend,
          }),
        )
        return true
      }
      if (run.terminalEventEmitted) return false
      run.terminalEventEmitted = true
      emitAvenorEvent(
        pi.events,
        CHANNEL_RUN_TERMINAL,
        createRunTerminalPayload({
          runId: run.runId,
          supervisorId: run.supervisorId,
          runtimeId: input.runtimeId,
          label: input.label,
          agent: input.agent,
          status: input.status,
          nestedCount: input.nestedCount,
          backend: input.backend,
        }),
      )
      return true
    }

    function sendCompletionNotice(notice: CompletionNotice): void {
      sendUserMessageLogged(notice.text, 'avenor tick: sendUserMessage failed')
    }

    /**
     * Resolve the tracked run a pushed lifecycle notice names. The ask poll
     * serves the singleton supervisor, so the lookup is scoped to it: a
     * same-id run tracked from another supervisor is excluded, and an
     * ambiguous id resolves to nothing rather than to a first hit — the same
     * contract the result-path resolution holds, so flags and telemetry are
     * never bound to the wrong supervisor's run.
     */
    function resolveLifecyclePushRun(childId: string): TrackedRun | undefined {
      const singletonScope = (run: TrackedRun): boolean =>
        !run.supervisorId || Boolean(deps.Supervisor.isCurrentInstance?.(run.supervisorId))
      const matches: TrackedRun[] = []
      for (const run of trackedRuns.values()) {
        if (run.runId !== childId && run.runtimeId !== childId) continue
        if (!singletonScope(run)) continue
        matches.push(run)
      }
      return matches.length === 1 ? matches[0] : undefined
    }

    /**
     * A done push that lost the race to the polling tick still carries the
     * result the tick could only preview. When the tick's completion is still
     * unsent, rewrite it with the notice's body so the parent reads the result
     * instead of the clip. A completion with a delivery attempt behind it is
     * the transition told, and the push is its duplicate.
     */
    function upgradeUnsentCompletion(run: TrackedRun, notice: LifecycleNotice): void {
      const pending = run.pendingNotice
      const status = run.lastStatus
      if (pending === undefined || status === undefined || run.idleSend !== undefined) return
      if (notice.status !== 'done' || noticeOutput(notice.body) === undefined) return
      pending.text = buildCompletionText({ runId: run.runId, label: run.label }, status, undefined, notice.body)
    }

    /**
     * Deliver one pushed lifecycle notice for a run this session tracks.
     * Returns false when the notice must stay queued: the run's delivery is
     * owned by an in-flight blocking call right now, and that call renders
     * the transition itself when it returns. The push is the notification
     * otherwise: it renders this host's own text into the notice the
     * polling tick delivers, and both paths read the same marks so a
     * transition is never delivered twice.
     */
    async function deliverLifecyclePush(run: TrackedRun, notice: LifecycleNotice): Promise<boolean> {
      if (run.blocking) return false
      if (notice.status === 'waiting (pending_permission)') {
        if (run.permissionNotified) return true
        let refreshed: StatusResult | undefined
        try {
          const raw = await deps.statusTool({ runId: run.runId, supervisorId: run.supervisorId })
          refreshed = asStatusResult(raw)
        } catch {
          refreshed = run.lastStatus
        }
        // Corroborate the claim against the fetched state: the notice text is
        // never a source of state, so a forged prefix cannot inject a fake
        // permission ask.
        if (!refreshed?.pending_permission) return true
        run.permissionNotified = true
        run.lastStatus = refreshed
        run.agent = refreshed.agent ?? run.agent
        sendUserMessageLogged(
          buildWaitingText({ runId: run.runId, label: run.label, agent: run.agent }, refreshed),
          'avenor push: sendUserMessage for permission failed',
        )
        return true
      }
      if (run.notifiedTerminal !== undefined) {
        upgradeUnsentCompletion(run, notice)
        return true
      }
      let refreshed: StatusResult | undefined
      try {
        const raw = await deps.statusTool({ runId: run.runId, supervisorId: run.supervisorId })
        refreshed = asStatusResult(raw)
      } catch {
        refreshed = run.lastStatus
      }
      // Corroborate the terminal claim: a notice claiming done for a run that
      // is still going is dropped, so a forged prefix cannot stop a live
      // run's delivery machinery.
      if (!refreshed || !isTerminalStatus(refreshed.status)) return true
      run.notifiedTerminal = notice.status
      run.lastStatus = refreshed
      emitRunTerminal({
        run,
        runtimeId: refreshed.runtime_id,
        label: run.label,
        agent: run.agent ?? refreshed.agent ?? 'unknown',
        status: refreshed.status,
        nestedCount: run.nestedCount,
        backend: refreshed.backend,
      })
      const finalOutput = run.pendingNotice ? undefined : await resolveFinalOutput(run, refreshed)
      if (!run.pendingNotice) {
        run.pendingNotice = {
          status: refreshed.status as CompletionNotice['status'],
          text: buildCompletionText(
            { runId: run.runId, label: run.label },
            refreshed,
            finalOutput,
            notice.status === 'done' ? notice.body : undefined,
          ),
        }
      }
      // The polling tick owns the send: its idle-delivery machinery retains
      // the notice across compaction, defers while the session is busy, and
      // re-arms sends the host never confirmed — a direct fire-and-forget
      // send here would bypass all of that and lose the completion.
      return true
    }

    /**
     * Terminal statuses a path that is not the push channel already reported
     * to its session, keyed by the run's id and its runtime id. The broker
     * stamps a lifecycle notice with the child's runtime id, while the
     * reporting path knows the run id, so both must key the dedupe: the run
     * leaves tracking when the reporting path unregisters it, and a queued
     * done notice would otherwise fall through to the raw frame below and
     * duplicate the completion the tool result just rendered. Bounded: neither
     * id is ever reused, so an evicted entry at worst lets one stale notice
     * through.
     */
    const suppressedLifecycle = new Map<string, string>()
    const MAX_SUPPRESSED_LIFECYCLE = 128

    function suppressLifecycle(runId: string, status: string, runtimeId?: string): void {
      for (const key of runtimeId !== undefined ? [runId, runtimeId] : [runId]) {
        suppressedLifecycle.set(key, status)
        if (suppressedLifecycle.size > MAX_SUPPRESSED_LIFECYCLE) {
          suppressedLifecycle.delete(suppressedLifecycle.keys().next().value!)
        }
      }
    }

    async function pollRuns(): Promise<RunStatusEntry[]> {
      const errorCountAtPollStart = pollingErrorCount
      const liveMap = new Map<string, StatusResult>()
      try {
        const allLive = await deps.statusTool({})
        const liveList = 'runs' in allLive ? allLive.runs : [allLive]
        for (const result of liveList) {
          liveMap.set(result.run_id, result)
        }
      } catch (err) {
        recordPollingError('singleton-list', 'failed to list singleton runs', err)
      }

      const entries: RunStatusEntry[] = []
      for (const run of trackedRuns.values()) {
        // The unqualified live-status list only describes the current singleton
        // supervisor. Runs on another supervisor must be polled through their
        // own supervisor; matching them against this list could correlate a run
        // with a colliding id (e.g. a shared rt_1) from another supervisor.
        const singletonScope = !run.supervisorId
          || Boolean(deps.Supervisor.isCurrentInstance?.(run.supervisorId))
        const live = singletonScope
          ? findLiveStatusForTrackedRun(run, liveMap.values(), singletonScope)
          : undefined
        if (live) {
          liveMap.delete(live.run_id)
          run.lastStatus = live
          run.agent = live.agent ?? run.agent
          entries.push({
            runId: run.runId,
            supervisorId: run.supervisorId,
            runtimeId: live.runtime_id ?? run.runtimeId,
            label: run.label,
            status: live.status,
            phase: live.phase,
            phaseLabel: live.phase_label,
            agent: run.agent ?? 'unknown',
            pendingPermission: !!live.pending_permission,
            permissionDescription: live.pending_permission?.description,
            pid: live.pid,
            backend: live.backend,
          })
          continue
        }
        try {
          const raw = await deps.statusTool({
            runId: run.runId,
            supervisorId: run.supervisorId,
          })
          const result = asStatusResult(raw)
          if (!result) throw new Error('status response was empty')
          run.lastStatus = result
          run.agent = result.agent ?? run.agent
          entries.push({
            runId: run.runId,
            supervisorId: run.supervisorId,
            runtimeId: result.runtime_id ?? run.runtimeId,
            label: run.label,
            status: result.status,
            phase: result.phase,
            phaseLabel: result.phase_label,
            agent: run.agent ?? 'unknown',
            pendingPermission: !!result.pending_permission,
            permissionDescription: result.pending_permission?.description,
            pid: result.pid,
            backend: result.backend,
          })
        } catch (err) {
          recordPollingError('run-status', 'statusTool failed while polling a run', err, run.runId)
          const previous = run.lastStatus
          entries.push({
            runId: run.runId,
            supervisorId: run.supervisorId,
            runtimeId: previous?.runtime_id ?? run.runtimeId,
            label: run.label,
            status: previous?.status ?? 'unavailable',
            phase: previous?.phase,
            phaseLabel: previous?.phase_label,
            agent: run.agent ?? previous?.agent ?? 'unknown',
            pendingPermission: !!previous?.pending_permission,
            permissionDescription: previous?.pending_permission?.description,
            pid: previous?.pid,
            backend: previous?.backend,
          })
        }
      }

      // Singleton runs discovered outside this extension remain poll-visible;
      // terminal events only apply to runs in trackedRuns.
      for (const live of liveMap.values()) {
        entries.push({
          runId: live.run_id,
          runtimeId: live.runtime_id,
          label: live.label,
          status: live.status,
          phase: live.phase,
          phaseLabel: live.phase_label,
          agent: live.agent ?? 'unknown',
          pendingPermission: !!live.pending_permission,
          permissionDescription: live.pending_permission?.description,
          pid: live.pid,
          backend: live.backend,
        })
      }

      // Recursively query descendant supervisors for nested run counts. Only
      // pi-backend runs with a known PID can have child supervisors.
      const nestedPids = entries
        .filter(e => e.backend === 'pi' && e.pid && !isTerminalStatus(e.status))
        .map(e => e.pid!)
      if (nestedPids.length > 0) {
        const nestedCounts = await Promise.all(nestedPids.map(pid => countNestedRuns(pid, deps.dial)))
        let idx = 0
        for (const entry of entries) {
          if (entry.backend === 'pi' && entry.pid && !isTerminalStatus(entry.status)) {
            entry.nestedCount = nestedCounts[idx++] ?? 0
            const tracked = trackedRuns.get(trackedRunKey(entry.supervisorId, entry.runId))
            if (tracked) tracked.nestedCount = entry.nestedCount
          }
        }
      }

      // Keep the footer focused on current/repeating failures. Preserve the
      // bounded history for /avenor-errors, but clear the visible count after
      // a complete poll cycle succeeds without adding another error.
      if (pollingErrorCount === errorCountAtPollStart) {
        pollingErrorCount = 0
      }

      return entries
    }

    function updateWidget(entries: RunStatusEntry[]): void {
      lastStatusEntries = entries
      if (!sessionCtx) return

      const lines = renderStatusLines(entries)
      let unread = 0
      for (const run of trackedRuns.values()) {
        if (run.pendingNotice) unread++
      }
      const errorSuffix = pollingErrorCount > 0 ? `errors:${pollingErrorCount}` : ''
      const unreadSuffix = unread > 0 ? `unread:${unread}` : ''
      if (lines.length > 0) {
        sessionCtx.ui.setWidget('avenor-status', lines)
        const statusStr = lines.map(line => line.slice(0, 60)).join('  ')
        // Append total count (direct + all discovered descendants) so the
        // footer indicator can display the full agent tree size.
        const nestedTotal = entries
          .filter(e => !isTerminalStatus(e.status))
          .reduce((sum, e) => sum + (e.nestedCount ?? 0), 0)
        const total = lines.length + nestedTotal
        const statusWithTotal = [
          nestedTotal > 0 ? `${statusStr}  total:${total}` : statusStr,
          unreadSuffix,
          errorSuffix,
        ].filter(Boolean).join('  ')
        sessionCtx.ui.setStatus('avenor', statusWithTotal)
      } else {
        sessionCtx.ui.setWidget('avenor-status', undefined)
        sessionCtx.ui.setStatus('avenor', [unreadSuffix, errorSuffix].filter(Boolean).join('  '))
      }
    }

    function startPolling(): void {
      if (pollingActive) return
      pollingActive = true
      const generation = ++pollingGeneration

      const tick = async () => {
        if (!pollingActive || generation !== pollingGeneration) return

        const prevStatuses = new Map<string, { status: string | undefined; pendingPermission: boolean }>()
        for (const [id, run] of trackedRuns) {
          prevStatuses.set(id, { status: run.lastStatus?.status, pendingPermission: !!run.lastStatus?.pending_permission })
        }

        const currentPoll = pollRuns()
        pollInFlight = currentPoll
        const entries = await currentPoll.finally(() => {
          if (pollInFlight === currentPoll) pollInFlight = null
        })
        if (!pollingActive || generation !== pollingGeneration) return

        updateWidget(entries)
        let widgetDirty = false
        const sessionAtPollStart = sessionGeneration

        // Publish a copied, frozen payload so subscribers cannot mutate status entries.
        emitAvenorEvent(
          pi.events,
          CHANNEL_POLL_COMPLETED,
          createPollCompletedPayload(entries, Date.now(), ++telemetryGeneration),
        )

        for (const entry of entries) {
          const entryKey = trackedRunKey(entry.supervisorId, entry.runId)
          const run = trackedRuns.get(entryKey)
          if (!run) continue

          // Any newly observed stopping point (terminal or pending
          // permission; an inbound ask interrupts from the ask poll instead)
          // interrupts sibling blocking waits so the agent can react without
          // waiting for every parallel run to resolve. The waiter for this run
          // itself is excluded: its own stop is delivered by the natural result
          // path. Only tracked runs drive interrupts: pollRuns also folds in
          // live singleton runs owned by other sessions, which must not wake
          // this session's waiters. The transition gate keeps a persisting
          // stopping point (e.g. an unanswered permission) from re-interrupting
          // re-issued waits on every poll cycle.
          const prevStatus = prevStatuses.get(entryKey)
          // An accepted-but-unconfirmed send has no confirmation callback. If the
          // prompt never comes back through message_end, re-arm delivery rather
          // than skipping the run forever with its notice unread.
          const idle = run.idleSend
          if (idle?.inFlight && idle.sentAt !== undefined && Date.now() - idle.sentAt >= idleSendTimeoutMs) {
            rearmIdleSend(run)
            widgetDirty = true
          }
          // An idle send is already in flight for this run: the send's own
          // resolution owns deletion or re-queueing.
          if (run.idleSend?.inFlight && isTerminalStatus(entry.status)) continue
          const wasTerminal = prevStatus?.status !== undefined && isTerminalStatus(prevStatus.status)
          const wasStopped = wasTerminal || !!prevStatus?.pendingPermission
          if ((entry.pendingPermission || isTerminalStatus(entry.status)) && !wasStopped) {
            interruptPendingWaits(
              {
                runId: entry.runId,
                label: entry.label,
                status: isTerminalStatus(entry.status) ? entry.status : 'waiting',
              },
              entryKey,
            )
          }

          if (isTerminalStatus(entry.status)) {
            // Reuse a notice that is already built so a terminal run held
            // unread is not re-inspected on every poll. Revalidate the tracked
            // identity after any await before committing it.
            const finalOutput = run.pendingNotice ? undefined : await resolveFinalOutput(run, run.lastStatus)
            if (sessionAtPollStart !== sessionGeneration) continue
            if (trackedRuns.get(entryKey) !== run) continue
            const wasTerminalBefore = prevStatus?.status !== undefined && isTerminalStatus(prevStatus.status)
            if (emitRunTerminal({
              run,
              runtimeId: entry.runtimeId,
              label: entry.label,
              agent: entry.agent,
              status: entry.status,
              nestedCount: entry.nestedCount ?? run.nestedCount,
              backend: entry.backend,
            })) {
              if (!wasTerminalBefore && !run.blocking) {
                sessionCtx?.ui.notify(
                  `Sub-agent "${entry.label}" finished: ${entry.status}`,
                  entry.status === 'done' ? 'info' : 'warning',
                )
              }
            }

            let notice = run.pendingNotice
            if (!notice) {
              notice = {
                status: entry.status as CompletionNotice['status'],
                text: buildCompletionText({ runId: run.runId, label: run.label }, run.lastStatus!, finalOutput),
              }
              // A fresh notice is the moment this transition becomes told; the
              // mark is what a pushed lifecycle notice reads to keep the push
              // path from delivering the same transition again.
              run.notifiedTerminal = entry.status
            }

            // A blocking result call owns delivery while it is in flight. Keep
            // the notice unread so a non-ready/aborted call leaves it intact;
            // a successful result removes it.
            if (run.blocking) {
              if (!run.pendingNotice) {
                run.pendingNotice = notice
                widgetDirty = true
              }
              continue
            }

            // Idle delivery is unconfirmed until the user message comes back
            // through message_end. Keep the notice and the run tracked so a
            // dropped prompt stays unread instead of being lost; the in-flight
            // flag keeps polling from sending it twice. Compaction can reject a
            // prompt, so wait for it to finish and leave the notice unread.
            if (sessionCtx?.isIdle() === true && !compacting && !run.idleSend?.capped) {
              run.pendingNotice = notice
              run.idleSend = {
                inFlight: true,
                sentAt: Date.now(),
                attempts: (run.idleSend?.attempts ?? 0) + 1,
                capped: false,
              }
              widgetDirty = true
              sendCompletionNotice(notice)
              continue
            } else if (!run.pendingNotice) {
              run.pendingNotice = notice
              widgetDirty = true
            }
          } else if (
            entry.pendingPermission &&
            !run.blocking &&
            !run.permissionNotified
          ) {
            run.permissionNotified = true
            if (run.lastStatus) {
              sendUserMessageLogged(
                buildWaitingText({ runId: run.runId, label: run.label, agent: run.agent }, run.lastStatus),
                'avenor tick: sendUserMessage for permission failed',
              )
            }
          } else if (!entry.pendingPermission && run.permissionNotified) {
            run.permissionNotified = false
          }
        }
        if (widgetDirty) updateWidget(entries)

        // A lone terminal run with an unconfirmed send must keep polling so the
        // timeout above can re-arm its delivery.
        const hasActive = entries.some(entry => !isTerminalStatus(entry.status))
          || Array.from(trackedRuns.values()).some(run => run.idleSend?.inFlight)
        if (hasActive && pollingActive && generation === pollingGeneration) {
          setTimeout(() => {
            void tick().catch(err => {
              pollingActive = false
              console.error('avenor polling loop failed', err)
            })
          }, pollIntervalMs)
        } else {
          pollingActive = false
          updateWidget([])
        }
      }

      void tick().catch(err => {
        pollingActive = false
        console.error('avenor polling loop failed', err)
      })
    }

    async function stopPolling(): Promise<void> {
      pollingActive = false
      pollingGeneration++
      await pollInFlight?.catch(() => {})
      pollingErrorCount = 0
      pollingErrors.length = 0
      lastStatusEntries = []
      updateWidget([])
    }

    function createWatchDeps(): WatchDeps {
      async function resolveSupervisorSocket(run: WatchRunRef): Promise<string> {
        if (run.supervisorId) return run.supervisorId
        const sup = await deps.Supervisor.get()
        return sup.supervisorId
      }

      async function withClient<T>(run: WatchRunRef, work: (client: Client) => Promise<T>): Promise<T> {
        if (!run.supervisorId || deps.Supervisor.isCurrentInstance(run.supervisorId)) {
          const supervisor = await deps.Supervisor.get()
          return work(supervisor.getClient())
        }

        const client = await deps.attachOwner(run.supervisorId)
        try {
          return await work(client)
        } finally {
          client.close()
        }
      }

      return {
        inspectRun(run) {
          return deps.inspectTool({
            runId: run.runId,
            supervisorId: run.supervisorId,
            limit: INSPECT_LIMIT,
          })
        },
        async observeRun(run, afterSeq, initialSnapshot) {
          const runtimeId = run.runtimeId
          if (!runtimeId) return null
          const socket = await resolveSupervisorSocket(run)
          const client = await deps.dial(socket)
          return deps.observeRun(client, {
            runtime_id: runtimeId,
            replay: true,
            after_seq: afterSeq,
            initial_snapshot: initialSnapshot,
            close_client: true,
          })
        },
        cancelRun(run, runtimeId) {
          return withClient(run, async client => {
            await client.cancel(runtimeId)
          })
        },
        promptRun(run, runtimeId, text, mode) {
          return withClient(run, async client => {
            await client.prompt(runtimeId, text, mode)
          })
        },
        resumeRun(run, text) {
          return resumeTrackedRun(run, text)
        },
      }
    }

    async function resumeTrackedRun(run: WatchRunRef, text: string): Promise<{ run_id: string; label: string }> {
      // Resume authority is the host/supervisor side, and the router denies a
      // child surface resume outright, so a child session asks for the host
      // binding here too. The resumed run is still tracked by this extension.
      const provider = await hostMessageProvider(run.supervisorId)
      const result = await deps.messageTool(
        { action: 'resume', target: run.runId, message: text },
        provider,
      )
      return { run_id: result.runId ?? run.runId, label: result.label ?? run.runId }
    }

    async function waitForRunWithObserver(
      run: WatchRunRef,
      signal: AbortSignal | undefined,
      onUpdate: ((update: { content: Array<{ type: 'text'; text: string }>; details: Record<string, unknown> }) => void) | undefined,
    ): Promise<{ status?: StatusResult; aborted: boolean }> {
      let observer: RunObserver | null = null
      let unsubscribe: (() => void) | undefined
      let lastUpdate = ''
      let abortListener: (() => void) | undefined

      const emit = (snapshot: RunSnapshot) => {
        const text = snapshotProgressText(run.label ?? run.runId, snapshot)
        if (text === lastUpdate) return
        lastUpdate = text
        onUpdate?.({
          content: [{ type: 'text', text }],
          details: {
            status: snapshot.pending_permission ? 'waiting' : snapshot.ended ? 'done' : 'running',
            run_id: run.runId,
          },
        })
      }

      const waitPromise = new Promise<'settled'>((resolve) => {
        const complete = () => resolve('settled')
        void (async () => {
          try {
            observer = await createWatchDeps().observeRun(run)
            if (!observer) {
              complete()
              return
            }
            const maybeComplete = (snapshot: RunSnapshot) => {
              emit(snapshot)
              if (snapshot.pending_permission || snapshot.ended) {
                complete()
              }
            }
            unsubscribe = observer.subscribe((snapshot) => {
              maybeComplete(snapshot)
            })
            const current = observer.snapshot()
            if (current.last_event || current.transcript.length > 0 || current.pending_permission || current.ended) {
              maybeComplete(current)
            }
          } catch {
            complete()
          }
        })()
      })

      const abortPromise = signal
        ? new Promise<'aborted'>((resolve) => {
            if (signal.aborted) {
              resolve('aborted')
              return
            }
            const onAbort = () => resolve('aborted')
            abortListener = onAbort
            signal.addEventListener('abort', onAbort, { once: true })
          })
        : undefined

      const outcome = abortPromise ? await Promise.race([waitPromise, abortPromise]) : await waitPromise

      if (signal && abortListener) {
        signal.removeEventListener('abort', abortListener)
      }
      unsubscribe?.()
      // The observer is assigned inside the concurrent watch below, so the
      // declared union — not control-flow narrowing — is what describes it here.
      await closeObserverQuietly(observer)

      if (outcome === 'aborted') {
        return { aborted: true }
      }

      try {
        const raw = await deps.statusTool({ runId: run.runId, supervisorId: run.supervisorId })
        const status = asStatusResult(raw)
        return { status, aborted: false }
      } catch {
        return { aborted: false }
      }
    }

    async function waitForRunByPolling(
      run: WatchRunRef,
      signal: AbortSignal | undefined,
      onUpdate: ((update: { content: Array<{ type: 'text'; text: string }>; details: Record<string, unknown> }) => void) | undefined,
    ): Promise<{ status?: StatusResult; aborted: boolean }> {
      let firstPoll = true
      while (!signal?.aborted) {
        if (!firstPoll) await sleep(pollIntervalMs)
        firstPoll = false

        try {
          const raw = await deps.statusTool({
            runId: run.runId,
            supervisorId: run.supervisorId,
          })
          const status = asStatusResult(raw)
          if (!status) continue

          const text = status.pending_permission
            ? `[blocked] ${run.label ?? run.runId} — permission: ${status.pending_permission.description}`
            : `${run.label ?? run.runId}${status.phase_label ? ` (${status.phase_label})` : ''}`
          onUpdate?.({
            content: [{ type: 'text', text }],
            details: { status: status.status, run_id: run.runId },
          })

          if (status.status === 'waiting' || isTerminalStatus(status.status)) {
            return { status, aborted: false }
          }
        } catch (err) {
          recordPollingError('spawn-status', 'statusTool failed while waiting for a run', err, run.runId)
        }
      }

      return { aborted: true }
    }

    async function waitForRun(
      run: WatchRunRef,
      signal: AbortSignal | undefined,
      onUpdate: ((update: { content: Array<{ type: 'text'; text: string }>; details: Record<string, unknown> }) => void) | undefined,
    ): Promise<{ status?: StatusResult; aborted: boolean }> {
      const observed = await waitForRunWithObserver(run, signal, onUpdate)
      if (observed.status || observed.aborted) return observed
      return waitForRunByPolling(run, signal, onUpdate)
    }

    // One bound host provider per supervisor, created on first use and kept
    // until the supervisor behind it goes away. A response carrying a
    // generation mismatch is reported as the not-sent outcome it maps to; the
    // caller must not silently retarget this binding to another supervisor.
    const hostProviders = new Map<string, {
      provider: MessageProvider
      client: Client | null
      isSingleton: boolean
    }>()
    // The reply-claim map of each host binding, so an ask claimed through one
    // supervisor stays restorable while another supervisor is disposed. This is
    // the only place claims are installed for a host provider.
    const hostAskClaims = new Map<string, AskClaims>()

    // Drop one cached binding before its supervisor stops answering, so the
    // next call redials and preflights instead of reusing a closed socket. The
    // client is closed only when this extension dialled it: the default binding
    // holds the process-shared singleton client, and closing that reports the
    // supervisor as crashed, so a singleton binding is evicted and its client
    // is left open for the rest of the process.
    function disposeHostProvider(supervisorId: string | undefined): void {
      const key = supervisorId ?? ''
      const binding = hostProviders.get(key)
      hostProviders.delete(key)
      // A disposed provider's claims belong to a dead session.
      hostAskClaims.delete(key)
      if (!binding || binding.isSingleton || !binding.client) return
      try {
        binding.client.close()
      } catch {
        // A socket that is already gone needs no further cleanup.
      }
    }

    // Drop every cached binding for a session that is going away. Singleton
    // bindings are only evicted; their shared client stays open.
    function disposeHostProviders(): void {
      for (const key of [...hostProviders.keys()]) disposeHostProvider(key)
      hostAskClaims.clear()
      lastTurnFailureReportedFor = null
    }

    async function defaultHostProviderFor(supervisorId: string | undefined): Promise<MessageProvider> {
      const key = supervisorId ?? ''
      const existing = hostProviders.get(key)
      if (existing) return existing.provider
      const { client, isSingleton } = await (deps.getSupervisorClient ?? getSupervisorClient)(supervisorId, { owner: true })
      const preflight = await client.messagePreflight()
      const provider = createHostMessageProvider({
        surface: 'pi-host',
        supervisorId: supervisorId ?? Supervisor.currentInstance()?.supervisorId ?? '',
        generation: preflight.generation,
        client,
        onResumed: result => trackResumed(supervisorId, result),
      })
      hostProviders.set(key, { provider, client, isSingleton })
      return provider
    }

    async function trackResumed(supervisorId: string | undefined, result: ProviderResult): Promise<void> {
      const run = {
        runId: result.runId ?? '',
        label: result.label ?? result.runId ?? '',
        supervisorId,
      }
      try {
        const rawStatus = await deps.statusTool({ runId: run.runId, supervisorId })
        const status = asStatusResult(rawStatus)
        upsertTrackedRun({
          runId: run.runId,
          label: run.label,
          agent: status?.agent,
          runtimeId: status?.runtime_id,
          supervisorId,
        }, status, false)
      } catch {
        upsertTrackedRun(run, undefined, false)
      }
      startPolling()
    }

    const hostProviderFor: (supervisorId: string | undefined) => Promise<MessageProvider> =
      deps.hostProviderFor ?? defaultHostProviderFor

    let centralProvider: MessageProvider | null = null
    let combinedProvider: MessageProvider | null = null
    let combinedLocalProvider: MessageProvider | null = null

    /**
     * A top-level session that neither Pi nor the environment named registers
     * under its minted run id. It takes `pi-<repo>` from its
     * working directory instead, through the replaceable /rename route: a Pi
     * session name published later through /session_name still outranks it.
     * The request marks the name as Pi's own default, so a broker that checks
     * names follows a taken one with the run's tail instead of refusing it.
     */
    async function publishDefaultLabel(ctx: ExtensionContext, signal: AbortSignal): Promise<void> {
      const env = topLevelEnv
      const provider = centralProvider
      if (!env || !provider || defaultLabelPosted) return
      const manager = (ctx as { sessionManager?: { getSessionName?: () => string | undefined } }).sessionManager
      if (!manager || typeof manager.getSessionName !== 'function') return
      const named = () => (harnessSessionName(manager) ?? '') !== ''
      if (named()) return
      try {
        const toplevel = await gitToplevel(ctx.cwd)
        const taken = takenLabelsFromListing(await provider.peers(), env.runId) ?? null
        // A name landing during the reads is the person's and wins.
        if (signal.aborted || env !== topLevelEnv || named()) return
        const name = defaultHostLabel({ host: 'pi', dir: ctx.cwd, toplevel, runId: env.runId, taken })
        if (name === '') return
        await provider.rename({ name, default: true })
        defaultLabelPosted = true
      } catch {
        // The label is cosmetic: the run stays reachable under its minted id,
        // and the next session start tries again.
      }
    }

    function harnessSessionId(ctx: ExtensionContext): string {
      const id = ctx.sessionManager?.getSessionId?.()
      if (typeof id !== 'string') return ''
      const trimmed = id.trim()
      return isValidBrokerSessionId(trimmed) ? trimmed : ''
    }

    const publishActivity = createActivityPublisher()
    function publishTopLevelActivity(status: 'idle' | 'running', dir?: string): void {
      const env = topLevelEnv
      const sessionId = topLevelSessionId
      const signal = centralSessionAbort?.signal
      if (!env || !sessionId || !signal || signal.aborted || topLevelTerminal) return
      topLevelStatus = status
      if (!topLevelRegistered || !dir) return
      activityWrites = activityWrites.then(async () => {
        if (env !== topLevelEnv || signal.aborted) return
        await publishActivity(env, {
          backend: 'pi', session_id: sessionId, dir, status, pending_permission: false,
        }, fetch, signal)
      }).catch(() => {})
    }

    async function registerCentralPeer(signal: AbortSignal): Promise<void> {
      if (!topLevelEnv) return
      try {
        const identity = topLevelSessionId ? { backend: 'pi', sessionId: topLevelSessionId } : undefined
        await registerTopLevelPeer(topLevelEnv, fetch, AbortSignal.any([signal, AbortSignal.timeout(5000)]), identity)
        if (signal.aborted) return
        topLevelRegistered = true
        topLevelError = null
        clearPeerFailure('register')
        publishTopLevelActivity(topLevelStatus, sessionCtx?.cwd)
        if (sessionCtx) {
          await publishSessionName(sessionCtx)
          await publishDefaultLabel(sessionCtx, signal)
        }
        await publishCentralTurn()
      } catch (error) {
        if (signal.aborted) return
        topLevelError = error instanceof Error ? error : new Error('central peer registration failed')
        if (peerFailureTerminal('register', error)) topLevelTerminal = true
        throw error
      }
    }

    const childProvider = isSubAgentBrokerMode && subAgentEnv
      ? createChildMessageProvider({
        surface: 'pi-child',
        runId: subAgentEnv.runId,
        broker: createBrokerChildBroker(subAgentEnv),
        pendingAsks: subAgentPendingAsks,
        pollGeneration: () => subAgentPollGeneration,
      })
      : null

    // The host binding: the supervisor's provider carrying this extension's
    // claim map and resumed-run tracking. Production and injected providers
    // both get the pair installed here, which keeps one claim map per
    // supervisor key.
    async function hostMessageProvider(supervisorId: string | undefined): Promise<MessageProvider> {
      const provider = await hostProviderFor(supervisorId)
      const key = supervisorId ?? ''
      let claims = hostAskClaims.get(key)
      if (!claims) {
        claims = new Map()
        hostAskClaims.set(key, claims)
      }
      // The claim/restore pair is core's, and the generation scope is this
      // poll's, so a restart cannot resurrect an ask.
      installAskClaims(provider, claims, hostPendingAsks, () => hostPollGeneration)
      // Resume tracking belongs to this extension, not to the provider, so an
      // injected provider gets the same status + poll + tracked-run behaviour.
      if (!provider.onResumed) provider.onResumed = result => trackResumed(supervisorId, result)
      return provider
    }

    // The tool path: child tools route through the child provider, whose claims
    // live with the child transport; host tools use the host binding.
    async function messageProvider(supervisorId: string | undefined): Promise<MessageProvider> {
      if (childProvider) return childProvider
      if (topLevelBrokerUrl) {
        if (!topLevelRegistered || topLevelError || !combinedProvider) {
          throw new Error(topLevelTerminal ? 'the central peer identity is unavailable; start a new session' : 'central peer registration has not succeeded; retry after the broker reconnects')
        }
        if (deps.Supervisor.currentInstance?.() || deps.hostProviderFor) {
          combinedLocalProvider = await hostMessageProvider(supervisorId)
        } else {
          combinedLocalProvider = null
        }
        return combinedProvider
      }
      return hostMessageProvider(supervisorId)
    }

    function publishCentralTurn(): Promise<void> {
      const env = topLevelEnv
      const generation = sessionGeneration
      const signal = centralSessionAbort?.signal
      if (!env || !topLevelRegistered || topLevelTerminal || !centralPendingTurn) return Promise.resolve()
      centralTurnWrites = centralTurnWrites.then(async () => {
        while (env === topLevelEnv && generation === sessionGeneration && topLevelRegistered && !topLevelTerminal && !signal?.aborted) {
          const record = centralPendingTurn
          if (!record || record.generation !== generation) return
          try {
            await publishLastTurn(env, record, fetch, signal)
            if (centralPendingTurn === record) centralPendingTurn = null
            clearPeerFailure('publish-turn')
          } catch (error) {
            if (signal?.aborted) return
            reportPeerFailure('publish-turn', error)
            return
          }
        }
      })
      return centralTurnWrites
    }

    // Report a failed last-turn record without disrupting the interactive
    // TUI. Every failure is emitted on the last-turn error channel, so a
    // suppressed repeat stays observable. The first failure in an episode
    // additionally raises ui.notify — Pi's TUI-safe channel in every mode;
    // console.error is the fallback for a session that has no UI context
    // yet. The episode latches until a record succeeds again, the instance is
    // replaced, the providers rebind wholesale, or a new session starts, so a
    // persistently failing record cannot raise a toast on every turn end.
    function reportLastTurnFailure(message: string, instance: unknown): void {
      reportFailure({
        emit: () => emitAvenorEvent(pi.events, CHANNEL_LAST_TURN_ERROR, createLastTurnErrorPayload({
          message: 'session_last_set failed',
          error: message,
          timestamp: Date.now(),
        })),
        firstInEpisode: () => {
          if (lastTurnFailureReportedFor !== null) return false
          lastTurnFailureReportedFor = instance
          return true
        },
        text: `[avenor] session_last_set failed: ${message}`,
        // The last-turn notice has always gone to any session with a UI. Peer
        // notices are narrower (a host, not a child), and each policy stays at its
        // own call site rather than one being quietly changed to match the other.
        deliver: text => {
          if (sessionCtx) sessionCtx.ui.notify(text, 'warning')
          else console.error(text)
        },
      })
    }

    /**
     * The shape every failure report in this module shares: put it on the event
     * bus, then deliver exactly one human-facing line per episode. The bus call
     * runs every time so a session that drops the notice keeps a record; the
     * notice is what must not repeat.
     *
     * `deliver` names the channel, because that is the caller's policy rather than
     * a shared rule: a host has a person reading its UI, and a child's stderr is
     * its supervisor's record. Keeping it a lambda means a call site that picks the
     * wrong channel is visible here rather than buried in a copy.
     */
    function reportFailure(options: {
      emit: () => void
      firstInEpisode: () => boolean
      text: string
      deliver: (text: string) => void
    }): void {
      options.emit()
      if (!options.firstInEpisode()) return
      options.deliver(options.text)
    }

    /** Deliver one line to whoever is reading: a host's UI, else the log stream. */
    function notifyOrLog(text: string): void {
      if (topLevelEnv && sessionCtx) sessionCtx.ui.notify(text, 'warning')
      else console.error(text)
    }

    // Report a central-broker failure without disrupting the interactive TUI.
    // Peer operations fail for ordinary reasons — a broker restart, a partition,
    // an expired lease, a name the broker refuses — and a session reads that
    // output while composing its next message, so console.error is wrong here.
    //
    // This is the one boundary every peer failure crosses: the event bus for
    // observers, then at most one human-facing line. A host has a person reading
    // its UI, so every episode delivers there. A child's stderr is the
    // supervisor's record, not a person's terminal, and an outage an ordinary
    // poll retried is noise in that record — so a child delivers a line only for
    // a refusal the broker will keep repeating, and a transient failure stays
    // bus-only. The notice latches per episode for the same reason the last-turn
    // notice does: a two-second poll must not raise a toast every time it fails.
    function reportPeerFailure(
      operation: PeerErrorOperation,
      error: unknown,
      options: { terminal?: boolean; message?: string; deliver?: (text: string) => void } = {},
    ): void {
      const code = error instanceof BrokerHttpError ? error.code || undefined : undefined
      const detail = error instanceof Error ? error.message : String(error)
      const message = options.message ?? `[avenor] ${peerOperationLabel(operation)} failed`
      const terminal = options.terminal ?? false
      // A refusal the broker will keep repeating is worth a line everywhere; a
      // transient failure is worth one only where a person is actually reading.
      const refusal = terminal || peerFailureTerminal(operation, error)
      reportFailure({
        emit: () => emitAvenorEvent(pi.events, CHANNEL_PEER_ERROR, createPeerErrorPayload({
          operation,
          code,
          message,
          error: detail,
          terminal,
          timestamp: Date.now(),
        })),
        firstInEpisode: () => {
          // Transient and terminal failures latch separately: an outage that
          // turns into a refusal must still get its one line.
          const episode = refusal ? `${operation}:refusal` : operation
          if (peerFailureReported.has(episode)) return false
          peerFailureReported.add(episode)
          return true
        },
        text: `${message}: ${detail}`,
        // A shutdown report outlives the session state it would read, so it
        // carries its own target rather than asking whether a host is still set.
        deliver: options.deliver ?? (topLevelEnv || refusal ? notifyOrLog : deliverNowhere),
      })
    }

    /** A transient failure in a child keeps its event-bus record and writes no
     * line: the supervisor's log is not a person's terminal, and the poll
     * recovers from the outage on its own. */
    const deliverNowhere = (_text: string): void => {}

    // One decision, asked once per failure: does this refusal end the session?
    // Everything that latches terminal and everything that reports `terminal` on
    // the bus reads this, so the event cannot claim a retry for a failure the
    // session gave up on.
    //
    // Statuses that mean the broker will keep saying no are terminal on both
    // operations, with or without a code: 401, 403 and 410 are the broker refusing
    // this identity, and something in front of the broker answering 40x is the same
    // refusal one hop out.
    //
    // A 409 is the one status that carries both meanings. On `/register` it is
    // `registration-mismatch` or `peer-retired`; on `/poll-control` it is
    // `duplicate-consumer` — another poll still in flight, which the next tick
    // retries — so a 409 ends the session only when the broker named an identity
    // code with it. A codeless 409 is read as the concurrent poll it usually is.
    function peerFailureTerminal(operation: PeerErrorOperation, error: unknown): boolean {
      switch (operation) {
        case 'poll':
          if (!(error instanceof BrokerHttpError)) return false
          if (error.status === 401 || error.status === 403 || error.status === 410) return true
          // A 409 carries an identity code on /register and `duplicate-consumer`
          // on the poll, so only the identity codes end the session here.
          // `not-permitted` is a 403 code and is already terminal above.
          return error.status === 409
            ? error.code === 'peer-retired' || error.code === 'registration-mismatch'
            : false
        case 'register': {
          // The broker answered and will answer the same way again: a malformed
          // request, a refusal, or a registration it accepted without confirming
          // the identity this session holds.
          if (error instanceof BrokerHttpError) return error.status < 500
          return error instanceof Error && error.message === 'the broker did not confirm the chosen peer identity'
        }
        default:
          return false
      }
    }

    function peerOperationLabel(operation: PeerErrorOperation): string {
      switch (operation) {
        case 'session-name': return 'session_name_set'
        case 'poll': return 'central broker poll'
        case 'register': return 'central peer registration'
        case 'publish-turn': return 'central last-turn publication'
        case 'retire': return 'central peer retirement confirmation'
        case 'deliver': return 'inbound peer delivery'
      }
    }

    /** Clear the latch for an operation that just succeeded. Both episode
     * kinds go: a recovery makes the next failure, transient or refusal, a
     * fresh episode. */
    function clearPeerFailure(operation: PeerErrorOperation): void {
      peerFailureReported.delete(operation)
      peerFailureReported.delete(`${operation}:refusal`)
    }

    // The host's own last-turn producer. Every turn's end is recorded, including
    // cancelled and error turns; a run-level end is not a turn (DS-1). A child's
    // turn is recorded by the broker recorder, so child mode publishes nothing
    // from here.
    pi.on('turn_end', async event => {
      if (isSubAgentBrokerMode) return
      const turn = extractTurnText([event.message])
      const bounded = boundFinalOutput(turn.text)
      const stopReason = normalizeTurnStopReason(turn.stopReason)
      const truncated = turn.text.length > bounded.length
      if (topLevelBrokerUrl) {
        centralPendingTurn = { sequence: ++centralTurnSequence, generation: sessionGeneration, final_output: bounded, stop_reason: stopReason, truncated }
      }
      const centralWrite = publishCentralTurn()
      // Nobody can read a last-turn record while no supervisor exists, and
      // recording one must not start a supervisor (plus its broker) in a
      // session that never delegates. A supervisor whose connection is already
      // dead is reported once and its stale binding evicted. The next turn
      // redials only once a healthy supervisor exists again.
      const instance = deps.Supervisor.currentInstance?.()
      if (!instance) return centralWrite
      // A replacement supervisor starts a new report episode: a latch left by
      // a dead predecessor must not suppress this instance's first failure.
      // The key is the instance object: supervisorId is the socket path, which
      // is constant across replacements within one process.
      if (instance !== lastTurnFailureReportedFor) lastTurnFailureReportedFor = null
      try {
        instance.getClient()
      } catch (error) {
        disposeHostProvider(undefined)
        reportLastTurnFailure(error instanceof Error ? error.message : String(error), instance)
        return centralWrite
      }
      let provider: MessageProvider | undefined
      try {
        provider = await hostProviderFor(undefined)
        if (!provider.recordLastTurn) return centralWrite
        await provider.recordLastTurn(bounded, stopReason, truncated)
        lastTurnFailureReportedFor = null
      } catch (error) {
        if (isClosedSocketError(error)) {
          // Evict only the binding whose record failed: a concurrent tool call
          // may have re-dialled and cached a fresh binding, whose claims must
          // survive. With nothing cached there is nothing to preserve.
          const cached = hostProviders.get('')
          if (!cached || cached.provider === provider) disposeHostProvider(undefined)
        }
        reportLastTurnFailure(error instanceof Error ? error.message : String(error), instance)
      }
      await centralWrite
    })

    pi.on('session_start', async (_event, ctx) => {
      sessionCtx = ctx
      sessionGeneration++
      const startingSessionGeneration = sessionGeneration
      centralPendingTurn = null
      compacting = false
      clearPendingNotices()
      // Frames belong to the session that surfaced them: a replacement session
      // has not seen any of them.
      peerFrames.clear()
      // The replaced session may have stopped polling with terminal runs still
      // tracked; their cleared notices are rebuilt by a poll tick, so restart
      // polling the same way resumeAfterCompaction does.
      if (trackedRuns.size > 0) startPolling()
      lastStatusEntries = []
      lastTurnFailureReportedFor = null
      pollingErrorCount = 0
      pollingErrors.length = 0
      publishedSessionName = null
      peerFailureReported.clear()
      if (!isSubAgentBrokerMode && topLevelBrokerUrl) {
        try {
          if (options.topLevelBrokerUrl === undefined && (process.env.AVENOR_RUN_ID || process.env.AVENOR_BROKER_TOKEN)) {
            throw new Error('incomplete broker credentials; provide run ID and token together for child mode')
          }
          const nextSessionId = harnessSessionId(ctx)
          if (topLevelEnv && topLevelSessionId && nextSessionId && nextSessionId !== topLevelSessionId) {
            await retireCentralPeer()
            if (startingSessionGeneration !== sessionGeneration) return
          }
          topLevelSessionId = nextSessionId || topLevelSessionId
          topLevelEnv ??= createTopLevelPeerEnv(topLevelBrokerUrl, topLevelNodeToken || undefined)
          if (!centralProvider) {
            centralTurnWrites = Promise.resolve()
            centralTurnSequence = 0
            centralSessionAbort = new AbortController()
            const sessionAbort = centralSessionAbort
            centralProvider = createChildMessageProvider({
              surface: 'pi-child', runId: topLevelEnv.runId,
              broker: createBrokerChildBroker(topLevelEnv, fetch, { strictPeers: true, requestTimeoutMs: 5000 }), pendingAsks: subAgentPendingAsks,
              pollGeneration: () => subAgentPollGeneration,
            })
            const ask = centralProvider.ask
            centralProvider.ask = (target, message, options) => ask(target, message, {
              ...options,
              signal: options?.signal ? AbortSignal.any([options.signal, sessionAbort.signal]) : sessionAbort.signal,
            })
          }
          combinedProvider ??= combinePeerProviders(() => combinedLocalProvider, centralProvider)
          await registerCentralPeer(centralSessionAbort!.signal)
        } catch (error) {
          reportPeerFailure('register', error, { terminal: peerFailureTerminal('register', error) })
        }
      }
      if (startingSessionGeneration !== sessionGeneration) return
      void publishSessionName(ctx)
      if (!isSubAgentBrokerMode) startHostAskPoll()
      void startSubAgentPoll()
    })

    async function retireCentralPeer(): Promise<void> {
      stopSubAgentPoll()
      centralSessionAbort?.abort()
      centralSessionAbort = null
      centralPendingTurn = null
      const retiredEnv = topLevelEnv
      // Who reads this session's notices is decided while the session still
      // exists: the retirement report below runs after `sessionCtx` is cleared.
      const shutdownNotices = topLevelEnv && sessionCtx ? sessionCtx : null
      peerFailureReported.clear()
      topLevelEnv = null
      topLevelSessionId = ''
      topLevelStatus = 'idle'
      activityWrites = Promise.resolve()
      topLevelRegistered = false
      defaultLabelPosted = false
      topLevelTerminal = false
      topLevelError = null
      centralProvider = null
      combinedProvider = null
      subAgentPendingAsks.clear()
      if (retiredEnv) {
        try { await postBroker(retiredEnv, '/retire', {}, fetch, AbortSignal.timeout(5000)) }
        catch (error) {
          reportPeerFailure('retire', error, {
            message: '[avenor] central peer retirement could not be confirmed; its lease will expire',
            deliver: shutdownNotices
              ? text => shutdownNotices.ui.notify(text, 'warning')
              : text => console.error(text),
          })
        }
      }
    }

    pi.on('session_shutdown', async () => {
      // Invalidate broker work before the first await so late receives and failed replies cannot repopulate a closed session.
      stopHostAskPoll()
      const retirement = retireCentralPeer()
      combinedLocalProvider = null
      disposeHostProviders()
      hostPendingAsks.clear()
      peerFrames.clear()
      sessionGeneration++
      clearPendingNotices()
      const stoppedPolling = stopPolling()
      // Release any still-blocking waiters so their tool calls return instead
      // of parking on a session that no longer exists.
      for (const wait of [...pendingWaits]) {
        pendingWaits.delete(wait)
        wait.interrupt({ runId: '', status: 'shutdown', synthetic: true })
      }
      sessionCtx = null
      await Promise.all([retirement, stoppedPolling])
    })

    // Delivery confirmation for idle completions. A send is only proven to
    // have landed when the user message comes back here, so the matching
    // notice and its tracked run are cleared now rather than optimistically at
    // send time. The match is on the notice text alone: a re-arm or compaction
    // may have cleared the in-flight flag while this prompt was still queued.
    // Run ids are only unique per
    // supervisor, so identical notice text can name runs in two namespaces;
    // candidates already sending win, then any run this notice has actually
    // been sent for, and a run whose notice was never sent is never deleted —
    // one landed prompt cannot confirm a sibling's unsent notice. A run whose
    // result was delivered while the send was in flight is already gone, and
    // nothing matches on its behalf.
    pi.on('message_end', event => {
      if (event.message?.role !== 'user') return
      const text = extractTurnText([event.message]).text
      if (text === '') return
      const matches = [...trackedRuns].filter(([, run]) => run.pendingNotice?.text === text)
      let targets = matches.filter(([, run]) => run.idleSend?.inFlight)
      if (targets.length === 0) targets = matches.filter(([, run]) => run.idleSend !== undefined)
      for (const [key, run] of targets) {
        run.pendingNotice = undefined
        run.idleSend = undefined
        trackedRuns.delete(key)
      }
      if (targets.length > 0) updateWidget(lastStatusEntries)
    })

    pi.on('session_before_compact', () => {
      compacting = true
    })

    // Compaction rejects prompts in flight, so idle delivery is deferred while
    // it runs. Once it finishes, resume polling to deliver whatever notices are
    // still unread.
    const resumeAfterCompaction = () => {
      compacting = false
      // Compaction rejected any prompt that was in flight: no confirmation can
      // arrive, so hand delivery back to the poll. The retry budget is
      // per-notice and survives compaction, so a run whose budget is spent
      // waits for settlement instead of resuming sends.
      for (const run of trackedRuns.values()) {
        // A permission notice sent into the compaction window was rejected with
        // the prompt; re-arm it so the run's ask is delivered again.
        if (run.permissionNotified && run.lastStatus?.pending_permission) run.permissionNotified = false
        if (!run.idleSend) continue
        rearmIdleSend(run)
      }
      // A re-armed permission notice needs a poll tick even when no completion
      // notice is pending.
      const hasUndelivered = Array.from(trackedRuns.values()).some(run =>
        run.pendingNotice
        || (!run.permissionNotified && !!run.lastStatus?.pending_permission))
      if (hasUndelivered) startPolling()
    }
    pi.on('session_compact', resumeAfterCompaction)

    pi.on('session_info_changed', async (_event, ctx) => {
      void publishSessionName(ctx)
    })

    pi.on('before_agent_start', async (_event, ctx) => {
      publishTopLevelActivity('running', ctx.cwd)
      // A session renamed between turns is picked up here, before the turn whose
      // messages will carry the old name any further.
      void publishSessionName(ctx)
      // Compaction runs between turns and can be cancelled by another handler,
      // in which case session_compact never fires; the turn boundary proves
      // no compaction is in flight, so clear the delivery gate defensively.
      compacting = false
      if (trackedRuns.size === 0) return

      const entries = await pollRuns()
      const active = entries.filter(entry => !isTerminalStatus(entry.status))
      if (active.length === 0) return

      const lines = active.map(entry => {
        const perm = entry.pendingPermission ? ` [blocked: ${entry.permissionDescription ?? 'permission'}]` : ''
        const phase = entry.phaseLabel ? ` (${entry.phaseLabel})` : ''
        return `  • ${entry.label} (${entry.agent}): ${entry.status}${phase}${perm}`
      })

      return {
        message: {
          customType: 'avenor-active-runs',
          content: `Active sub-agents:\n${lines.join('\n')}`,
          display: true,
        },
      }
    })

    pi.on('agent_end', (event) => {
      if ((event as { willRetry?: boolean } | undefined)?.willRetry) return
      publishTopLevelActivity('idle', sessionCtx?.cwd)
    })

    pi.on('agent_before_settle', async event => {
      // Escape/abort and errors must not force a continuation. Notices stay
      // unread for a later safe settlement.
      if (event.outcome !== 'completed') return

      const deliverable: Array<{ run: TrackedRun; notice: CompletionNotice }> = []
      for (const run of trackedRuns.values()) {
        if (!run.pendingNotice) continue
        // An idle send is already delivering this notice; settlement must not
        // deliver the same completion a second time.
        if (run.idleSend?.inFlight) continue
        deliverable.push({ run, notice: run.pendingNotice })
      }
      if (deliverable.length === 0) {
        return
      }

      for (const { run } of deliverable) {
        run.pendingNotice = undefined
        trackedRuns.delete(trackedRunKey(run.supervisorId, run.runId))
      }
      updateWidget(lastStatusEntries)
      return {
        entries: [
          ...event.entries,
          ...deliverable.map(({ run, notice }) => ({
            type: 'custom_message' as const,
            customType: 'avenor-completion',
            content: notice.text,
            display: true,
            details: {
              run_id: run.runId,
              supervisor_id: run.supervisorId,
              status: notice.status,
            },
          })),
        ],
        continue: true,
      }
    })

    pi.registerMessageRenderer('avenor-active-runs', (message, _options, theme: Theme) => {
      const lines = (message.content as string).split('\n')
      let text = ''
      for (let i = 0; i < lines.length; i++) {
        text += i === 0
          ? theme.fg('accent', theme.bold(lines[i] ?? ''))
          : theme.fg('muted', lines[i] ?? '')
        if (i < lines.length - 1) text += '\n'
      }
      return new Text(text, 0, 0)
    })

    // The session log shows an inbound peer frame's header and the sender's
    // text; the provenance notice and the reply instruction stay model-only in
    // the message content. Every frame carries its display details: the only
    // writer is deliverPeerFrame, which introduced this message type.
    pi.registerMessageRenderer<InboundAskDisplay>(PEER_MESSAGE_CUSTOM_TYPE, (message, options, theme: Theme) => {
      const details = message.details as InboundAskDisplay
      const text = `${details.header}\n\n${details.body}`
      const lines = text.split('\n')
      const rendered = lines.map((line, index) => index === 0 ? theme.fg('accent', theme.bold(line)) : line).join('\n')
      const box = new Box(options.outputPad, 1, text => theme.bg('userMessageBg', text))
      box.addChild(new Text(rendered, 0, 0))
      return box
    })

    // A peer frame's delivery is settled by the frame's own message_end:
    // every path that lands the custom message in the transcript — appended
    // when idle, or processed from the steering queue mid-run — emits that
    // event with the same message object. The id it carries is the broker's
    // own, so a landing settles the frame however many attempts it took.
    pi.on('message_end', (event) => {
      const message = event.message
      if (!message) return
      if (message.role !== 'custom' || message.customType !== PEER_MESSAGE_CUSTOM_TYPE) return
      const frameId = (message.details as { frame_id?: string } | undefined)?.frame_id
      if (!frameId) return
      const frame = peerFrames.get(frameId)
      if (!frame) return
      frame.settled = true
      frame.landed = true
      const waiting = frame.waiting
      frame.waiting = []
      for (const settle of waiting) settle()
    })

    pi.registerTool({
      name: 'avenor_spawn',
      label: 'Avenor Spawn',
      description:
        `Dispatch an agent run via avenor. Identity comes from one of two modes. In direct mode pass any of agent, model, and backend, and omitted values use runtime defaults. In roster mode pass roster_file with roster_entry, which names all three and rejects them as arguments. Optional thinking accepts ${[...THINKING_LEVELS].slice(0, -1).join(', ')}, or ${THINKING_LEVELS[THINKING_LEVELS.length - 1]}; unsupported backends reject explicit values. Returns at once; the run's lifecycle transitions (a pending permission, done, failed) are delivered to this session automatically — answer a permission notice with avenor_answer_permission and follow a done notice with avenor_result for the full output. Set wait=true to block until the run settles or asks for a permission.`,
      promptSnippet: 'Dispatch sub-agent runs via avenor (spawn, status, result, prompt, inspect, events, shutdown)',
      promptGuidelines: [
        'Use avenor_spawn to delegate well-defined tasks to sub-agents. It returns at once; completion and permission notices are delivered to this session automatically, so end your turn rather than polling.',
        'Use avenor_status (view "lifecycle") only to check progress or pending permissions.',
        'Use avenor_result to retrieve the final result of a sub-agent after its done notice; it waits by default, but set wait=false for runs that already completed. When awaiting multiple runs, the first stopping point (a permission request, an inbound ask, or completion) interrupts the other waits.',
        'Use avenor_inspect to review a bounded transcript and tool activity from a run.',
        'Use avenor_events only when you specifically need raw event payloads.',
        'Use avenor_prompt to steer a running run, queue a follow-up prompt, or interrupt its current turn.',
        'Use avenor_message with action "resume" to iterate on a completed run.',
        'Use avenor_shutdown when done delegating work.',
        'When roster_entry is set, the roster selects agent, model, and backend; do not pass those fields alongside it.',
        'If a roster spawn fails validation or resolution, do not retry the roster: respawn without roster_file/roster_entry. Direct selectors (agent, model, backend) are optional; omission uses runtime defaults.',
      ],
      parameters: spawnToolParameters,
      async execute(_toolCallId, params, signal, onUpdate, ctx) {
        if (signal?.aborted) {
          return { content: [{ type: 'text', text: 'Cancelled' }], details: {} }
        }

        validateSpawnSelection({
          agent: params.agent,
          model: params.model,
          backend: params.backend,
          roster_file: params.roster_file,
          roster_entry: params.roster_entry,
        })

        const wait = params.wait ?? false
        const dir = params.dir ?? ctx.cwd
        const label = params.label ?? `${params.agent ?? params.roster_entry ?? params.model ?? 'avenor'}-${Date.now()}`
        const rosterMode = Boolean(params.roster_entry)
        const backend = rosterMode ? params.backend : params.backend ?? 'pi'
        const entries = (ctx as { sessionManager?: { getEntries?: () => readonly unknown[] } })
          .sessionManager?.getEntries?.()
        const agentProfile = rosterMode || backend === 'pi' ? resolveAgentProfile(entries) : undefined
        const hostParams = { ...params, backend }

        // The host drains the supervisor's own inbox through the ask poll, so a
        // child with this parent route has its lifecycle transitions delivered
        // here. Naming another supervisor would hand it a parent run nothing
        // serves; the spawn warns instead of advertising pushes no consumer
        // reads.
        const parentRunId = isSubAgentBrokerMode
          ? undefined
          : !params.supervisor_id || Boolean(deps.Supervisor.isCurrentInstance?.(params.supervisor_id))
            ? SUPERVISOR_RUN_ID
            : undefined
        const parentWarning = parentRunId !== undefined ? undefined
          : isSubAgentBrokerMode
            ? 'Lifecycle pushes are unavailable for this run: this session\'s own broker identity has no parent route. Supervise it with avenor_result or avenor_status.'
            : `Lifecycle pushes are disabled for this run: the target supervisor ${params.supervisor_id} cannot reach this session's peer. Supervise it with avenor_result or avenor_status.`

        const spawningSessionGeneration = sessionGeneration
        const result = await deps.spawnTool({
          ...(params.agent !== undefined ? { agent: params.agent } : {}),
          ...(params.prompt !== undefined ? { prompt: params.prompt } : {}),
          ...(params.prompt_file !== undefined ? { promptFile: params.prompt_file } : {}),
          label,
          dir,
          ...(params.timeout !== undefined ? { timeout: params.timeout } : {}),
          ...(params.model !== undefined ? { model: params.model } : {}),
          ...(params.thinking !== undefined ? { thinking: params.thinking } : {}),
          ...(backend !== undefined ? { backend } : {}),
          ...(params.roster_file !== undefined ? { rosterFile: params.roster_file } : {}),
          ...(params.roster_entry !== undefined ? { rosterEntry: params.roster_entry } : {}),
          ...(agentProfile !== undefined ? { agentProfile } : {}),
          ...(params.server_url !== undefined ? { serverUrl: params.server_url } : {}),
          ...(params.persist_sessions !== undefined ? { persistSessions: params.persist_sessions } : {}),
          ...(params.messaging !== undefined ? { messaging: params.messaging } : {}),
          ...(params.delegation !== undefined ? { delegation: params.delegation } : {}),
          ...(params.supervisor_id !== undefined ? { supervisorId: params.supervisor_id } : {}),
          ...(parentRunId !== undefined ? { parent_run_id: parentRunId } : {}),
        })

        if (spawningSessionGeneration !== sessionGeneration) {
          return {
            content: [{ type: 'text', text: `Monitoring of "${label}" (run_id: ${result.run_id}) was interrupted. Use avenor_status or avenor_inspect to check.` }],
            details: { run_id: result.run_id, ...spawnIdentityMetadata(hostParams) },
          }
        }
        const supervisorId = statusSupervisorId(params.supervisor_id, result.supervisor_id)
        const runRef: WatchRunRef = {
          runId: result.run_id,
          agent: params.agent,
          label,
          supervisorId,
          runtimeId: result.runtime_id,
        }
        upsertTrackedRun(runRef, undefined, wait)
        startPolling()

        if (!wait) {
          const dispatch = `Dispatched "${label}" (run_id: ${result.run_id}). Its lifecycle transitions are delivered to this session automatically; when a notice reports a pending permission, answer it with avenor_answer_permission, and after a done notice call avenor_result for the full output.`
          return {
            content: [{
              type: 'text',
              text: parentWarning !== undefined ? `${dispatch}\n\n${parentWarning}` : dispatch,
            }],
            details: {
              run_id: result.run_id,
              label,
              ...spawnIdentityMetadata(hostParams),
              ...(parentWarning !== undefined ? { parent_warning: parentWarning } : {}),
            },
          }
        }

        onUpdate?.({
          content: [{ type: 'text', text: `Starting ${label}…` }],
          details: { status: 'running', run_id: result.run_id },
        })

        const blockingWait = createInterruptibleWait(trackedRunKey(supervisorId, result.run_id), signal)
        let waitResult: Awaited<ReturnType<typeof waitForRun>>
        try {
          waitResult = await waitForRun(runRef, blockingWait.signal, onUpdate)
        } finally {
          blockingWait.dispose()
        }
        let waitStatus: StatusResult | undefined = waitResult.status
        if (waitResult.aborted) {
          const stop = blockingWait.stopped
          if (stop && !stop.synthetic) {
            if (stop.status === 'backgrounded') {
              // The command gave the turn back; the run keeps going. The
              // poll loop delivers the completion, the same delivery a
              // wait=false spawn gets.
              const tracked = getTrackedRunById(result.run_id, supervisorId)
              if (tracked) tracked.blocking = false
              return {
                content: [{ type: 'text', text: `Sub-agent "${label}" (run_id: ${result.run_id}) is still running in the background; the final result is delivered automatically and starts your next turn.` }],
                details: {
                  run_id: result.run_id,
                  backgrounded: true,
                  ...spawnIdentityMetadata(hostParams),
                },
              }
            }
            // A sibling stopping point interrupted this wait, but the awaited
            // run may have reached a stopping point in the same tick. Probe
            // before delegating to the tick: its synchronous skip path can
            // leave this run undelivered when it was the last active one.
            const raw = await deps.statusTool({ runId: result.run_id, supervisorId })
              .catch(() => undefined)
            const probed = raw ? asStatusResult(raw) : undefined
            if (probed && (isTerminalStatus(probed.status) || probed.status === 'waiting')) {
              // Deliver/wait inline through the normal status handling.
              waitStatus = probed
            } else {
              // Hand control back to the agent and let the polling tick
              // deliver this run's completion, exactly like a wait=false spawn.
              const tracked = getTrackedRunById(result.run_id, supervisorId)
              if (tracked) tracked.blocking = false
              return {
                content: [{ type: 'text', text: `Monitoring of "${label}" (run_id: ${result.run_id}) was interrupted: "${stop.label ?? stop.runId}" ${describeStoppingPoint(stop)}. Handle that first; this run's final result is delivered automatically.` }],
                details: {
                  run_id: result.run_id,
                  interrupted_by: { run_id: stop.runId, label: stop.label, status: stop.status },
                  ...spawnIdentityMetadata(hostParams),
                },
              }
            }
          } else {
            const runKey = trackedRunKey(supervisorId, result.run_id)
            trackedRuns.delete(runKey)
            return {
              content: [{ type: 'text', text: `Monitoring of "${label}" (run_id: ${result.run_id}) was interrupted. Use avenor_status or avenor_inspect to check.` }],
              details: {
                run_id: result.run_id,
                ...spawnIdentityMetadata(hostParams),
              },
            }
          }
        }

        const status = waitStatus
        if (!status) {
          return {
            content: [{ type: 'text', text: `Sub-agent "${label}" is still running. Use avenor_status or avenor_inspect to check progress.` }],
            details: {
              status: 'running',
              run_id: result.run_id,
              ...spawnIdentityMetadata(hostParams),
            },
          }
        }

        // A concurrent avenor_result may have consumed and deleted this run
        // while the wait was in flight. Do not resurrect a consumed run: the
        // fresh entry would lose the terminal-event once-guard and emit a
        // second terminal event for the same run.
        if (trackedRuns.has(trackedRunKey(supervisorId, result.run_id))) {
          upsertTrackedRun(runRef, status, wait)
        }

        if (status.status === 'waiting') {
          const tracked = getTrackedRunById(result.run_id, supervisorId)
          if (tracked) {
            tracked.permissionNotified = true
            tracked.blocking = false
          }
          return {
            content: [{ type: 'text', text: buildWaitingText({ runId: result.run_id, label, agent: params.agent }, status) }],
            details: {
              status: 'waiting',
              run_id: result.run_id,
              session_id: status.session_id,
              ...(status.pending_permission && { pending_permission: status.pending_permission }),
              ...spawnIdentityMetadata(hostParams, status),
            },
          }
        }

        if (isTerminalStatus(status.status)) {
          // Mark before the first render-side await: a queued done push
          // landing inside resolveFinalOutput must meet the tombstone, and
          // the run's removal below drops its runtime mapping with it.
          suppressLifecycle(result.run_id, status.status, status.runtime_id ?? runRef.runtimeId)
          const finalOutput = await resolveFinalOutput({ runId: result.run_id, supervisorId }, status)
          const runKey = trackedRunKey(supervisorId, result.run_id)
          const tracked = trackedRuns.get(runKey)
          emitRunTerminal({
            run: tracked,
            runtimeId: status.runtime_id ?? runRef.runtimeId,
            label,
            agent: tracked?.agent ?? params.agent ?? 'unknown',
            status: status.status,
            nestedCount: tracked?.nestedCount,
            backend: status.backend,
          })
          trackedRuns.delete(runKey)
          updateWidget(lastStatusEntries)
          return {
            content: [{ type: 'text', text: buildCompletionText({ runId: result.run_id, label }, status, finalOutput) }],
            details: {
              status: status.status,
              run_id: result.run_id,
              session_id: status.session_id,
              final_output: finalOutput,
              ...spawnIdentityMetadata(hostParams, status),
            },
          }
        }

        const fallthrough = getTrackedRunById(result.run_id, supervisorId)
        if (fallthrough) fallthrough.blocking = false
        return {
          content: [{ type: 'text', text: `${label} is ${status.status}. Use avenor_status or avenor_inspect to check progress.` }],
          details: {
            status: status.status,
            run_id: result.run_id,
            ...spawnIdentityMetadata(hostParams, status),
          },
        }
      },
      renderCall(args, theme) {
        const agent = theme.fg('toolTitle', theme.bold('avenor_spawn '))
        const agentName = theme.fg('accent', args.agent ?? args.roster_entry ?? args.model ?? 'roster')
        const label = args.label ? theme.fg('dim', ` "${args.label}"`) : ''
        // The effective mode, not the explicit argument: omission means the
        // push-mode default, which is as asynchronous as an explicit false.
        const wait = !(args.wait ?? false) ? theme.fg('warning', ' [async]') : ''
        return new Text(agent + agentName + label + wait, 0, 0)
      },
      renderResult(result, { isPartial }, theme) {
        const status = resultStatus(result.details)
        const text = firstTextPart(result.content)
        if (isPartial) {
          return new Text(theme.fg('accent', `${statusEmoji(status || 'running')} ${text || 'Running…'}`), 0, 0)
        }

        if (status && isTerminalStatus(status)) {
          const header = theme.fg(status === 'done' ? 'success' : 'error', `${statusEmoji(status)} ${status}`)
          const body = text.split('\n').map(line => theme.fg('muted', `  ${line}`)).join('\n')
          return new Text(`${header}\n${body}`, 0, 0)
        }

        const lines = text.split('\n').map(line => theme.fg('muted', line)).join('\n')
        return new Text(lines, 0, 0)
      },
    })

    pi.registerTool({
      name: 'avenor_status',
      label: 'Avenor Status',
      description: 'Get lifecycle status of a run or all runs. Use view="lifecycle" for compact polling; full is the compatibility default. A broker peer with no runtime answers with its identity and broker status only. A label shared by several peers answers with the matching run ids.',
      parameters: Type.Object({
        run_id: Type.Optional(Type.String({ description: 'Specific run ID to query' })),
        view: Type.Optional(Type.Unsafe<'lifecycle' | 'full'>({
          type: 'string',
          enum: ['lifecycle', 'full'],
          description: 'Response detail (default full for compatibility)',
        })),
        supervisor_id: Type.Optional(Type.String({ description: 'Reuse an existing supervisor by socket path' })),
      }),
      async execute(_toolCallId, params) {
        const result = await deps.statusTool({
          runId: params.run_id,
          supervisorId: params.supervisor_id,
          view: params.view,
        })
        return {
          content: [{ type: 'text', text: JSON.stringify(result, null, 2) }],
          details: result,
        }
      },
      renderCall(args, theme, context) {
        return renderStatusCall(context.args, theme)
      },
      renderResult(result, { expanded, isPartial }, theme, context) {
        return renderStatusResult(result, { expanded, isPartial }, theme, context.args)
      },
    })

    pi.registerTool({
      name: 'avenor_result',
      label: 'Avenor Result',
      description:
        `Retrieve the complete final output of a run without transcript or event details. Waits by default; set wait=false to retrieve an already-completed run without blocking. A wait without an explicit timeout stops after ${BACKGROUND_AFTER_MS / 60_000} minutes and returns backgrounded: true while the run keeps going; the completion is delivered automatically and starts your next turn, so end your turn instead of re-polling. When several runs are pending, the first stopping point (a permission request, an inbound ask, or completion on any run) interrupts other blocking waits so they can be handled; re-issue the interrupted wait afterwards.`,
      parameters: Type.Object({
        run_id: Type.String({ description: 'Run ID or label' }),
        wait: Type.Optional(Type.Boolean({ description: 'Wait for a terminal result (default true); false retrieves the current state without blocking' })),
        timeout: Type.Optional(Type.String({ description: 'Maximum time to wait (e.g. 30s, 5m)' })),
        supervisor_id: Type.Optional(Type.String({ description: 'Reuse an existing supervisor by socket path' })),
      }),
      async execute(_toolCallId, params, signal) {
        const tracked = getTrackedRun(params.run_id, params.supervisor_id)
        const previousBlocking = tracked?.blocking
        if (tracked) tracked.blocking = true
        let completed = false
        // A backgrounded exit hands delivery to the poll loop, so the claim
        // ends on exit instead of being restored to its entry state.
        let clearClaimOnExit = false
        let resultRun = tracked

        // Key on the resolved run (getTrackedRun may have matched by label or
        // filled in a supervisor) so the waiter's own stopping point is
        // excluded from sibling interrupts. wait=false calls resolve without
        // waiting, so they register nothing.
        const blocking = params.wait ?? true
        const waitRunKey = trackedRunKey(tracked?.supervisorId ?? params.supervisor_id, tracked?.runId ?? params.run_id)
        const blockingWait = blocking ? createInterruptibleWait(waitRunKey, signal) : undefined
        // The timer gives an unbounded wait back to the model after this
        // long. It backgrounds this wait only (not siblings on other runs);
        // polling delivers the completion while the run keeps going. An
        // explicit timeout is the caller's own bound and is respected in
        // full.
        const backgroundTimer = blocking && params.timeout === undefined && backgroundAfterMs > 0
          ? setTimeout(
              () => interruptWaitsForRun(waitRunKey, { runId: tracked?.runId ?? params.run_id, status: 'backgrounded' }),
              backgroundAfterMs,
            )
          : undefined
        try {
          let result: InterruptedResult | BackgroundedResult
          try {
            result = await deps.resultTool({
              runId: params.run_id,
              supervisorId: params.supervisor_id,
              wait: params.wait,
              timeout: params.timeout,
              signal: blockingWait?.signal ?? signal,
            })
            clearTimeout(backgroundTimer)
          } catch (err) {
            clearTimeout(backgroundTimer)
            const stop = blockingWait?.stopped
            if (!stop || stop.synthetic) throw err
            if (stop.status === 'backgrounded') {
              result = await resultAfterBackground(params, tracked)
              clearClaimOnExit = true
              // Arm automatic delivery for a run this session was not
              // tracking. A tracked run is released by the finally below; the
              // poll loop delivers its completion either way.
              const armSupervisor = params.supervisor_id ?? tracked?.supervisorId
              // A tracked run is released by the finally below and delivers
              // on its own; a second armed entry emits the completion twice.
              if (!result.ready && !tracked && result.run_id && !trackedRuns.has(trackedRunKey(armSupervisor, result.run_id))) {
                upsertTrackedRun({ runId: result.run_id, supervisorId: armSupervisor, label: result.label }, undefined, false)
                startPolling()
              }
            } else {
              result = await resultAfterInterrupt(params, stop, tracked)
            }
          }
          completed = result.ready
          // The result tool resolves labels and reports the canonical run id.
          // Reconcile against that id even when the caller only passed a label.
          resultRun = reconcileResultRun(tracked, result, params.supervisor_id)
          if (completed) {
            // Every successful delivery emits the terminal event: a tracked run
            // is guarded by its once-flag, an untracked run (another session's,
            // or already consumed) emits with the caller's identity so the
            // channel never loses a completion. An ambiguous reference — a
            // label or id that matches several supervisors — binds to nothing
            // and invents no singleton terminal. Ambiguity mirrors getTrackedRun:
            // several canonical id matches, or no id match with several labels.
            const idMatches = trackedRunsById(params.run_id, params.supervisor_id).length
            const labelMatches = [...trackedRuns.values()].filter(run =>
              (params.supervisor_id === undefined || run.supervisorId === params.supervisor_id)
              && run.label === params.run_id).length
            const ambiguous = idMatches > 1 || (idMatches === 0 && labelMatches > 1)
            emitRunTerminal({
              run: resultRun,
              runId: ambiguous ? undefined : (result.run_id ?? params.run_id),
              supervisorId: params.supervisor_id,
              runtimeId: resultRun?.runtimeId ?? result.runtime_id,
              label: resultRun?.label ?? result.label ?? params.run_id,
              agent: resultRun?.agent ?? 'unknown',
              status: result.status ?? 'done',
              nestedCount: resultRun?.nestedCount,
              backend: resultRun?.lastStatus?.backend,
            })
            // Only drop the run (and suppress the automatic completion) when
            // the result was actually delivered. If this call was interrupted
            // — aborted by signal, timed out, or still waiting — the caller
            // did not receive the output, so keep the run tracked and let the
            // polling tick deliver the completion later.
            if (resultRun) {
              // The result reported the terminal transition itself; the
              // tombstone keeps a queued push from duplicating it after the
              // run leaves tracking.
              suppressLifecycle(resultRun.runId, result.status, resultRun.runtimeId)
              trackedRuns.delete(trackedRunKey(resultRun.supervisorId, resultRun.runId))
              updateWidget(lastStatusEntries)
              // A label may resolve to one tracked run while the canonical result
              // reconciles to another. Release the label-resolved run so its own
              // completion is still delivered by polling.
              if (tracked && resultRun !== tracked) {
                const trackedKey = trackedRunKey(tracked.supervisorId, tracked.runId)
                if (trackedRuns.get(trackedKey) === tracked) {
                  tracked.blocking = previousBlocking ?? false
                }
              }
            } else if (tracked && trackedRuns.get(trackedRunKey(tracked.supervisorId, tracked.runId)) === tracked) {
              // The result could not be bound to a tracked run unambiguously;
              // release the blocking flag so polling may deliver it later.
              tracked.blocking = previousBlocking ?? false
            }
          } else if (!clearClaimOnExit && resultRun && result.status === 'waiting') {
            resultRun.permissionNotified = true
          }
          return {
            content: [{ type: 'text', text: JSON.stringify(result, null, 2) }],
            details: result,
          }
        } finally {
          blockingWait?.dispose()
          // An incomplete call releases only the run it claimed at entry: the
          // reconciled run may be owned by another in-flight result call, and
          // its claim must survive this call's exit. A backgrounded exit is
          // the exception — the claim ends unconditionally, or the last of
          // two concurrent backgrounded calls would restore a claim nobody
          // holds and park the completion notice forever.
          if (!completed && tracked && trackedRuns.get(trackedRunKey(tracked.supervisorId, tracked.runId)) === tracked) {
            tracked.blocking = clearClaimOnExit ? false : (previousBlocking ?? false)
          }
        }
      },
      renderCall(args, theme, context) {
        return renderResultCall(context.args, theme)
      },
      renderResult(result, { expanded, isPartial }, theme, context) {
        return renderResultResult(result, { expanded, isPartial }, theme, context.args)
      },
    })

    pi.registerTool({
      name: 'avenor_inspect',
      label: 'Avenor Inspect',
      description: 'Inspect a run with bounded snapshot, transcript, tool, permission, and final output details.',
      parameters: Type.Object({
        run_id: Type.String({ description: 'Run ID to inspect' }),
        supervisor_id: Type.Optional(Type.String({ description: 'Reuse an existing supervisor by socket path' })),
        limit: Type.Optional(Type.Number({ description: 'Replay event limit (default 128)' })),
        after_seq: Type.Optional(Type.Number({ description: 'Only include events after this sequence number' })),
      }),
      async execute(_toolCallId, params) {
        const result = await deps.inspectTool({
          runId: params.run_id,
          supervisorId: params.supervisor_id,
          limit: params.limit,
          after_seq: params.after_seq,
        })
        const payload = buildInspectPayload(result)
        return {
          content: [{ type: 'text', text: JSON.stringify(payload, null, 2) }],
          details: payload,
        }
      },
      renderCall(args, theme, context) {
        return renderInspectCall(context.args, theme)
      },
      renderResult(result, { expanded, isPartial }, theme, context) {
        return renderInspectResult(result, { expanded, isPartial }, theme, context.args)
      },
    })

    pi.registerTool({
      name: 'avenor_answer_permission',
      label: 'Avenor Answer Permission',
      description:
        'Answer a pending permission request for a sub-agent. Pass option_id from avenor_status pending_permission.options.',
      parameters: Type.Object({
        run_id: Type.String({ description: 'Run ID with the pending permission' }),
        option_id: Type.String({ description: 'allow_once | allow_always | deny' }),
        request_id: Type.Optional(Type.String({ description: 'Permission request ID (auto-discovered if omitted)' })),
        supervisor_id: Type.Optional(Type.String({ description: 'Reuse an existing supervisor by socket path' })),
        message: Type.Optional(Type.String({ description: 'Optional write-in response text. Required only when the selected option declares requiresMessage: true.' })),
      }),
      async execute(_toolCallId, params) {
        const result = await deps.answerPermissionTool({
          runId: params.run_id,
          optionId: params.option_id,
          requestId: params.request_id,
          supervisorId: params.supervisor_id,
          message: params.message,
        })
        return {
          content: [{ type: 'text', text: JSON.stringify(result, null, 2) }],
          details: result,
        }
      },
      renderCall(args, theme, context) {
        return renderAnswerPermissionCall(context.args, theme)
      },
      renderResult(result, { expanded, isPartial }, theme, context) {
        return renderAnswerPermissionResult(result, { expanded, isPartial }, theme, context.args)
      },
    })

    pi.registerTool({
      name: 'avenor_prompt',
      label: 'Avenor Prompt',
      description:
        'Send a prompt to a run you are supervising. mode sets when it runs: steer delivers into the active turn before the next model call, or starts the next turn when idle. follow-up (default) queues the next turn after the current one ends. interrupt stops the current turn and runs this prompt next.',
      parameters: Type.Object({
        run_id: Type.String({ minLength: 1, description: 'Run ID or label' }),
        prompt: Type.String({ minLength: 1, description: 'Prompt text to send' }),
        mode: Type.Optional(Type.Union([
          Type.Literal('steer'),
          Type.Literal('follow-up'),
          Type.Literal('interrupt'),
        ], { description: 'Delivery mode (default follow-up)' })),
        supervisor_id: Type.Optional(Type.String({ description: 'Reuse an existing supervisor by socket path' })),
      }),
      async execute(_toolCallId, params) {
        const result = await deps.promptTool({
          runId: params.run_id,
          prompt: params.prompt,
          mode: parsePromptMode(params.mode),
          supervisorId: params.supervisor_id,
        })
        return {
          content: [{ type: 'text', text: JSON.stringify(result, null, 2) }],
          details: result,
        }
      },
    })

    pi.registerTool({
      name: 'avenor_message',
      label: 'Avenor Message',
      description:
        'Tell, ask, reply to, resume or withdraw a message between agent runs. Every action is explicit and the result states whether a failed ask can still be withdrawn. `control_reply` is retained in the contract but no surface can deliver one.',
      parameters: Type.Object({
        action: Type.Union([
          Type.Literal('tell'),
          Type.Literal('ask'),
          Type.Literal('reply'),
          Type.Literal('resume'),
          Type.Literal('withdraw'),
          Type.Literal('control_reply'),
        ], { description: 'tell | ask | reply | resume | withdraw | control_reply' }),
        node: Type.Optional(Type.String({ description: 'Narrow the target by node name (tell/ask/resume)' })),
        target: Type.Optional(Type.String({ description: 'Run id, peer label, or "self" for tell/ask/resume. For tell/ask only, "parent" addresses the immediate spawn parent without node. For control_reply, use the opaque control message id.' })),
        message: Type.Optional(Type.String({ description: 'Message text for tell/ask/reply/resume' })),
        reply_to: Type.Optional(Type.String({ description: 'Inbound message id being answered (reply)' })),
        message_id: Type.Optional(Type.String({ description: 'Ask id being withdrawn (withdraw)' })),
        return_if_busy: Type.Optional(Type.Boolean({ description: 'Ask only: return early for a running target if your inbox is active' })),
        timeout_ms: Type.Optional(Type.Integer({ description: 'Bound on the ask wait in milliseconds' })),
        label: Type.Optional(Type.String({ description: 'Override label for the resumed run (resume)' })),
        idempotency_key: Type.Optional(Type.String({ description: 'Forwarded verbatim to the resume authority (resume)' })),
        payload: Type.Optional(Type.Unknown({ description: 'Control reply body (control_reply)' })),
      }),
      async execute(_toolCallId, params, signal) {
        const provider = await messageProvider(undefined)
        const result = await deps.messageTool(params, provider, { signal })
        return {
          content: [{ type: 'text', text: result.text ?? '' }],
          details: resultOutput(result),
        }
      },
      renderCall(args, theme) {
        return renderMessageResumeCall(args, theme)
      },
      renderResult(result, { expanded, isPartial }, theme, context) {
        return renderMessageResumeResult(result, { expanded, isPartial }, theme, context.args)
      },
    })

    pi.registerTool({
      name: 'avenor_group',
      label: 'Avenor Group',
      description: 'List, join, leave, post to, read, update or close a group as the bound peer.',
      parameters: Type.Unsafe<Record<string, unknown>>(groupFlat),
      prepareArguments: prepareGroupArguments,
      renderCall: renderGroupCall,
      renderResult: renderGroupResult,
      async execute(_toolCallId, params) {
        return formatGroupOutput(await groupTool(params, await messageProvider(undefined)))
      },
    })

    pi.registerTool({
      name: 'avenor_peers',
      label: 'Avenor Peers',
      description:
        "List the visible agent sessions, rename a run, read a run's last agent message, publish this session's working-on blurb, or search peers by keyword. `last` returns the target's final text with its stop reason, or an empty result when the target has no completed turn yet.",
      parameters: Type.Object({
        action: Type.Optional(Type.Union([
          Type.Literal('list'),
          Type.Literal('rename'),
          Type.Literal('last'),
          Type.Literal('update'),
          Type.Literal('search'),
        ], { description: 'list (the default) | rename | last | update | search' })),
        name: Type.Optional(Type.String({ description: 'New display name (rename)' })),
        session_id: Type.Optional(Type.String({ description: 'Run to rename; omitted renames the caller (rename)' })),
        target: Type.Optional(Type.String({ description: 'Peer to read: a run id, a label, or "self" (last)' })),
        working_on: Type.Optional(Type.String({ description: 'What this session is working on, up to 512 characters; omitted or empty clears the blurb (update)' })),
        query: Type.Optional(Type.String({ description: 'Keyword matched against each peer\'s label and working-on blurb (search)' })),
        repo: Type.Optional(Type.String({ description: 'Repo filter matched against each peer\'s working directory (search)' })),
        node: Type.Optional(Type.String({ description: 'Filter by node name (list/search/last)' })),
        harness: Type.Optional(Type.String({ description: 'Harness filter matched against each peer\'s backend (search)' })),
      }),
      async execute(_toolCallId, params) {
        const provider = await messageProvider(undefined)
        const result = await peersTool(params, provider)
        const text = result.action === 'list'
          ? [result.text, renderPeerList(result.peers)].filter(part => part !== '').join('\n\n')
          : result.action === 'search'
            ? [result.text, renderPeerMatches(result.peers, result.matched_on ?? {}, result.search?.query ?? '', result.search?.repo ?? '', result.search?.harness ?? '', result.search?.node)].filter(part => part !== '').join('\n\n')
            : result.text
        return {
          content: [{ type: 'text', text }],
          details: peersDetails(result),
        }
      },
    })

    // The merged workflow tool: one registration whose `action` selects the
    // verb, routed through the shared core router.
    pi.registerTool({
      name: 'avenor_workflow',
      label: 'Avenor Workflow',
      description: "Drive a durable workflow instance: read its status, detail, events or wait for it; report controller readiness or status; or record a gate decision, complete a handoff activation, or cancel the instance. One `action` selects the verb. Read-only actions need no permission; gate, complete and cancel keep their authority checks.",
      parameters: Type.Object({
        action: Type.Union([
          Type.Literal('status'),
          Type.Literal('inspect'),
          Type.Literal('events'),
          Type.Literal('wait'),
          Type.Literal('ready'),
          Type.Literal('controller_status'),
          Type.Literal('gate'),
          Type.Literal('complete'),
          Type.Literal('cancel'),
        ], { description: 'Action to perform' }),
        workflow_id: Type.Optional(Type.String({ description: 'Workflow ID' })),
        controller_id: Type.Optional(Type.String({ description: 'Controller ID; omit for controller_status to list all controllers' })),
        after_seq: Type.Optional(Type.Integer({ description: 'Only include events with sequence greater than this value (events)' })),
        limit: Type.Optional(Type.Integer({ description: 'Max events or candidates to return (0 for the server default)' })),
        timeout: Type.Optional(Type.String({ description: 'Maximum wait time, such as 30s, 5m, or 1h (default 30s; wait)' })),
        node_id: Type.Optional(Type.String({ description: 'Node ID (gate, complete)' })),
        gate_id: Type.Optional(Type.String({ description: 'Gate ID (gate)' })),
        activation_id: Type.Optional(Type.String({ description: 'Activation ID (gate, complete)' })),
        attempt_id: Type.Optional(Type.String({ description: 'Attempt ID (complete)' })),
        lease_id: Type.Optional(Type.String({ description: 'Lease ID (complete)' })),
        owner_token: Type.Optional(Type.String({ description: 'Lease owner token (complete)' })),
        operation: Type.Optional(Type.Union([
          Type.Literal('satisfy'),
          Type.Literal('reject'),
          Type.Literal('waive'),
          Type.Literal('external_result'),
        ], { description: 'Gate operation (gate)' })),
        actor: Type.Optional(Type.String({ description: 'Actor id (gate, cancel)' })),
        reason: Type.Optional(Type.String({ minLength: 1, description: 'Reason (gate, cancel)' })),
        outcome: Type.Optional(Type.String({ description: 'Outcome (gate, complete)' })),
        subject: Type.Optional(Type.Unknown({ description: 'Bound exact subject as JSON (gate)' })),
        poll_id: Type.Optional(Type.String({ description: 'External poll id (gate external_result)' })),
        source: Type.Optional(Type.String({ description: 'External result source (gate external_result)' })),
        result: Type.Optional(Type.String({ description: 'External result status (gate external_result)' })),
        response_hash: Type.Optional(Type.String({ description: 'Response hash (gate external_result)' })),
        observed_at: Type.Optional(Type.String({ description: 'Observed-at RFC3339 timestamp (gate external_result)' })),
        evidence_ids: Type.Optional(Type.Array(Type.String(), { description: 'Evidence IDs (gate)' })),
        outputs: Type.Optional(Type.Unknown({ description: 'Declared outputs as JSON (complete)' })),
        artifacts: Type.Optional(Type.Unknown({ description: 'Staged evidence artifacts as JSON (complete)' })),
        supervisor_id: Type.Optional(Type.String({ description: 'Supervisor ID for multi-supervisor mode' })),
      }),
      async execute(_toolCallId, params) {
        const result = await deps.runWorkflowTool(params)
        return {
          content: [{ type: 'text', text: JSON.stringify(result.value, null, 2) }],
          details: result.value,
        }
      },
      renderCall(args, theme) {
        return renderWorkflowCall(args, theme)
      },
      renderResult(result, options, theme, context) {
        return renderWorkflowResult(result, options, theme, context.args)
      },
    })

    pi.registerTool({
      name: 'avenor_events',
      label: 'Avenor Events',
      description: 'Read events from a run. Filter by type. Returns last N events. A broker peer has no event log; peers action last reads its last agent message. A label shared by several peers answers with the matching run ids.',
      parameters: Type.Object({
        run_id: Type.String({ description: 'Run ID to read events from' }),
        types: Type.Optional(Type.Array(Type.String(), { description: 'Filter by event types' })),
        limit: Type.Optional(Type.Number({ description: 'Max events to return (default 50)' })),
        supervisor_id: Type.Optional(Type.String({ description: 'Reuse an existing supervisor by socket path' })),
      }),
      async execute(_toolCallId, params) {
        const result = await deps.eventsTool({
          runId: params.run_id,
          types: params.types,
          limit: params.limit,
          supervisorId: params.supervisor_id,
        })
        return {
          content: [{ type: 'text', text: JSON.stringify(result, null, 2) }],
          details: result,
        }
      },
      renderCall(args, theme, context) {
        return renderEventsCall(context.args, theme)
      },
      renderResult(result, { expanded, isPartial }, theme, context) {
        return renderEventsResult(result, { expanded, isPartial }, theme, context.args)
      },
    })

    pi.registerTool({
      name: 'avenor_shutdown',
      label: 'Avenor Shutdown',
      description: 'Shut down the avenor supervisor and clean up temp files.',
      parameters: Type.Object({
        supervisor_id: Type.Optional(Type.String({ description: 'Supervisor to shut down (defaults to singleton)' })),
        force: Type.Optional(Type.Boolean({ description: 'Force shutdown instead of graceful' })),
      }),
      async execute(_toolCallId, params) {
        // Remove only the target supervisor's tracked runs first so we can
        // decide whether polling should continue or stop cleanly. Runs that
        // carry the current singleton socket (or no socket) all belong to the
        // singleton namespace and are removed together.
        const target = params.supervisor_id
        const targetIsSingleton = target === undefined
          || Boolean(deps.Supervisor.isCurrentInstance?.(target))
        let removed = 0
        for (const [key, run] of trackedRuns) {
          const matches = targetIsSingleton
            ? !run.supervisorId || Boolean(deps.Supervisor.isCurrentInstance?.(run.supervisorId))
            : run.supervisorId === target
          if (matches) {
            trackedRuns.delete(key)
            removed++
          }
        }
        if (removed > 0 && trackedRuns.size === 0) {
          await stopPolling()
        } else if (removed > 0) {
          // Runs on other supervisors remain. Invalidate any in-flight tick so
          // the deleted runs never emit terminal events, then resume polling
          // immediately so the status widget is not blanked for a frame.
          pollingActive = false
          pollingGeneration++
          await pollInFlight?.catch(() => {})
          startPolling()
        }
        const result = await deps.shutdownTool({
          supervisorId: params.supervisor_id,
          force: params.force,
        })
        // The supervisor behind this client just stopped; drop its binding so
        // the next call dials a fresh one. Other supervisors stay bound. The
        // in-process singleton is reachable through both the default binding
        // and its own id, so a stopped singleton drops both.
        disposeHostProvider(params.supervisor_id)
        if (targetIsSingleton && target !== undefined) disposeHostProvider(undefined)
        return {
          content: [{ type: 'text', text: JSON.stringify(result, null, 2) }],
          details: result,
        }
      },
      renderCall(args, theme, context) {
        return renderShutdownCall(context.args, theme)
      },
      renderResult(result, { expanded, isPartial }, theme, context) {
        return renderShutdownResult(result, { expanded, isPartial }, theme, context.args)
      },
    })

    pi.registerTool({
      name: 'avenor_kill',
      label: 'Avenor Kill',
      description: 'Terminate a run without shutting down the supervisor. Other runs and the supervisor itself keep running.',
      parameters: Type.Object({
        run_id: Type.String({ minLength: 1, description: 'Run ID or label to terminate' }),
        supervisor_id: Type.Optional(Type.String({ description: 'Reuse an existing supervisor by socket path' })),
      }),
      async execute(_toolCallId, params) {
        const result = await deps.killTool({ runId: params.run_id, supervisorId: params.supervisor_id })
        return {
          content: [{ type: 'text', text: JSON.stringify(result, null, 2) }],
          details: result,
        }
      },
    })

    pi.registerCommand('avenor-status', {
      description: 'Show status of all avenor runs',
      handler: async (_args, ctx) => {
        const entries = await pollRuns()
        updateWidget(entries)
        if (entries.length === 0) {
          ctx.ui.notify('No active avenor runs', 'info')
          return
        }
        ctx.ui.setWidget('avenor-status-detail', entries.map(entry => formatRunLine(entry)))
      },
    })

    pi.registerCommand('avenor-errors', {
      description: 'Show and clear recent Avenor polling errors',
      handler: async (_args, ctx) => {
        if (pollingErrors.length === 0) {
          ctx.ui.setWidget('avenor-errors', undefined)
          ctx.ui.notify('No recorded avenor polling errors', 'info')
          return
        }

        const errorLines = pollingErrors.map(error => {
          const run = error.runId ? ` [${error.runId}]` : ''
          const timestamp = new Date(error.timestamp).toLocaleTimeString()
          return `${timestamp} ${error.message}${run}: ${error.error}`
        })
        ctx.ui.setWidget('avenor-errors', errorLines)
        clearPollingErrors()
      },
    })

    pi.registerCommand('avenor-watch', {
      description: 'Open a live run inspector by run ID, label, or agent name',
      getArgumentCompletions: (prefix: string) => {
        const items = Array.from(trackedRuns.values())
          .filter(run => run.label.startsWith(prefix) || run.agent?.startsWith(prefix) || run.runId.startsWith(prefix))
          .map(run => ({
            value: run.runId,
            label: `${sanitizeText(run.label)} (${sanitizeText(run.agent ?? 'roster')}, ${sanitizeText(run.runId).slice(0, 8)})`,
          }))
        return items.length > 0 ? items : null
      },
      handler: async (args, ctx) => {
        await openRunInspector(ctx, {
          trackedRuns: Array.from(trackedRuns.values()).map(toWatchRunRef),
          initialRunId: args?.trim() || undefined,
          deps: {
            ...createWatchDeps(),
            resumeRun: (run, text) => resumeTrackedRun(run, text),
          },
          onTrackRun: (run, status) => {
            upsertTrackedRun(run, status, false)
            if (status && !isTerminalStatus(status.status)) {
              startPolling()
            }
          },
        })
      },
    })

    pi.registerCommand('avenor-background', {
      description: 'Move blocking avenor waits (avenor_result, blocking avenor_spawn) to the background',
      handler: async (_args, ctx) => {
        const waits = [...pendingWaits]
        if (waits.length === 0) {
          ctx.ui.notify('No blocking avenor waits to background', 'info')
          return
        }
        for (const wait of waits) {
          pendingWaits.delete(wait)
          // A backgrounded stop is consumed only by the waiter itself. The
          // run id parsed from the wait key is enough; each tool reports its
          // own run from its own call context.
          const runId = wait.runKey.slice(wait.runKey.indexOf('\u0000') + 1)
          wait.interrupt({ runId, status: 'backgrounded' })
        }
        ctx.ui.notify(`Moved ${waits.length} blocking wait${waits.length === 1 ? '' : 's'} to the background`, 'info')
      },
    })

    pi.registerCommand('avenor-cancel', {
      description: 'Cancel a running avenor sub-agent',
      getArgumentCompletions: (prefix: string) => {
        const runs = Array.from(trackedRuns.values())
        const items = runs
          .filter(run => run.label.startsWith(prefix) || run.agent?.startsWith(prefix) || run.runId.startsWith(prefix))
          .map(run => {
            // A run id is only unique within a supervisor; when custom
            // supervisors reuse ids (e.g. rt_1), encode the supervisor so the
            // cancel command routes through the recorded socket.
            const shared = runs.some(other => other !== run && other.runId === run.runId)
            const value = shared ? `${run.supervisorId ?? ''}::${run.runId}` : run.runId
            return {
              value,
              label: `${sanitizeText(run.label)} (${sanitizeText(run.agent ?? 'roster')}, ${sanitizeText(run.runId).slice(0, 8)})`,
            }
          })
        return items.length > 0 ? items : null
      },
      handler: async (args, ctx) => {
        if (!args?.trim()) {
          ctx.ui.notify('Usage: /avenor-cancel <run_id>', 'warning')
          return
        }
        const raw = args.trim()
        // Core's validateRunId restricts run ids to [a-zA-Z0-9_-], so '::'
        // never appears in the run id part and the last '::' is always the
        // boundary, even when a supervisor socket name itself contains '::'.
        const sep = raw.lastIndexOf('::')
        const supervisorId = sep >= 0 ? raw.slice(0, sep) || undefined : undefined
        const runId = sep >= 0 ? raw.slice(sep + 2) : raw
        const run = getTrackedRun(runId, supervisorId)
        const label = run?.label ?? runId
        const runtimeId = run?.runtimeId ?? run?.lastStatus?.runtime_id
        if (!runtimeId) {
          ctx.ui.notify(`No runtime id available for "${label}"`, 'warning')
          return
        }

        const ok = await ctx.ui.confirm('Cancel run', `Cancel "${label}" (${runId.slice(0, 8)})?`)
        if (!ok) return

        try {
          const watchDeps = createWatchDeps()
          await watchDeps.cancelRun(toWatchRunRef(run ?? { runId, agent: 'unknown', label, startTime: Date.now() }), runtimeId)
          ctx.ui.notify(`Cancelled "${label}"`, 'info')
        } catch (err) {
          ctx.ui.notify(`Failed to cancel: ${err instanceof Error ? err.message : String(err)}`, 'error')
        }
      },
    })
  }
}

// Re-export event channels, adapters, and payload types for companion extensions.
// These adapters use Pi's shared bus and do not create a second bus.
export {
  CHANNEL_DELIVERY_ERROR,
  CHANNEL_LAST_TURN_ERROR,
  CHANNEL_PEER_ERROR,
  CHANNEL_POLL_COMPLETED,
  CHANNEL_POLL_ERROR,
  CHANNEL_RUN_TERMINAL,
  createDeliveryErrorPayload,
  createLastTurnErrorPayload,
  createPeerErrorPayload,
  createPollCompletedPayload,
  createPollErrorPayload,
  createRunTerminalPayload,
  emitAvenorEvent,
  onAvenorEvent,
} from './events.js'
export type {
  AvenorEventBus,
  AvenorEventChannel,
  AvenorEventMap,
  AvenorRunStatus,
  DeliveryErrorPayload,
  DeliveryErrorPayloadInput,
  DeliveryErrorSource,
  LastTurnErrorPayload,
  LastTurnErrorPayloadInput,
  PeerErrorOperation,
  PeerErrorPayload,
  PeerErrorPayloadInput,
  PollCompletedPayload,
  PollErrorPayload,
  PollErrorPayloadInput,
  PollErrorSource,
  RunTerminalPayload,
  RunTerminalPayloadInput,
} from './events.js'

// spawnToolParameters is the spawn tool's published parameter text. Every
// description comes from schemas/spawn.input.json through @dougbots/avenor-core,
// so this surface cannot reword what the others publish.
export const spawnToolParameters = Type.Object({
  agent: Type.Optional(Type.String({ description: spawnFieldDescription('agent') })),
  prompt: Type.Optional(Type.String({ description: spawnFieldDescription('prompt') })),
  prompt_file: Type.Optional(Type.String({ description: spawnFieldDescription('prompt_file') })),
  dir: Type.Optional(Type.String({ minLength: 1, description: spawnFieldDescription('dir') })),
  label: Type.Optional(Type.String({ description: spawnFieldDescription('label') })),
  timeout: Type.Optional(Type.String({ description: spawnFieldDescription('timeout') })),
  model: Type.Optional(Type.String({ description: spawnFieldDescription('model') })),
  thinking: Type.Optional(Type.Union([
    Type.Literal('off'), Type.Literal('minimal'), Type.Literal('low'), Type.Literal('medium'),
    Type.Literal('high'), Type.Literal('xhigh'), Type.Literal('max'),
  ], { description: spawnFieldDescription('thinking') })),
  backend: Type.Optional(Type.Union(
    spawnFieldEnum('backend').map((value) => Type.Literal(value)),
    { description: spawnFieldDescription('backend') },
  )),
  roster_file: Type.Optional(Type.String({ description: spawnFieldDescription('roster_file') })),
  roster_entry: Type.Optional(Type.String({ description: spawnFieldDescription('roster_entry') })),
  server_url: Type.Optional(Type.String({ description: spawnFieldDescription('server_url') })),
  persist_sessions: Type.Optional(Type.Boolean({ description: spawnFieldDescription('persist_sessions') })),
  messaging: Type.Optional(Type.Boolean({ description: spawnFieldDescription('messaging') })),
  delegation: Type.Optional(Type.Boolean({ description: spawnFieldDescription('delegation') })),
  supervisor_id: Type.Optional(Type.String({ description: spawnFieldDescription('supervisor_id') })),
  wait: Type.Optional(Type.Boolean({ description: spawnFieldDescription('wait') })),
})

export default createExtension()
