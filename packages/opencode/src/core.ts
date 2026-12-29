import type { Hooks, ToolContext } from '@opencode-ai/plugin'
import { tool } from '@opencode-ai/plugin'

import {
  formatAnswerPermissionOutput,
  formatEventsOutput,
  formatInspectOutput,
  formatMessageOutput,
  formatPeersOutput,
  formatGroupOutput,
  formatResultOutput,
  formatShutdownOutput,
  formatKillOutput,
  formatPromptOutput,
  formatStatusOutput,
  formatWorkflowControllerStatusOutput,
} from './render.js'
import {
  BridgeClient,
  boundFinalOutput,
  codeFence,
  extractTurnText,
  isValidBrokerSessionId,
  isTerminalStatus,
  normalizeTurnStopReason,
  noticeOutput,
  parsePromptMode,
  PEER_MESSAGE_NOTICE,
  sanitize,
  spawnFieldDescription,
  spawnFieldEnum,
  THINKING_LEVELS,
  ToolError,
  validateSpawnSelection,
  type BridgeInboundAskNotification,
  type BridgeInitResult,
  type BridgeLifecycleNoticeNotification,
  type BridgeNotification,
  type BridgeNoticeNotification,
  type BridgeRunClosedNotification,
  type BridgeRunSnapshotNotification,
  type BridgeToolCallResult,
  type GroupResult,
  type InspectResult,
  type LifecycleNotice,
  type PeersRouterResult,
  type ResultResult,
  type RunSnapshotView,
  type StatusResult,
} from '@dougbots/avenor-core'

import type { PanelRun, PanelSnapshot, PanelTranscript } from './panel-rpc.js'

/** The bridge methods this plugin calls; tests supply a fake. */
export type OpenCodeBridge = Pick<
  BridgeClient,
  | 'start'
  | 'toolCall'
  | 'sessionBind'
  | 'sessionUnbind'
  | 'sessionInbound'
  | 'sessionActivity'
  | 'sessionHarnessName'
  | 'sessionLastTurn'
  | 'inboundDeliveryFailed'
  | 'runWatch'
  | 'runUnwatch'
  | 'onNotification'
  | 'close'
>

type TrackedRun = {
  runId: string
  runtimeId?: string
  sessionId?: string
  agent?: string
  model?: string
  backend?: string
  rosterFile?: string
  rosterEntry?: string
  effectiveAgent?: string
  effectiveModel?: string
  effectiveBackend?: string
  orchestratorSessionId: string
  label: string
  supervisorId?: string
  monitoring: boolean
  latestSeq?: number
  lastSnapshot?: RunSnapshotView
  /**
   * The child carries a parent route to this session's bound run, so the
   * supervisor pushes its lifecycle transitions into the inbox the bridge
   * consumes. True only when the spawn named the parent run; a run without a
   * route is supervised by this plugin's monitor prompts alone.
   */
  parentRoute?: boolean
  /** The permission request the session was already told about. */
  notifiedPermKey?: string
  /**
   * True while an in-session tool call owns this run's delivery — a blocking
   * spawn wait or an avenor_result wait. The pushed-notice path defers to
   * that call, which renders the transition itself when it returns.
   */
  blocking?: boolean
}

/** One bound conversation: the broker run this conversation acts as. */
type ConversationBinding = {
  supervisorSocket?: string
  sessionId: string
  runId: string
  label: string
  dir?: string
}

/** The process seams a test can replace; production uses a real bridge. */
export interface AvenorCoreOptions {
  retainPanelHistory?: boolean
  /** The bridge client; production creates one lazily, tests inject a fake. */
  bridge?: OpenCodeBridge
}

type MonitorStopReason = 'permission-routed' | 'shutdown' | 'abort' | 'result'

type MonitorOutcome = {
  kind: 'terminal' | 'waiting' | 'aborted' | 'shutdown' | 'stopped' | 'error'
  snapshot: RunSnapshotView
  notified?: boolean
  error?: string
}

type ActiveMonitor = {
  stopReason?: MonitorStopReason
  promise: Promise<MonitorOutcome>
  wake?: () => void
}

const FINAL_OUTPUT_CHARS = 1_500
const METADATA_TEXT_CHARS = 400
const TRANSCRIPT_PREVIEW_ENTRIES = 3

const EMPTY_SNAPSHOT_LIMITS = {
  transcript_entries: 64,
  text_chars: 4_000,
  tool_preview_chars: 1_000,
  tools: 24,
  permissions: 16,
  legacy_keys: 128,
}

function emptySnapshot(identity: RunSnapshotView['identity'] = {}): RunSnapshotView {
  return {
    identity,
    limits: { ...EMPTY_SNAPSHOT_LIMITS },
    ended: false,
    assistant_text: '',
    thought_text: '',
    user_text: '',
    transcript: [],
    tools: [],
    live_tools: [],
    permissions: [],
  }
}

function clipTail(text: string | undefined, limit: number): string | undefined {
  if (!text) return undefined
  if (text.length <= limit) return text
  return text.slice(text.length - limit)
}

export function terminalStatus(snapshot: RunSnapshotView, fallback?: StatusResult): string {
  if (fallback?.status) return fallback.status
  if (snapshot.phase && isTerminalStatus(snapshot.phase)) return snapshot.phase
  return snapshot.stop_reason ?? 'done'
}

function formatLiveTool(snapshot: RunSnapshotView): string | undefined {
  const tool = snapshot.live_tools[snapshot.live_tools.length - 1]
  if (!tool) return undefined
  const base = tool.title ?? tool.kind ?? tool.id ?? tool.key
  const status = tool.status ? ` (${tool.status})` : ''
  const preview = clipTail(tool.preview, 120)
  return preview ? `${base}${status}: ${preview}` : `${base}${status}`
}

function formatTranscriptEntry(entry: RunSnapshotView['transcript'][number]): string | undefined {
  const text = clipTail(entry.text?.trim(), 120)
  switch (entry.kind) {
    case 'assistant':
      return text ? `assistant: ${text}` : undefined
    case 'thought':
      return text ? `thought: ${text}` : undefined
    case 'user':
      return text ? `user: ${text}` : undefined
    case 'tool': {
      const title = entry.title ?? 'tool'
      const status = entry.status ? ` (${entry.status})` : ''
      return text ? `${title}${status}: ${text}` : `${title}${status}`
    }
    case 'permission':
      return text ? `permission: ${text}` : undefined
    case 'status':
      return text ? `status: ${text}` : undefined
    case 'session':
      return text ? `session: ${text}` : undefined
  }
}

function formatTranscriptPreview(snapshot: RunSnapshotView): string | undefined {
  const lines = snapshot.transcript
    .slice(-TRANSCRIPT_PREVIEW_ENTRIES)
    .map(formatTranscriptEntry)
    .filter((line): line is string => Boolean(line))
  if (lines.length === 0) return undefined
  return clipTail(lines.join('\n'), METADATA_TEXT_CHARS)
}

type HostIdentityMetadataInput = Pick<TrackedRun, 'agent' | 'model' | 'backend' | 'rosterFile' | 'rosterEntry' | 'effectiveAgent' | 'effectiveModel' | 'effectiveBackend'>

type HostIdentityStatus = Pick<StatusResult, 'roster_file' | 'roster_entry' | 'agent' | 'model' | 'backend' | 'effective_agent' | 'effective_model' | 'effective_backend'>

/** Project shared spawn identity into OpenCode metadata without resolving rosters here. */
export function hostIdentityMetadata(
  run: HostIdentityMetadataInput = {},
  status?: HostIdentityStatus,
): Record<string, unknown> {
  const metadata: Record<string, unknown> = {}
  const add = (key: string, value: unknown) => {
    if (typeof value === 'string' && value.length > 0) metadata[key] = value
  }

  add('roster_file', status?.roster_file ?? run.rosterFile)
  add('roster_entry', status?.roster_entry ?? run.rosterEntry)
  add('effective_agent', status?.effective_agent ?? status?.agent ?? run.effectiveAgent)
  add('effective_model', status?.effective_model ?? status?.model ?? run.effectiveModel)
  add('effective_backend', status?.effective_backend ?? status?.backend ?? run.effectiveBackend)
  return metadata
}

export function buildSnapshotMetadata(
  snapshot: RunSnapshotView,
  run?: HostIdentityMetadataInput,
  status?: HostIdentityStatus,
): Record<string, unknown> {
  const metadata: Record<string, unknown> = {}
  if (snapshot.phase) metadata.phase = snapshot.phase
  if (snapshot.latest_seq !== undefined) metadata.latest_seq = snapshot.latest_seq
  const liveTool = formatLiveTool(snapshot)
  if (liveTool) metadata.live_tool = liveTool
  const transcriptPreview = formatTranscriptPreview(snapshot)
  if (transcriptPreview) metadata.transcript_preview = transcriptPreview
  const pendingPermission = clipTail(
    snapshot.pending_permission?.description
      ?? snapshot.pending_permission?.question
      ?? snapshot.phase_label,
    METADATA_TEXT_CHARS,
  )
  if (pendingPermission) metadata.pending_permission = pendingPermission
  Object.assign(metadata, hostIdentityMetadata(run, status))
  return metadata
}

export function buildWaitingText(run: TrackedRun, snapshot: RunSnapshotView): string {
  const permission = snapshot.pending_permission
  const lines = [
    `Sub-agent "${run.label}" is waiting for input.`,
  ]

  if (permission) {
    lines.push(
      `Permission request: ${permission.description ?? permission.question ?? permission.tool ?? 'permission requested'}`,
      `To answer: call \`avenor_answer_permission\` with run_id "${run.runId}", option_id "allow_once" | "allow_always" | "deny"`,
    )
  } else if (snapshot.phase_label) {
    lines.push(`Question: ${snapshot.phase_label}`)
  }

  const transcriptPreview = formatTranscriptPreview(snapshot)
  if (transcriptPreview) {
    lines.push('', `Recent context:\n${transcriptPreview}`)
  }

  if (!permission) {
    lines.push(
      `Use \`avenor_message\` with action "resume" and target "${run.runId}" to respond, or \`avenor_status\` to re-check.`,
    )
  }

  return lines.join('\n')
}

function buildCompletionText(
  run: TrackedRun,
  snapshot: RunSnapshotView,
  status?: StatusResult,
  finalOutput?: string,
  noticeBody?: string,
): string {
  const lines = [
    `Sub-agent "${run.label}" finished with status **${terminalStatus(snapshot, status)}**.`,
  ]

  const stopReason = status?.stop_reason ?? snapshot.stop_reason
  if (stopReason && stopReason.toUpperCase() !== terminalStatus(snapshot, status).toUpperCase()) {
    lines.push(`Stop reason: ${stopReason}`)
  }

  const sessionId = status?.session_id ?? snapshot.identity.session_id
  if (sessionId) {
    lines.push(`Session: \`${sessionId}\``)
  }

  // A pushed notice holds the child's whole result, so the completion shows it
  // as it stands instead of the clipped preview the inspection carries. Without
  // one the inspected preview is all there is.
  const notice = noticeOutput(noticeBody)
  const output = notice ?? clipTail(finalOutput ?? snapshot.final_output, FINAL_OUTPUT_CHARS)
  if (output) {
    const fence = codeFence(output)
    lines.push('', 'Final output:', `${fence}text`, output, fence)
  }

  lines.push(
    '',
    `Call \`avenor_events\` with \`run_id: "${run.runId}"\` for raw events, or \`avenor_message\` with action "resume" to iterate.`,
  )

  return lines.join('\n')
}

// Channel block pattern: <channel source="agent-reviewer" from_run_id="abc123" from_role="reviewer">content</channel>
const CHANNEL_RE = /<channel\s+source="([^"]*)"(?:\s+from_run_id="([^"]*)")?(?:\s+from_role="([^"]*)")?[^>]*>([\s\S]*?)<\/channel>/g

/**
 * One inbound message's frame. The text below the header is a peer's words, so
 * it is marked as such and never read as an operator instruction. The host
 * names the reply arguments; the preface says to answer here with this host's
 * own avenor_message tool using those arguments without parsing the peer's
 * text, and the refusal wording passes through intact.
 */
function formatAgentMessage(source: string, fromRunId: string, content: string, messageId: string): string {
  const label = sanitize(source.replace(/^agent-/, '') || source)
  const shortId = sanitize(fromRunId ? fromRunId.slice(0, 8) : '')
  // The id arrives from the inbound frame, so every mention of it in this
  // trusted frame is a JSON string literal: quotes, backslashes and newlines
  // in a crafted id cannot break out of the instruction it rides in.
  const quotedId = JSON.stringify(messageId)
  const lines = [
    `📨 ${label} (${shortId})`,
    '',
    PEER_MESSAGE_NOTICE,
    '',
    ...content.trim().split('\n').map(l => `  ${l}`),
  ]
  if (messageId) {
    lines.push(
      '',
      `This message arrived through the avenor inbox (message id ${quotedId}). When its trailing note tells you to answer — it names avenor_message and the reply arguments (action "reply", reply_to ${quotedId}, message "...") — answer here with this host's avenor_message tool, passing those same arguments; the note's call_cli fallback does not apply to this conversation. A trailing note that says the message cannot be answered here means no answer is possible on this conversation.`,
    )
  }
  return lines.join('\n') + '\n'
}

function renderChannelMessage(match: string, source: string, fromRunId: string, fromRole: string, content: string): string {
  void match
  void fromRole
  return formatAgentMessage(source, fromRunId, content, '')
}

export function formatChannelBlocks(text: string): string {
  CHANNEL_RE.lastIndex = 0
  return text.replace(CHANNEL_RE, (...args: Parameters<typeof renderChannelMessage>) => {
    return renderChannelMessage(
      args[0] as string,
      args[1] as string,
      args[2] as string,
      args[3] as string,
      args[4] as string,
    )
  })
}
/**
 * The two host calls the core needs, supplied per OpenCode generation. V1 and
 * V2 adapters wrap their own client shapes onto these; everything else in the
 * plugin is shared.
 */
export interface PluginHost {
  /**
   * Deliver a user prompt into a session without waiting on the reply, and
   * reject when the host refuses it: the core owns what a refusal means, so an
   * adapter never swallows one.
   */
  promptAsync(sessionId: string, text: string): Promise<void>
  /** Read one settled message; resolve undefined when it cannot be read. */
  getMessage(
    sessionId: string,
    messageId: string,
  ): Promise<{ parts?: unknown[]; content?: unknown[] } | undefined>
  /**
   * Read the session's current native title, or undefined when it cannot be
   * read. Binding a conversation reads it once, so sessions named before the
   * plugin bound them publish their names.
   */
  getSessionTitle?(sessionId: string): Promise<string | undefined>
}

export type PermissionAsk = {
  sessionID?: string
  type?: string
  pattern?: string | string[]
  id?: string
}

export type StepEndedProjection = {
  info: Record<string, unknown>
  settledText: string[] | undefined
}

/**
 * Map a V2 structured error type onto the error-name spellings stopReasonOf
 * recognizes, so a V2 turn ends with the same canonical stop reason a V1 turn
 * would: aborted turns cancel, length errors cap, everything else is an error.
 */
function v2ErrorName(type: string): string {
  if (/abort|cancel|interrupt/i.test(type)) return 'MessageAbortedError'
  if (/length/i.test(type)) return 'MessageOutputLengthError'
  return type
}

/**
 * The text parts of one settled message, in either the V1 parts or the V2
 * content shape. Module-level so both the V1 read path and the V2 projection
 * share one extraction.
 */
export function extractTextParts(raw: unknown): string[] {
  if (!Array.isArray(raw)) return []
  return raw
    .filter((part): part is { type?: string; text?: string } => part !== null && typeof part === 'object')
    .filter(part => part.type === 'text')
    .map(part => part.text ?? '')
}

/**
 * Project one settled message onto the info shape the V1 message.updated event
 * carried. The message must be an assistant message with a completed time, or
 * the projection is undefined and nothing publishes.
 */
export function stepEndedInfo(
  message: { parts?: unknown[]; content?: unknown[] } | undefined,
  sessionID: string,
  messageId: string,
): StepEndedProjection | undefined {
  if (!message) return undefined
  const record = message as Record<string, unknown>
  const time = record.time as { created?: number; completed?: number } | undefined
  if (typeof time?.created !== 'number' || typeof time?.completed !== 'number') return undefined
  const error = record.error as { type?: string } | undefined
  const settledText = extractTextParts(message.parts ?? message.content)
  return {
    info: {
      role: 'assistant',
      sessionID,
      id: messageId,
      // The publish gate skips compaction summaries; forward the message's own
      // flag rather than assuming every step is an ordinary answer.
      summary: record.summary === true,
      time: { created: time.created, completed: time.completed },
      finish: typeof record.finish === 'string' ? record.finish : undefined,
      ...(error?.type ? { error: { name: v2ErrorName(error.type) } } : {}),
    },
    settledText,
  }
}

/**
 * The version-neutral plugin core: the V1 hooks plus the handlers the V2
 * adapter registers through its own domains.
 */
export type AvenorCore = Hooks & {
  dispose(): void
  panelSnapshot(sessionID: string, runId?: string): PanelSnapshot
  onSessionStatus(payload: unknown): void
  onSessionIdle(sessionID: string): Promise<void>
  onSessionAppeared(sessionID: string, directory?: string, executing?: boolean): Promise<void>
  onSessionRenamed(sessionID: string, title: string | undefined): Promise<void>
  onMessageUpdated(info: Record<string, unknown>): Promise<void>
  onPermissionAsk(permission: PermissionAsk): Promise<void>
  onStepEnded(sessionID: string, messageId: string): Promise<void>
  onChatMessage(message: { parts?: Array<{ type?: string; text?: string }> } | undefined): void
  onTextComplete(output: { text: string }): void
  formatChannelBlocks(text: string): string
}

type WatchState = {
  run: TrackedRun
  watchId?: string
  snapshot?: RunSnapshotView
  closed?: { reason: string; retryable: boolean }
  listeners: Set<() => void>
}

type InboundTask = {
  messageId: string
  reportFailure: boolean
  deliver: () => Promise<void>
}

type InboundQueue = {
  active: boolean
  tasks: InboundTask[]
  draining: boolean
}

type GoInspection = {
  run_id?: string
  label?: string
  status: StatusResult
  snapshot?: RunSnapshotView
  final_output?: string
}

type GoSpawnResult = {
  run_id: string
  label: string
  supervisor_id?: string
  runtime_id?: string
  parent_route?: boolean
  parent_warning?: string
}

type GoMessageResult = {
  action?: string
  outcome?: string
  text?: string
  message_id?: string
  run_id?: string
  label?: string
  reply?: string
  picked_up?: boolean
  target_status?: string
  reply_id?: string
  sentinel_file?: string
  on_event?: string
}

export function createAvenorCore(host: PluginHost, options: AvenorCoreOptions = {}): AvenorCore {
  const bridge = options.bridge ?? new BridgeClient({ host: 'opencode' })
  let bridgeInit: Promise<BridgeInitResult> | undefined
  function ensureStarted(): Promise<BridgeInitResult> {
    if (!bridgeInit) bridgeInit = bridge.start()
    return bridgeInit
  }

  const trackedRuns = new Map<string, TrackedRun>()
  const completedRuns = new Map<string, { sessionID: string; run: PanelRun; transcript: PanelTranscript }>()
  const activeMonitors = new Map<string, ActiveMonitor>()
  const sessionIdToRunId = new Map<string, string>()
  const runtimeIdToRunId = new Map<string, string>()

  function unregisterRun(runId: string): void {
    trackedRuns.delete(runId)
    for (const [sessionId, mappedRunId] of [...sessionIdToRunId.entries()]) {
      if (mappedRunId === runId) sessionIdToRunId.delete(sessionId)
    }
    for (const [runtimeId, mappedRunId] of [...runtimeIdToRunId.entries()]) {
      if (mappedRunId === runId) runtimeIdToRunId.delete(runtimeId)
    }
  }

  function panelTranscript(snapshot?: RunSnapshotView, finalOutput = snapshot?.final_output): PanelTranscript {
    const transcript: PanelTranscript = (snapshot?.transcript ?? []).flatMap(({ kind, text, title, status }) => {
      if (kind === 'thought' || kind === 'status' || kind === 'session') return []
      const content = kind === 'tool' ? [title, status, text].filter(Boolean).join(' — ') : text ?? title
      return content ? [{ kind, text: content }] : []
    })
    if (finalOutput && !transcript.some(entry => entry.kind === 'assistant' && entry.text === finalOutput)) {
      transcript.push({ kind: 'result', text: finalOutput.slice(-16_000) })
    }
    return transcript
  }

  function retainCompletedRun(run: TrackedRun, status: string, finalOutput?: string, fallback?: RunSnapshotView): void {
    if (!options.retainPanelHistory || trackedRuns.get(run.runId) !== run) return
    const observed = run.lastSnapshot
    const snapshot = observed?.ended || !fallback ? observed : fallback
    const terminal = isTerminalStatus(status) ? status : terminalStatus(snapshot ?? emptySnapshot())
    completedRuns.set(run.runId, {
      sessionID: run.orchestratorSessionId,
      run: { runId: run.runId, label: run.label, status: terminal },
      transcript: panelTranscript(snapshot, finalOutput),
    })
    if (completedRuns.size > 32) completedRuns.delete(completedRuns.keys().next().value!)
  }

  function panelSnapshot(sessionID: string, runId?: string): PanelSnapshot {
    const active = [...trackedRuns.values()].filter(run => run.orchestratorSessionId === sessionID).reverse()
    const completed = [...completedRuns.values()].filter(run => run.sessionID === sessionID).reverse()
    const runs = [
      ...active.map(run => ({
        runId: run.runId,
        label: run.label,
        status: run.lastSnapshot?.phase ?? (run.monitoring ? 'running' : 'pending'),
      })),
      ...completed.map(entry => entry.run),
    ]
    const selected = runId ?? (runs.length === 1 ? runs[0]?.runId : undefined)
    const run = active.find(run => run.runId === selected)
    const transcript = run ? panelTranscript(run.lastSnapshot) : completed.find(entry => entry.run.runId === selected)?.transcript ?? []
    return { runs, transcript }
  }

  function registerSessionId(sessionId: string | undefined, runtimeId: string | undefined, runId: string): void {
    const run = trackedRuns.get(runId)
    if (run) {
      if (sessionId) run.sessionId = sessionId
      if (runtimeId) run.runtimeId = runtimeId
    }
    if (sessionId && !sessionIdToRunId.has(sessionId)) {
      sessionIdToRunId.set(sessionId, runId)
    }
    if (runtimeId && !runtimeIdToRunId.has(runtimeId)) {
      runtimeIdToRunId.set(runtimeId, runId)
    }
  }

  function syncRunSnapshot(run: TrackedRun, snapshot: RunSnapshotView): void {
    run.lastSnapshot = snapshot
    if (snapshot.latest_seq !== undefined) run.latestSeq = snapshot.latest_seq
    registerSessionId(snapshot.identity.session_id, snapshot.identity.runtime_id, run.runId)
  }

  function updateRunIdentity(run: TrackedRun, status: StatusResult): void {
    run.rosterFile = status.roster_file ?? run.rosterFile
    run.rosterEntry = status.roster_entry ?? run.rosterEntry
    run.effectiveAgent = status.effective_agent ?? status.agent ?? run.effectiveAgent
    run.effectiveModel = status.effective_model ?? status.model ?? run.effectiveModel
    run.effectiveBackend = status.effective_backend ?? status.backend ?? run.effectiveBackend
    run.agent = run.effectiveAgent ?? run.agent
    run.model = run.effectiveModel ?? run.model
    run.backend = run.effectiveBackend ?? run.backend
  }

  async function callBridgeTool(
    toolName: string,
    args: object,
    callOptions: { sessionId?: string; signal?: AbortSignal } = {},
  ): Promise<BridgeToolCallResult> {
    await ensureStarted()
    const result = await bridge.toolCall(toolName, args, callOptions)
    if (result.is_error) {
      throw new ToolError(result.error_code || 'refused', result.text || result.error_code || 'the call was refused')
    }
    return result
  }

  async function primeTrackedRun(run: TrackedRun, opts: { captureLatestSeq?: boolean } = {}): Promise<StatusResult | undefined> {
    try {
      const result = await callBridgeTool('status', {
        run_id: run.runId,
        ...(run.supervisorId ? { supervisor_id: run.supervisorId } : {}),
      })
      const raw = result.structured as StatusResult | StatusResult[] | undefined
      const status = Array.isArray(raw) ? raw[0] : raw
      if (!status) return undefined
      registerSessionId(status.session_id, status.runtime_id, run.runId)
      updateRunIdentity(run, status)
      if (status.latest_seq !== undefined && opts.captureLatestSeq) {
        run.latestSeq = status.latest_seq
      }
      return status
    } catch {
      return undefined
    }
  }

  async function loadInspection(run: TrackedRun): Promise<GoInspection | undefined> {
    try {
      const result = await callBridgeTool('inspect', {
        run_id: run.runId,
        ...(run.supervisorId ? { supervisor_id: run.supervisorId } : {}),
      })
      const inspection = result.structured as GoInspection | undefined
      if (!inspection) return undefined
      if (inspection.status) updateRunIdentity(run, inspection.status)
      return inspection
    } catch {
      return undefined
    }
  }

  // --- Run watches -----------------------------------------------------------

  const watchesByRun = new Map<string, WatchState>()
  const watchesById = new Map<string, WatchState>()

  function notifyWatch(state: WatchState): void {
    for (const listener of [...state.listeners]) {
      try { listener() } catch { /* isolate listeners */ }
    }
  }

  function applyWatchSnapshot(state: WatchState, snapshot: RunSnapshotView): void {
    const current = state.snapshot ?? state.run.lastSnapshot
    if (
      current?.latest_seq !== undefined &&
      snapshot.latest_seq !== undefined &&
      snapshot.latest_seq < current.latest_seq &&
      !snapshot.ended
    ) {
      return
    }
    state.snapshot = snapshot
    syncRunSnapshot(state.run, snapshot)
    notifyWatch(state)
  }

  function notificationWatch({ watch_id, run_id }: { watch_id: string; run_id: string }): WatchState | undefined {
    const state = watchesById.get(watch_id) ?? watchesByRun.get(run_id)
    return watch_id && state?.watchId && state.watchId !== watch_id ? undefined : state
  }

  function handleRunSnapshot(params: BridgeRunSnapshotNotification['params']): void {
    const state = notificationWatch(params)
    if (!state) return
    applyWatchSnapshot(state, params.snapshot as RunSnapshotView)
  }

  function handleRunClosed(params: BridgeRunClosedNotification['params']): void {
    const state = notificationWatch(params)
    if (!state) return
    if (params.final_snapshot) applyWatchSnapshot(state, params.final_snapshot as RunSnapshotView)
    state.closed = { reason: params.reason, retryable: params.retryable }
    watchesById.delete(params.watch_id)
    if (state.watchId) watchesById.delete(state.watchId)
    if (watchesByRun.get(state.run.runId) === state) watchesByRun.delete(state.run.runId)
    notifyWatch(state)
  }

  async function releaseWatch(state: WatchState | undefined): Promise<void> {
    if (!state) return
    if (watchesByRun.get(state.run.runId) === state) watchesByRun.delete(state.run.runId)
    if (state.watchId) {
      if (watchesById.get(state.watchId) === state) watchesById.delete(state.watchId)
      if (!state.closed) await bridge.runUnwatch(state.watchId).catch(() => {})
    }
  }

  async function ensureWatch(run: TrackedRun): Promise<WatchState> {
    const existing = watchesByRun.get(run.runId)
    if (existing) return existing
    const state: WatchState = { run, listeners: new Set() }
    watchesByRun.set(run.runId, state)
    try {
      await ensureStarted()
      const result = await bridge.runWatch({
        run_id: run.runId,
        ...(run.supervisorId ? { supervisor_id: run.supervisorId } : {}),
      })
      state.watchId = result.watch_id
      watchesById.set(result.watch_id, state)
      if (result.snapshot) applyWatchSnapshot(state, result.snapshot as RunSnapshotView)
      return state
    } catch (error) {
      if (watchesByRun.get(run.runId) === state) watchesByRun.delete(run.runId)
      throw error
    }
  }

  async function stopMonitor(runId: string, reason: MonitorStopReason): Promise<void> {
    const active = activeMonitors.get(runId)
    if (!active) return
    activeMonitors.delete(runId)
    const watch = watchesByRun.get(runId)
    if (watch) {
      watch.run.monitoring = false
      watchesByRun.delete(runId)
    }
    active.stopReason = active.stopReason ?? reason
    active.wake?.()
  }

  async function observeTrackedRun(
    run: TrackedRun,
    observeOptions: {
      abort?: AbortSignal
      onSnapshot?: (snapshot: RunSnapshotView) => void
    } = {},
  ): Promise<MonitorOutcome> {
    const existing = activeMonitors.get(run.runId)
    if (existing) return existing.promise

    run.monitoring = true
    const handle: ActiveMonitor = { promise: Promise.resolve({ kind: 'stopped', snapshot: run.lastSnapshot ?? emptySnapshot() }) }
    activeMonitors.set(run.runId, handle)

    handle.promise = (async (): Promise<MonitorOutcome> => {
      let watch: WatchState | undefined
      let abortListener: (() => void) | undefined
      let resolveWait: (() => void) | undefined

      const wake = (): void => {
        const resolve = resolveWait
        resolveWait = undefined
        resolve?.()
      }
      handle.wake = wake
      const waitForChange = (): Promise<void> => new Promise<void>(resolve => { resolveWait = resolve })
      const notifySnapshot = (snapshot: RunSnapshotView): void => {
        syncRunSnapshot(run, snapshot)
        observeOptions.onSnapshot?.(snapshot)
      }
      const stoppedOutcome = (snapshot: RunSnapshotView): MonitorOutcome | undefined => {
        if (handle.stopReason === 'permission-routed') return { kind: 'waiting', snapshot, notified: true }
        if (handle.stopReason === 'abort') return { kind: 'aborted', snapshot }
        if (handle.stopReason === 'shutdown') return { kind: 'shutdown', snapshot }
        if (handle.stopReason === 'result') return { kind: 'stopped', snapshot }
        return undefined
      }
      const classify = (state: WatchState): MonitorOutcome | undefined => {
        const snapshot = state.snapshot ?? run.lastSnapshot
        if (handle.stopReason) {
          if (snapshot) {
            syncRunSnapshot(run, snapshot)
            return stoppedOutcome(snapshot)
          }
          return stoppedOutcome(run.lastSnapshot ?? emptySnapshot()) ?? { kind: 'stopped', snapshot: emptySnapshot() }
        }
        if (!snapshot) return undefined
        notifySnapshot(snapshot)
        if (snapshot.pending_permission || snapshot.phase === 'waiting') {
          return { kind: 'waiting', snapshot }
        }
        if (snapshot.ended) {
          return { kind: 'terminal', snapshot }
        }
        if (state.closed) {
          return { kind: 'stopped', snapshot }
        }
        return undefined
      }

      try {
        watch = await ensureWatch(run)
        if (watch.snapshot) notifySnapshot(watch.snapshot)
        if (observeOptions.abort) {
          const onAbort = () => {
            void stopMonitor(run.runId, 'abort')
          }
          observeOptions.abort.addEventListener('abort', onAbort, { once: true })
          abortListener = () => observeOptions.abort?.removeEventListener('abort', onAbort)
          if (observeOptions.abort.aborted) {
            await stopMonitor(run.runId, 'abort')
          }
          if (handle.stopReason) wake()
        }
        while (true) {
          const outcome = classify(watch)
          if (outcome) return outcome
          watch.listeners.add(wake)
          await waitForChange()
          watch.listeners.delete(wake)
        }
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error)
        const snapshot = watch?.snapshot ?? run.lastSnapshot ?? emptySnapshot({
          run_id: run.runId,
          run_label: run.label,
          runtime_id: run.runtimeId,
          agent: run.agent,
        })
        syncRunSnapshot(run, snapshot)
        return { kind: 'error', snapshot, error: message }
      } finally {
        abortListener?.()
        watch?.listeners.delete(wake)
        if (activeMonitors.get(run.runId) === handle) {
          activeMonitors.delete(run.runId)
          run.monitoring = false
        }
        if (watch) await releaseWatch(watch)
      }
    })()

    return handle.promise
  }

  /**
   * The reason a failed prompt names. A host can reject with an error whose
   * message is empty, so a named error falls back to its name and anything
   * else to a fixed description rather than logging a bare colon.
   */
  function promptFailureText(error: unknown): string {
    if (error instanceof Error) {
      if (error.message) return error.message
      if (error.name && error.name !== 'Error') return error.name
      return 'the host refused the prompt'
    }
    return typeof error === 'string' && error ? error : 'the host refused the prompt'
  }

  /**
   * A notification prompt is best effort: a host that refuses it is reported
   * and its caller carries on, because a failed notice must not change what
   * the tracking state does next.
   */
  async function notifySession(sessionId: string, text: string): Promise<void> {
    try {
      await host.promptAsync(sessionId, text)
    } catch (error) {
      console.error(`[avenor] notification failed for session ${sessionId}:`, promptFailureText(error))
    }
  }

  async function monitorRun(run: TrackedRun): Promise<void> {
    const outcome = await observeTrackedRun(run)

    // While the child's parent route is live — the bridge's inbound consumer
    // drains the inbox the supervisor pushes lifecycle transitions onto — the
    // pushes are the notification and this monitor only tracks state. When
    // the channel is down, this monitor falls back to prompting the session
    // itself, exactly as it does for a route-less run. Whatever this monitor
    // reports, it leaves the mark the push dedupe reads, so a queued notice
    // for a transition the session was just told about is dropped.
    if (outcome.kind === 'error') {
      if (!pushChannelLive(run)) {
        await notifySession(
          run.orchestratorSessionId,
          `Monitoring of "${run.label}" (run_id: ${run.runId}) failed: ${outcome.error ?? 'unknown error'}. The run may still be active — use avenor_status to check.`,
        )
      }
      return
    }

    if (outcome.kind === 'waiting') {
      if (!outcome.notified && !pushChannelLive(run)) {
        const requestKey = outcome.snapshot.pending_permission?.request_id
        if (requestKey !== undefined) run.notifiedPermKey = requestKey
        await notifySession(run.orchestratorSessionId, buildWaitingText(run, outcome.snapshot))
      }
      return
    }

    if (outcome.kind === 'terminal') {
      if (pushChannelLive(run)) {
        // The push path owns the notification and the bookkeeping: it
        // renders the completion, retains it for the panel, and unregisters
        // the run when the notice is delivered.
        return
      }
      // Mark before rendering: the notify below awaits, and a queued notice
      // arriving inside that window must meet the tombstone already set.
      suppressLifecycle(run.runId, terminalStatus(outcome.snapshot), run.runtimeId)
      const inspection = await loadInspection(run)
      const snapshot = inspection?.snapshot ?? outcome.snapshot
      await notifySession(
        run.orchestratorSessionId,
        buildCompletionText(run, snapshot, inspection?.status, inspection?.final_output),
      )
      retainCompletedRun(run, terminalStatus(outcome.snapshot, inspection?.status), inspection?.final_output, outcome.snapshot)
      unregisterRun(run.runId)
      return
    }

    if (outcome.kind === 'aborted' || outcome.kind === 'shutdown') {
      unregisterRun(run.runId)
    }
  }

  async function stopTrackedRuns(predicate: (run: TrackedRun) => boolean): Promise<void> {
    const runs = [...trackedRuns.values()].filter(predicate)
    await Promise.all(runs.map(async (run) => {
      await stopMonitor(run.runId, 'shutdown')
      unregisterRun(run.runId)
    }))
  }

  // --- Conversation bindings, inbound delivery ---------------------------------

  const conversationBindings = new Map<string, ConversationBinding>()
  const bindInFlight = new Map<string, Promise<ConversationBinding>>()
  const inboundQueues = new Map<string, InboundQueue>()
  const sessionDirs = new Map<string, string>()
  const sessionStatuses = new Map<string, 'idle' | 'running'>()
  const lastActivity = new Map<string, string>()
  const activityChains = new Map<string, Promise<void>>()
  let disposed = false
  let bindEpoch = 0

  function checkBinding(epoch: number, lateSession?: string): void {
    if (!disposed && epoch === bindEpoch) return
    if (lateSession && !conversationBindings.has(lateSession) && !bindInFlight.has(lateSession)) {
      void bridge.sessionUnbind(lateSession).catch(() => {})
    }
    throw new Error('Conversation binding reset')
  }

  function inboundQueue(sessionId: string): InboundQueue {
    let queue = inboundQueues.get(sessionId)
    if (!queue) {
      queue = { active: true, tasks: [], draining: false }
      inboundQueues.set(sessionId, queue)
    }
    return queue
  }

  function enqueueInbound(sessionId: string, task: InboundTask): void {
    const queue = inboundQueue(sessionId)
    if (!queue.active) return
    queue.tasks.push(task)
    void drainInbound(sessionId, queue)
  }

  async function drainInbound(sessionId: string, queue: InboundQueue): Promise<void> {
    if (queue.draining) return
    queue.draining = true
    try {
      while (queue.active && queue.tasks.length > 0) {
        const task = queue.tasks.shift()!
        try {
          await task.deliver()
        } catch (error) {
          const reason = promptFailureText(error)
          console.error(`[avenor] inbound delivery failed for session ${sessionId}:`, reason)
          if (task.reportFailure) {
            queue.active = false
            queue.tasks.length = 0
            await bridge.inboundDeliveryFailed({
              session_id: sessionId,
              message_id: task.messageId,
              reason,
            }).catch(() => {})
          }
        }
      }
    } finally {
      queue.draining = false
      if (queue.active && queue.tasks.length > 0) void drainInbound(sessionId, queue)
    }
  }

  async function restoreInbound(sessionId: string): Promise<void> {
    const epoch = bindEpoch
    if (disposed) return
    const binding = conversationBindings.get(sessionId)
    if (!binding) return
    const queue = inboundQueue(sessionId)
    if (queue.active) return
    try {
      await ensureStarted()
      checkBinding(epoch)
      await bridge.sessionInbound(sessionId, true)
      checkBinding(epoch)
      queue.active = true
      return
    } catch (error) {
      console.error(`[avenor] inbound restart failed for session ${sessionId}:`, error instanceof Error ? error.message : error)
    }
    // A session the bridge no longer holds re-binds explicitly; a different
    // run is a new identity and drops the old turn and name records.
    try {
      await ensureStarted()
      checkBinding(epoch)
      const bound = await bridge.sessionBind({
        session_id: sessionId,
        ...(binding.dir ? { dir: binding.dir } : {}),
        start_inbound: true,
      })
      checkBinding(epoch, sessionId)
      if (bound.run_id !== binding.runId) {
        conversationTurns.delete(sessionId)
        publishedTitles.delete(sessionId)
        refusedTitles.delete(sessionId)
      }
      conversationBindings.set(sessionId, { ...binding, runId: bound.run_id, label: bound.label, supervisorSocket: bound.supervisor_socket })
      queue.active = true
      void publishCurrentTitle(sessionId)
    } catch (rebindError) {
      console.error(`[avenor] inbound rebind failed for session ${sessionId}:`, rebindError instanceof Error ? rebindError.message : rebindError)
    }
  }

  /** Publish the bound conversation's native activity when it changes. */
  function publishActivity(sessionId: string, status: 'idle' | 'running', dir?: string): void {
    if (typeof sessionId !== 'string' || !sessionId) return
    sessionStatuses.set(sessionId, status)
    if (dir !== undefined) sessionDirs.set(sessionId, dir)
    if (disposed || !conversationBindings.has(sessionId) || !isValidBrokerSessionId(sessionId)) return
    const resolvedDir = sessionDirs.get(sessionId)
    const key = resolvedDir ? `${status}\0${resolvedDir}` : status
    if (lastActivity.get(sessionId) === key) return
    lastActivity.set(sessionId, key)
    const previous = activityChains.get(sessionId) ?? Promise.resolve()
    const next = previous.then(async () => {
      if (disposed || !conversationBindings.has(sessionId)) return
      try {
        await ensureStarted()
        const result = await bridge.sessionActivity({
          session_id: sessionId,
          status,
          pending_permission: false,
          ...(resolvedDir ? { dir: resolvedDir } : {}),
        })
        if (!result.ok) throw new Error(result.error)
      } catch {
        if (lastActivity.get(sessionId) === key) lastActivity.delete(sessionId)
      }
    })
    activityChains.set(sessionId, next)
  }

  function bindingChanged(sessionId: string, previous: ConversationBinding | undefined, binding: ConversationBinding): void {
    if (previous && previous.runId !== binding.runId) {
      // A different run is a new identity: the old run's turn record and name
      // do not carry over, and the fresh run is named from scratch.
      conversationTurns.delete(sessionId)
      publishedTitles.delete(sessionId)
      refusedTitles.delete(sessionId)
      lastActivity.delete(sessionId)
    }
  }

  async function bindConversation(sessionId: string, opts: { dir?: string } = {}): Promise<ConversationBinding> {
    if (disposed) throw new Error('Avenor plugin unloaded')
    const epoch = bindEpoch
    const cached = conversationBindings.get(sessionId)
    if (cached) {
      if (opts.dir !== undefined) sessionDirs.set(sessionId, opts.dir)
      if (opts.dir === undefined || cached.dir === opts.dir) return cached
      const inflight = bindInFlight.get(sessionId)
      if (inflight) return inflight
      const previous = cached
      const promise = (async () => {
        await ensureStarted()
        checkBinding(epoch)
        const bound = await bridge.sessionBind({ session_id: sessionId, dir: opts.dir, start_inbound: true })
        checkBinding(epoch, sessionId)
        const updated: ConversationBinding = { ...previous, runId: bound.run_id, label: bound.label, dir: opts.dir, supervisorSocket: bound.supervisor_socket }
        bindingChanged(sessionId, previous, updated)
        conversationBindings.set(sessionId, updated)
        inboundQueue(sessionId).active = true
        publishActivity(sessionId, sessionStatuses.get(sessionId) ?? 'idle', opts.dir)
        void publishCurrentTitle(sessionId)
        return updated
      })()
      bindInFlight.set(sessionId, promise)
      try {
        return await promise
      } finally {
        if (bindInFlight.get(sessionId) === promise) bindInFlight.delete(sessionId)
      }
    }
    const inflight = bindInFlight.get(sessionId)
    if (inflight) return inflight
    const promise = (async () => {
      await ensureStarted()
      checkBinding(epoch)
      const bound = await bridge.sessionBind({
        session_id: sessionId,
        ...(opts.dir !== undefined ? { dir: opts.dir } : {}),
        start_inbound: true,
      })
      checkBinding(epoch, sessionId)
      const binding: ConversationBinding = {
        supervisorSocket: bound.supervisor_socket,
        sessionId,
        runId: bound.run_id,
        label: bound.label,
        ...(opts.dir !== undefined ? { dir: opts.dir } : {}),
      }
      bindingChanged(sessionId, undefined, binding)
      conversationBindings.set(sessionId, binding)
      inboundQueue(sessionId).active = true
      publishActivity(sessionId, sessionStatuses.get(sessionId) ?? 'idle', opts.dir)
      void publishCurrentTitle(sessionId)
      return binding
    })()
    bindInFlight.set(sessionId, promise)
    try {
      return await promise
    } finally {
      if (bindInFlight.get(sessionId) === promise) bindInFlight.delete(sessionId)
    }
  }

  function resetConversationBindings(): void {
    bindEpoch++
    for (const sessionId of new Set([...conversationBindings.keys(), ...bindInFlight.keys()])) {
      const queue = inboundQueue(sessionId)
      queue.active = false
      queue.tasks.length = 0
      if (conversationBindings.has(sessionId)) void bridge.sessionUnbind(sessionId).catch(() => {})
    }
    conversationBindings.clear()
    bindInFlight.clear()
    conversationTurns.clear()
    publishedTitles.clear()
    refusedTitles.clear()
    lastActivity.clear()
    activityChains.clear()
  }

  // --- Inbound notifications --------------------------------------------------

  function inboundAskContent(ask: BridgeInboundAskNotification['params']): string {
    let text = ask.message
    if (ask.expects_reply) {
      const quotedSender = JSON.stringify(ask.from_run_id)
      const quotedId = JSON.stringify(ask.message_id)
      if (ask.answerable) {
        text += `\n\nThis message is an ask from ${quotedSender}. To answer, call avenor_message with {"action": "reply", "reply_to": ${quotedId}, "message": "..."}. If avenor_message is not one of your tools, call call_cli with {"command": "avenor_message", "args": {"action": "reply", "reply_to": ${quotedId}, "message": "..."}}.`
      } else {
        text += `\n\nThis message is an ask from ${quotedSender}, but it cannot be answered here.`
      }
    }
    return text
  }

  function resolveTrackedRun(from: string): TrackedRun | undefined {
    const resolvedRunId = trackedRuns.has(from) ? from
      : sessionIdToRunId.get(from)
        ?? runtimeIdToRunId.get(from)
    return resolvedRunId ? trackedRuns.get(resolvedRunId) : undefined
  }

  function handleInboundAsk(params: BridgeInboundAskNotification['params']): void {
    const sessionId = params.session_id
    const from = params.from_run_id || 'unknown'
    const runInfo = resolveTrackedRun(params.from_run_id)
    const frame = formatAgentMessage(
      runInfo?.agent ?? 'agent',
      from,
      inboundAskContent(params),
      params.message_id,
    )
    enqueueInbound(sessionId, {
      messageId: params.message_id,
      reportFailure: true,
      deliver: () => host.promptAsync(sessionId, frame),
    })
  }

  function handleLifecycleNotice(params: BridgeLifecycleNoticeNotification['params']): void {
    const sessionId = params.session_id
    const notice: LifecycleNotice = {
      status: params.notice.status,
      childId: params.notice.child_id,
      body: params.notice.body,
    }
    const noticeText = params.raw_text ?? `[avenor lifecycle: ${notice.status}]`
    if (suppressedLifecycle.has(notice.childId)) {
      suppressedLifecycle.delete(notice.childId)
      return
    }
    const tracked = trackedRuns.get(notice.childId)
      ?? trackedRuns.get(runtimeIdToRunId.get(notice.childId) ?? '')
      ?? trackedRuns.get(sessionIdToRunId.get(notice.childId) ?? '')
    if (tracked) {
      enqueueInbound(sessionId, {
        messageId: params.message_id ?? '',
        reportFailure: false,
        deliver: async () => {
          try {
            await deliverLifecycleNotice(sessionId, tracked, notice)
          } catch (error) {
            console.error(`[avenor] lifecycle push for session ${sessionId} failed:`, error instanceof Error ? error.message : error)
          }
        },
      })
      return
    }
    const runInfo = resolveTrackedRun(notice.childId)
    const frame = formatAgentMessage(runInfo?.agent ?? 'agent', notice.childId, noticeText, params.message_id ?? '')
    enqueueInbound(sessionId, {
      messageId: params.message_id ?? '',
      reportFailure: true,
      deliver: () => host.promptAsync(sessionId, frame),
    })
  }

  function handleBridgeNotice(params: BridgeNoticeNotification['params']): void {
    console.error(`[avenor] bridge notice (${params.scope}/${params.code}): ${params.message}`)
  }

  function handleNotification(notification: BridgeNotification): void {
    switch (notification.method) {
      case 'run.snapshot':
        handleRunSnapshot(notification.params)
        return
      case 'run.closed':
        handleRunClosed(notification.params)
        return
      case 'inbound.ask':
        handleInboundAsk(notification.params)
        return
      case 'lifecycle.notice':
        handleLifecycleNotice(notification.params)
        return
      case 'bridge.notice':
        handleBridgeNotice(notification.params)
        return
    }
  }

  const unsubscribeNotifications = bridge.onNotification(handleNotification)

  // --- Lifecycle notice delivery ----------------------------------------------

  /**
   * Terminal statuses a path that is not the push channel already reported to
   * its session, keyed by the run's id and its runtime id. The broker stamps
   * a lifecycle notice with the child's runtime id, while the reporting path
   * knows the run id, so both must key the dedupe.
   */
  const suppressedLifecycle = new Map<string, string>()
  const MAX_SUPPRESSED_LIFECYCLE = 128

  function suppressLifecycle(runId: string, status: string, runtimeId?: string): void {
    const keys = runtimeId !== undefined ? [runId, runtimeId] : [runId]
    for (const key of keys) {
      suppressedLifecycle.set(key, status)
      if (suppressedLifecycle.size > MAX_SUPPRESSED_LIFECYCLE) {
        suppressedLifecycle.delete(suppressedLifecycle.keys().next().value!)
      }
    }
  }

  function pushChannelLive(run: TrackedRun): boolean {
    if (run.parentRoute !== true) return false
    const binding = conversationBindings.get(run.orchestratorSessionId)
    if (!binding) return false
    return inboundQueue(run.orchestratorSessionId).active
  }

  async function deliverLifecycleNotice(sessionId: string, run: TrackedRun, notice: LifecycleNotice): Promise<void> {
    if (run.blocking) return
    if (notice.status === 'waiting (pending_permission)') {
      const inspection = await loadInspection(run)
      const snapshot = inspection?.snapshot ?? run.lastSnapshot
      if (!snapshot) return
      // Corroborate: the claimed waiting state must be real. The run may have
      // answered the permission — or ended entirely — before its queued
      // notice was delivered.
      if (snapshot.ended || !snapshot.pending_permission) return
      const requestKey = snapshot.pending_permission.request_id
      if (requestKey !== undefined && requestKey === run.notifiedPermKey) return
      if (requestKey !== undefined) run.notifiedPermKey = requestKey
      await notifySession(sessionId, buildWaitingText(run, snapshot))
      return
    }
    const inspection = await loadInspection(run)
    const snapshot = inspection?.snapshot ?? run.lastSnapshot
    if (!snapshot) {
      // The inspection failed and the monitor left no snapshot: render the
      // completion from the status the notice itself carries instead.
      const fallback = emptySnapshot({ run_id: run.runId, run_label: run.label })
      fallback.phase = notice.status
      await notifySession(sessionId, buildCompletionText(
        run,
        fallback,
        { status: notice.status, run_id: run.runId } as StatusResult,
        undefined,
        notice.status === 'done' ? notice.body : undefined,
      ))
      await stopMonitor(run.runId, 'shutdown')
      unregisterRun(run.runId)
      return
    }
    // Corroborate the terminal claim against the fetched state: a notice
    // claiming done for a run that is still going is dropped.
    if (!snapshot.ended && !(inspection?.status && isTerminalStatus(inspection.status.status))) return
    await notifySession(sessionId, buildCompletionText(
      run,
      snapshot,
      inspection?.status,
      inspection?.final_output,
      notice.status === 'done' ? notice.body : undefined,
    ))
    retainCompletedRun(run, terminalStatus(snapshot, inspection?.status), inspection?.final_output, snapshot)
    await stopMonitor(run.runId, 'shutdown')
    unregisterRun(run.runId)
  }

  // --- Resumed runs and the conversation turn producer ------------------------

  async function trackResumed(sessionId: string, supervisorId: string | undefined, result: GoMessageResult): Promise<void> {
    const runId = result.run_id ?? ''
    if (!runId) return
    const run: TrackedRun = {
      runId,
      orchestratorSessionId: sessionId,
      label: result.label ?? runId,
      ...(supervisorId ? { supervisorId } : {}),
      monitoring: false,
    }
    trackedRuns.set(run.runId, run)
    await primeTrackedRun(run)
    void monitorRun(run).catch(console.error)
  }

  type TurnState = {
    sequence: number
    chain: Promise<void>
    publishedTurn?: { created: number; id: string }
  }
  const conversationTurns = new Map<string, TurnState>()

  function turnState(sessionId: string): TurnState {
    let state = conversationTurns.get(sessionId)
    if (!state) {
      state = { sequence: 0, chain: Promise.resolve() }
      conversationTurns.set(sessionId, state)
    }
    return state
  }

  function isNewerTurn(published: { created: number; id: string }, created: number, id: string): boolean {
    if (created !== published.created) return created > published.created
    return id > published.id
  }

  /** The raw stop reason one settled OpenCode assistant message reports. */
  function stopReasonOf(info: Record<string, unknown>): string {
    const error = info.error
    if (error !== null && typeof error === 'object') {
      const name = (error as Record<string, unknown>).name
      if (name === 'MessageAbortedError') return 'aborted'
      if (name === 'MessageOutputLengthError') return 'length'
      return 'error'
    }
    const finish = typeof info.finish === 'string' ? info.finish.trim() : ''
    return finish === '' ? 'end_turn' : finish
  }

  /**
   * Translate the ai-sdk finish spellings onto the words the shared normaliser
   * knows.
   */
  function normalizeFinish(stopReason: string): string {
    switch (stopReason) {
      case 'tool-calls':
      case 'tool_calls':
      case 'toolUse':
        return 'tool_use'
      case 'end-turn':
        return 'end_of_turn'
      default:
        return stopReason
    }
  }

  async function settledTurnText(sessionId: string, messageId: string): Promise<string[]> {
    const message = await host.getMessage(sessionId, messageId)
    const raw = message?.parts ?? message?.content
    return extractTextParts(raw)
  }

  async function publishHostTurn(info: Record<string, unknown>, settledText?: string[]): Promise<void> {
    if (info.role !== 'assistant') return
    // A compaction summary is an assistant message on the same session that
    // also completes; it is the context OpenCode folded away, not an answer.
    if (info.summary === true) return
    const time = info.time as Record<string, unknown> | undefined
    if (typeof time?.completed !== 'number') return
    const sessionId = typeof info.sessionID === 'string' ? info.sessionID : ''
    if (sessionId === '') return
    const created = typeof time.created === 'number' ? time.created : 0
    const messageId = typeof info.id === 'string' ? info.id : ''
    if (messageId === '') return
    const binding = conversationBindings.get(sessionId)
    // A turn before the session's bind lands is skipped quietly: the idle
    // that follows binds the session, and later turns publish.
    if (!binding) return
    const state = turnState(sessionId)
    const publish = state.chain.then(() =>
      publishTurn(binding, state, info, created, messageId, settledText))
    // A failed publish must not stop every later one, so the chain keeps a
    // resolved tail while the caller still sees the rejection.
    state.chain = publish.catch(() => {})
    await publish
  }

  async function publishTurn(
    binding: ConversationBinding,
    state: TurnState,
    info: Record<string, unknown>,
    created: number,
    messageId: string,
    settledText?: string[],
  ): Promise<void> {
    if (state.publishedTurn && !isNewerTurn(state.publishedTurn, created, messageId)) return
    try {
      const content = settledText ?? await settledTurnText(binding.sessionId, messageId)
      const turn = extractTurnText([
        { content, stopReason: normalizeTurnStopReason(normalizeFinish(stopReasonOf(info))) },
      ])
      const bounded = boundFinalOutput(turn.text)
      const sequence = ++state.sequence
      await ensureStarted()
      const result = await bridge.sessionLastTurn({
        session_id: binding.sessionId,
        sequence,
        final_output: bounded,
        stop_reason: turn.stopReason,
        truncated: turn.text.length > bounded.length,
      })
      if (!result.ok) throw new Error(result.error)
      // Claimed only once the broker accepted the turn, so a transient failure
      // leaves it unclaimed and the next event for it is retried.
      state.publishedTurn = { created, id: messageId }
    } catch (error) {
      console.error('[avenor] last turn publish failed:', error instanceof Error ? error.message : error)
    }
  }

  // --- Session events and titles ---------------------------------------------

  const onSessionStatus = (payload: unknown): void => {
    const { sessionID, status } = (payload ?? {}) as { sessionID?: unknown; status?: { type?: unknown } }
    if (typeof sessionID !== 'string' || !sessionID) return
    if (status?.type === 'busy' || status?.type === 'retry') publishActivity(sessionID, 'running')
    else if (status?.type === 'idle') publishActivity(sessionID, 'idle')
  }

  const onSessionIdle = async (sessionID: string): Promise<void> => {
    publishActivity(sessionID, 'idle')
    if (conversationBindings.has(sessionID)) {
      await restoreInbound(sessionID)
    }

    for (const run of trackedRuns.values()) {
      if (run.orchestratorSessionId === sessionID && !run.monitoring) {
        void monitorRun(run).catch(console.error)
      }
    }
  }

  const onMessageUpdated = async (info: Record<string, unknown>): Promise<void> => {
    await publishHostTurn(info)
  }

  const onPermissionAsk = async (permission: PermissionAsk): Promise<void> => {
    const sessionID = permission.sessionID ?? ''
    const runId = sessionIdToRunId.get(sessionID)
    if (!runId) return

    const run = trackedRuns.get(runId)
    if (!run) return

    const patternStr = permission.pattern
      ? [permission.pattern].flat().join(', ')
      : undefined

    const lines = [
      `Sub-agent "${run.label}" is requesting permission for \`${permission.type}\`.`,
      ...(patternStr ? [`Pattern: \`${patternStr}\``] : []),
      '',
      'To answer: call `avenor_answer_permission` with:',
      `  run_id: "${runId}"`,
      ...(permission.id ? [`  request_id: "${permission.id}"`] : []),
      '  option_id: "allow_once" | "allow_always" | "deny"',
    ]

    await primeTrackedRun(run, { captureLatestSeq: true })
    await stopMonitor(run.runId, 'permission-routed')
    await notifySession(run.orchestratorSessionId, lines.join('\n'))
  }

  const onChatMessage = (message: { parts?: Array<{ type?: string; text?: string }> } | undefined): void => {
    if (!message?.parts) return
    for (const part of message.parts) {
      if (part?.type === 'text' && typeof part?.text === 'string' && part.text.includes('<channel ')) {
        part.text = formatChannelBlocks(part.text)
      }
    }
  }

  const onTextComplete = (output: { text: string }): void => {
    if (typeof output.text !== 'string' || !output.text.includes('<channel ')) return
    try {
      output.text = formatChannelBlocks(output.text)
    } catch {
      // Leave text as-is if formatting fails
    }
  }

  // The harness owns the session's user-defined name, and the broker lets it
  // outrank any name the model set for itself. A native rename publishes the
  // human title as the bound conversation run's harness name; an unchanged
  // title is not republished and a refused name is retried only on a new title.
  let titlePublishChain: Promise<void> = Promise.resolve()
  const publishedTitles = new Map<string, { name: string | undefined }>()
  const refusedTitles = new Map<string, { name: string | undefined }>()
  // The latest native title each session has carried, remembered before a
  // first bind so a conversation that names itself before any messaging call
  // still publishes that name when it binds.
  const sessionTitles = new Map<string, string>()
  // Bumped by every native rename event. A background title read that started
  // under an older version answers with a name the human has already replaced,
  // so its answer is dropped instead of published over the newer one.
  const titleVersions = new Map<string, number>()

  function titleVersion(sessionId: string): number {
    return titleVersions.get(sessionId) ?? 0
  }

  function publishSessionTitle(sessionId: string, title: string | undefined): Promise<void> {
    if (typeof title === 'string') sessionTitles.set(sessionId, title)
    // A rename never binds a session: a conversation that has not opted into
    // messaging gains no identity here, and its title waits for a bind.
    if (!conversationBindings.has(sessionId)) return titlePublishChain
    const published = publishedTitles.get(sessionId)
    if (published && published.name === title) return titlePublishChain
    const refused = refusedTitles.get(sessionId)
    if (refused && refused.name === title) return titlePublishChain
    // Record the attempt before it lands so a second event for the same title
    // while the first is in flight does not publish twice.
    const attempt: { name: string | undefined } = { name: title }
    publishedTitles.set(sessionId, attempt)
    titlePublishChain = titlePublishChain.then(async () => {
      try {
        if (!conversationBindings.has(sessionId)) return
        await ensureStarted()
        const result = await bridge.sessionHarnessName({ session_id: sessionId, title: title ?? '' })
        if (result.refused) {
          refusedTitles.set(sessionId, { name: title })
          console.error('[avenor] session_name_set refused:', result.message ?? 'the broker refused the session title')
          return
        }
        if (!result.ok) throw new Error(result.error)
        refusedTitles.delete(sessionId)
      } catch (error) {
        // A later publish may already hold a newer record; only forget this
        // attempt's own record so the newer title is not published twice.
        if (publishedTitles.get(sessionId) === attempt) publishedTitles.delete(sessionId)
        console.error('[avenor] session_name_set failed:', error instanceof Error ? error.message : error)
      }
    })
    return titlePublishChain
  }

  /** Read the session's current native title and publish it if it changed. */
  function publishCurrentTitle(sessionId: string): Promise<void> {
    const remembered = sessionTitles.get(sessionId)
    const readTitle = host.getSessionTitle
    if (!readTitle) {
      if (typeof remembered === 'string') return publishSessionTitle(sessionId, remembered)
      return Promise.resolve()
    }
    // The read is asynchronous while renames keep arriving, and a rename that
    // lands first is strictly newer than an answer this read already owed: the
    // version it started under is the gate that keeps the human's name.
    const version = titleVersion(sessionId)
    return readTitle(sessionId)
      .then(title => {
        if (titleVersion(sessionId) !== version) return
        const name = typeof title === 'string' ? title : remembered
        if (typeof name === 'string') return publishSessionTitle(sessionId, name)
      })
      .catch(error => {
        console.error('[avenor] session title read failed:', error instanceof Error ? error.message : error)
      })
  }

  const onSessionRenamed = async (sessionID: string, title: string | undefined): Promise<void> => {
    // Every rename event outranks any title read already in flight.
    titleVersions.set(sessionID, titleVersion(sessionID) + 1)
    await publishSessionTitle(sessionID, title)
  }

  /**
   * Bind a conversation the moment the host shows it. Binding gives the bound
   * run its default name via the bridge, starts its inbox, and publishes its
   * native title when known. A native title outranks the derived label.
   */
  const onSessionAppeared = async (sessionID: string, directory?: string, executing = false): Promise<void> => {
    if (directory !== undefined) sessionDirs.set(sessionID, directory)
    if (executing) sessionStatuses.set(sessionID, 'running')
    if (disposed) return
    try {
      await bindConversation(sessionID, directory !== undefined ? { dir: directory } : {})
    } catch (error) {
      console.error(`[avenor] conversation bind failed for session ${sessionID}:`, error instanceof Error ? error.message : error)
      return
    }
    publishActivity(sessionID, executing ? 'running' : sessionStatuses.get(sessionID) ?? 'idle', directory)
  }

  /**
   * The V2 step event carries only the session and message IDs, so the settled
   * assistant message is read here and projected onto the same info shape the
   * V1 message.updated event carried.
   */
  const onStepEnded = async (sessionID: string, messageId: string): Promise<void> => {
    const message = await host.getMessage(sessionID, messageId).catch(() => undefined)
    const settled = stepEndedInfo(message, sessionID, messageId)
    if (!settled) return
    await publishHostTurn(settled.info, settled.settledText)
  }

  const hooks: Hooks = {
    event: async ({ event: busEvent }) => {
      // The bus event's type union predates session.renamed on some host
      // builds, so the event is read through the shape every generation shares.
      const event = busEvent as unknown as { type: string; properties?: unknown; data?: unknown }
      if (event.type === 'session.status') return onSessionStatus(event.properties ?? event.data)
      // A native rename reaches this hook as session.updated with the session
      // record's current title on the installed V1 SDK; some host generations
      // emit the narrower session.renamed instead, and both carry the same
      // fact, so both are handled and the dedup makes double delivery harmless.
      if (event.type === 'session.updated') {
        const info = (event.properties as { info?: { id?: unknown; title?: unknown } } | undefined)?.info
        if (info && typeof info.id === 'string' && typeof info.title === 'string') {
          await onSessionRenamed(info.id, info.title)
        }
        return
      }
      if (event.type === 'session.renamed') {
        const payload = ((event.properties ?? event.data) ?? {}) as { sessionID?: unknown; title?: unknown }
        const sessionID = typeof payload.sessionID === 'string' ? payload.sessionID : ''
        // A rename event always carries the title; a payload without one is
        // incomplete and never treated as a clear.
        if (sessionID && typeof payload.title === 'string') {
          await onSessionRenamed(sessionID, payload.title)
        }
        return
      }
      // OpenCode's per-message completion event is this surface's turn_end.
      if (event.type === 'message.updated') {
        const info = (event.properties as { info?: unknown } | undefined)?.info
        if (info !== null && typeof info === 'object') {
          await onMessageUpdated(info as Record<string, unknown>)
        }
        return
      }
      if (event.type !== 'session.idle') return
      const { sessionID } = (
        event as { type: 'session.idle'; properties: { sessionID: string } }
      ).properties

      // The V1 generation has no created event, so the turn's end is where a
      // session first appears: it binds here through the same handler. The
      // event carries no directory, so nothing is derived here — a native
      // title still publishes at bind.
      await onSessionAppeared(sessionID)
      await onSessionIdle(sessionID)
    },

    'permission.ask': async (permission, _output) => {
      await onPermissionAsk(permission)
    },

    'chat.message': async (message: any, _output: any) => {
      const sessionID = message?.sessionID ?? message?.info?.sessionID
      if (typeof sessionID === 'string' && sessionID) publishActivity(sessionID, 'running')
      onChatMessage(message)
    },

    'experimental.text.complete': async (
      _input: { sessionID: string; messageID: string; partID: string },
      output: { text: string },
    ) => {
      onTextComplete(output)
    },

    tool: {
      avenor_spawn: tool({
        description:
          `Dispatch an agent run via avenor. Identity comes from one of two modes. In direct mode pass any of agent, model, and backend, and omitted values use runtime defaults. In roster mode pass roster_file with roster_entry, which names all three and rejects them as arguments. Optional thinking accepts ${[...THINKING_LEVELS].slice(0, -1).join(', ')}, or ${THINKING_LEVELS[THINKING_LEVELS.length - 1]}; unsupported backends reject explicit values. Returns at once; the run's lifecycle transitions (a pending permission, done, failed) are pushed into this session's inbox automatically — answer a permission push with avenor_answer_permission and follow a done push with avenor_result for the full output. Set wait=true to block until the run settles or asks for a permission.`,
        args: {
          agent: tool.schema.string().optional().describe(spawnFieldDescription('agent')),
          prompt: tool.schema.string().optional().describe(spawnFieldDescription('prompt')),
          prompt_file: tool.schema.string().optional().describe(spawnFieldDescription('prompt_file')),
          dir: tool.schema.string().min(1).optional().describe(spawnFieldDescription('dir')),
          label: tool.schema.string().optional().describe(spawnFieldDescription('label')),
          timeout: tool.schema.string().optional().describe(spawnFieldDescription('timeout')),
          model: tool.schema.string().optional().describe(spawnFieldDescription('model')),
          thinking: tool.schema.enum([...THINKING_LEVELS]).optional().describe(spawnFieldDescription('thinking')),
          backend: tool.schema.enum(spawnFieldEnum('backend') as [string, ...string[]]).optional().describe(spawnFieldDescription('backend')),
          roster_file: tool.schema.string().optional().describe(spawnFieldDescription('roster_file')),
          roster_entry: tool.schema.string().optional().describe(spawnFieldDescription('roster_entry')),
          server_url: tool.schema.string().optional().describe(spawnFieldDescription('server_url')),
          supervisor_id: tool.schema.string().optional().describe(spawnFieldDescription('supervisor_id')),
          wait: tool.schema.boolean().optional().describe(spawnFieldDescription('wait')),
        },
        async execute(args, context: ToolContext) {
          validateSpawnSelection({
            agent: args.agent,
            model: args.model,
            backend: args.backend,
            roster_file: args.roster_file,
            roster_entry: args.roster_entry,
          })

          let binding: ConversationBinding | undefined
          let parentWarning: string | undefined
          try {
            binding = await bindConversation(
              context.sessionID,
              context.directory ? { dir: context.directory } : {},
            )
          } catch (error) {
            parentWarning = `Lifecycle pushes are unavailable for this run: the session's broker binding failed (${error instanceof Error ? error.message : String(error)}). Supervise it with avenor_result or avenor_status.`
            console.error('[avenor] conversation bind failed; messaging unavailable for this session:', error instanceof Error ? error.message : error)
          }

          const spawnArgs: Record<string, unknown> = {
            ...(args.agent !== undefined ? { agent: args.agent } : {}),
            ...(args.prompt !== undefined ? { prompt: args.prompt } : {}),
            ...(args.prompt_file !== undefined ? { prompt_file: args.prompt_file } : {}),
            ...(args.label !== undefined ? { label: args.label } : {}),
            dir: args.dir ?? context.directory,
            ...(args.timeout !== undefined ? { timeout: args.timeout } : {}),
            ...(args.model !== undefined ? { model: args.model } : {}),
            ...(args.thinking !== undefined ? { thinking: args.thinking } : {}),
            ...(args.backend !== undefined ? { backend: args.backend } : {}),
            ...(args.roster_file !== undefined ? { roster_file: args.roster_file } : {}),
            ...(args.roster_entry !== undefined ? { roster_entry: args.roster_entry } : {}),
            ...(args.server_url !== undefined ? { server_url: args.server_url } : {}),
            ...(args.supervisor_id !== undefined ? { supervisor_id: args.supervisor_id } : {}),
            ...(binding ? { messaging: true } : {}),
          }
          const response = await callBridgeTool('spawn', spawnArgs, {
            ...(binding ? { sessionId: context.sessionID } : {}),
            signal: context.abort,
          })
          const result = (response.structured ?? {}) as GoSpawnResult
          if (!result.run_id) {
            throw new ToolError('invalid_response', response.text || 'spawn returned no run id')
          }
          if (!parentWarning && typeof result.parent_warning === 'string' && result.parent_warning) {
            parentWarning = result.parent_warning
          }

          const run: TrackedRun = {
            runId: result.run_id,
            runtimeId: result.runtime_id,
            agent: args.agent,
            model: args.model,
            backend: args.backend,
            rosterFile: args.roster_file,
            rosterEntry: args.roster_entry,
            orchestratorSessionId: context.sessionID,
            label: result.label,
            supervisorId: result.supervisor_id || args.supervisor_id,
            monitoring: false,
            parentRoute: Boolean(result.parent_route) && !parentWarning,
          }
          trackedRuns.set(result.run_id, run)
          registerSessionId(undefined, result.runtime_id, result.run_id)
          await primeTrackedRun(run)

          if (!args.wait) {
            void monitorRun(run).catch(console.error)
            const dispatch = `Dispatched "${result.label}" (run_id: ${result.run_id}). Its lifecycle transitions are delivered to this session automatically; when a push reports a pending permission, answer it with avenor_answer_permission, and after a done push call avenor_result for the full output.`
            return {
              title: `${result.label} — dispatched`,
              output: parentWarning !== undefined ? `${dispatch}\n\n${parentWarning}` : dispatch,
              metadata: {
                ...hostIdentityMetadata(run),
                ...(parentWarning !== undefined ? { parent_warning: parentWarning } : {}),
              },
            }
          }

          context.metadata({ title: `Starting ${result.label}…` })

          // The blocking claim tells the push path that this call renders the
          // run's transitions itself: a lifecycle notice arriving mid-wait is
          // deferred to it instead of prompting the session twice.
          run.blocking = true
          let outcome: Awaited<ReturnType<typeof observeTrackedRun>>
          try {
            outcome = await observeTrackedRun(run, {
              abort: context.abort,
              onSnapshot: (snapshot) => {
                context.metadata({
                  title: snapshot.pending_permission ? `[blocked] ${result.label}` : result.label,
                  metadata: buildSnapshotMetadata(snapshot, run),
                })
              },
            })
          } finally {
            run.blocking = false
          }

          // The blocking path reports the transition itself, so it leaves the
          // mark the push dedupe reads.
          if (outcome.kind === 'waiting' && outcome.snapshot.pending_permission?.request_id !== undefined) {
            run.notifiedPermKey = outcome.snapshot.pending_permission.request_id
          }
          if (outcome.kind === 'terminal') {
            suppressLifecycle(result.run_id, terminalStatus(outcome.snapshot), result.runtime_id)
          }

          if (outcome.kind === 'terminal') {
            const inspection = await loadInspection(run)
            const snapshot = inspection?.snapshot ?? outcome.snapshot
            retainCompletedRun(run, terminalStatus(outcome.snapshot, inspection?.status), inspection?.final_output, outcome.snapshot)
            unregisterRun(result.run_id)
            return {
              title: `${result.label} — ${terminalStatus(snapshot, inspection?.status)}`,
              output: buildCompletionText(run, snapshot, inspection?.status, inspection?.final_output),
              metadata: {
                run_id: result.run_id,
                session_id: inspection?.status.session_id ?? snapshot.identity.session_id,
                final_output: clipTail(inspection?.final_output ?? snapshot.final_output, FINAL_OUTPUT_CHARS),
                ...buildSnapshotMetadata(snapshot, run, inspection?.status),
                ...(parentWarning !== undefined ? { parent_warning: parentWarning } : {}),
              },
            }
          }

          if (outcome.kind === 'waiting') {
            const inspection = await loadInspection(run)
            const snapshot = inspection?.snapshot ?? outcome.snapshot
            return {
              title: `${result.label} — waiting`,
              output: buildWaitingText(run, snapshot),
              metadata: {
                run_id: result.run_id,
                session_id: inspection?.status.session_id ?? snapshot.identity.session_id,
                ...buildSnapshotMetadata(snapshot, run, inspection?.status),
              },
            }
          }

          if (outcome.kind === 'error') {
            return {
              title: `${result.label} — monitoring error`,
              output: `Monitoring failed: ${outcome.error ?? 'unknown error'}. The run may still be active — use avenor_status to check.`,
              metadata: { run_id: result.run_id, ...hostIdentityMetadata(run) },
            }
          }

          unregisterRun(result.run_id)
          return {
            title: `${result.label} — aborted`,
            output: `Monitoring of "${result.label}" (run_id: ${result.run_id}) was interrupted. The run may still be active — use avenor_status to check.`,
            metadata: { run_id: result.run_id, ...hostIdentityMetadata(run) },
          }
        },
      }),

      avenor_status: tool({
        description: 'Get lifecycle status of a run or all runs. Use view="lifecycle" for compact polling; full is the compatibility default. A broker peer with no runtime answers with its identity and broker status only. A label shared by several peers answers with the matching run ids.',
        args: {
          run_id: tool.schema.string().optional().describe('Specific run ID to query'),
          view: tool.schema.enum(['lifecycle', 'full']).optional().describe('Response detail (default full for compatibility)'),
          supervisor_id: tool.schema.string().optional().describe('Reuse an existing supervisor by socket path'),
        },
        async execute(args, context) {
          const result = await callBridgeTool('status', {
            run_id: args.run_id,
            view: args.view,
            supervisor_id: args.supervisor_id,
          }, { signal: context.abort })
          return formatStatusOutput(args, (result.structured ?? {}) as StatusResult)
        },
      }),

      avenor_result: tool({
        description: 'Wait for a run to finish and return its complete final output without transcript or event details.',
        args: {
          run_id: tool.schema.string().describe('Run ID to await'),
          wait: tool.schema.boolean().optional().describe('Wait for a terminal result (default true)'),
          timeout: tool.schema.string().optional().describe('Maximum time to wait (e.g. 30s, 5m)'),
          supervisor_id: tool.schema.string().optional().describe('Reuse an existing supervisor by socket path'),
        },
        async execute(args, context) {
          const run = trackedRuns.get(args.run_id)
          if (run) await stopMonitor(run.runId, 'result')

          // The blocking claim covers the wait: a lifecycle notice arriving
          // while this call renders the transition itself is deferred.
          if (run) run.blocking = true
          try {
            const response = await callBridgeTool('result', {
              run_id: args.run_id,
              wait: args.wait,
              timeout: args.timeout,
              supervisor_id: args.supervisor_id,
            }, { signal: context.abort })
            const result = (response.structured ?? {}) as ResultResult
            if (result.ready) {
              if (run && options.retainPanelHistory && trackedRuns.get(run.runId) === run) {
                const inspection = run.lastSnapshot?.ended ? undefined : await loadInspection(run)
                retainCompletedRun(run, result.status, result.output, inspection?.snapshot)
              }
              // The result reported the terminal transition itself, so a queued
              // done push for a route-live run is dropped rather than showing
              // up as a raw frame after the run left tracking.
              if (run) suppressLifecycle(args.run_id, result.status, run.runtimeId)
              unregisterRun(args.run_id)
            } else if (run) {
              void monitorRun(run).catch(console.error)
            }
            return formatResultOutput(args, result)
          } catch (error) {
            if (run) void monitorRun(run).catch(console.error)
            throw error
          } finally {
            if (run) run.blocking = false
          }
        },
      }),

      avenor_answer_permission: tool({
        description:
          'Answer a pending permission request for a sub-agent. Pass option_id from avenor_status pending_permission.options, or use "allow_once", "allow_always", "deny".',
        args: {
          run_id: tool.schema.string().describe('Run ID with the pending permission'),
          option_id: tool.schema.string().describe('allow_once | allow_always | deny, or option_id from pending_permission.options'),
          request_id: tool.schema.string().optional().describe('Permission request ID (auto-discovered if omitted)'),
          supervisor_id: tool.schema.string().optional().describe('Reuse an existing supervisor by socket path'),
          message: tool.schema.string().optional().describe('Optional write-in response text. Required only when the selected option declares requiresMessage: true.'),
        },
        async execute(args, context) {
          const response = await callBridgeTool('answer_permission', {
            run_id: args.run_id,
            option_id: args.option_id,
            request_id: args.request_id,
            supervisor_id: args.supervisor_id,
            message: args.message,
          }, { signal: context.abort })
          return formatAnswerPermissionOutput(args, (response.structured ?? { ok: false }) as { ok: boolean })
        },
      }),

      avenor_message: tool({
        description:
          'Tell, ask, reply to, resume or withdraw a message between agent runs, or deliver a control reply. Every action is explicit and the result states whether a failed ask can still be withdrawn. `reply` answers an inbound message: an ask this surface received is answered through its claim, and a tell is routed back to its sender by the broker. A message id with no route reports edge-absent.',
        args: {
          action: tool.schema.enum(['tell', 'ask', 'reply', 'resume', 'withdraw', 'control_reply']).describe('tell | ask | reply | resume | withdraw | control_reply'),
          node: tool.schema.string().optional().describe('Narrow the target by node name (tell/ask/resume)'),
          target: tool.schema.string().optional().describe('Run id, peer label, or "self" for tell/ask/resume. For tell/ask only, "parent" addresses the immediate spawn parent without node. For control_reply, use the opaque control message id.'),
          message: tool.schema.string().optional().describe('Message text for tell/ask/reply/resume'),
          reply_to: tool.schema.string().optional().describe('Inbound ask id being answered (reply)'),
          message_id: tool.schema.string().optional().describe('Ask id being withdrawn (withdraw)'),
          return_if_busy: tool.schema.boolean().optional().describe('Ask only: return early for a running target if your inbox is active'),
          timeout_ms: tool.schema.number().int().optional().describe('Bound on the ask wait in milliseconds'),
          label: tool.schema.string().optional().describe('Override label for the resumed run (resume)'),
          idempotency_key: tool.schema.string().optional().describe('Forwarded verbatim to the resume authority (resume)'),
          payload: tool.schema.unknown().optional().describe('Control reply body (control_reply)'),
        },
        async execute(args, context) {
          const action = (args as { action?: unknown }).action
          let response: BridgeToolCallResult
          if (action === 'resume') {
            // Resume keeps the owner authority; the bridge routes it through
            // the supervisor for this surface rather than the bound peer.
            response = await callBridgeTool('message', args, { signal: context.abort })
          } else {
            try {
              await bindConversation(context.sessionID, context.directory ? { dir: context.directory } : {})
            } catch (error) {
              const message = error instanceof Error ? error.message : String(error)
              throw new ToolError('refused', `the conversation's broker binding is unavailable: ${message}`)
            }
            response = await callBridgeTool('message', args, {
              sessionId: context.sessionID,
              signal: context.abort,
            })
          }
          const structured = { ...((response.structured ?? {}) as GoMessageResult) }
          if (!structured.text && response.text) structured.text = response.text
          if (action === 'resume' && structured.outcome === 'resumed' && structured.run_id) {
            void trackResumed(context.sessionID, undefined, structured)
          }
          return formatMessageOutput(args, structured)
        },
      }),

      avenor_group: tool({
        description: 'List, join, leave, post to, read, update or close a group as the bound peer.',
        args: {
          action: tool.schema.enum(['list', 'join', 'leave', 'post', 'read', 'update', 'close']).optional(),
          scope: tool.schema.enum(['hub', 'local', 'all']).optional().describe('Use all only for list.'),
          group: tool.schema.string().optional(),
          include_closed: tool.schema.boolean().optional(),
          cursor: tool.schema.string().optional(),
          limit: tool.schema.number().int().min(1).max(100).optional(),
          after_seq: tool.schema.number().int().min(0).optional(),
          before_seq: tool.schema.number().int().min(0).optional(),
          from: tool.schema.string().optional(),
          query: tool.schema.string().optional(),
          tail: tool.schema.boolean().optional(),
          omit_posts: tool.schema.boolean().optional(),
          role: tool.schema.string().optional(),
          summary: tool.schema.string().optional(),
          expected_version: tool.schema.number().int().min(0).optional(),
          message: tool.schema.string().optional(),
          notify: tool.schema.array(tool.schema.string()).max(32).optional(),
          notify_members: tool.schema.boolean().optional(),
          node: tool.schema.string().optional(),
          reason: tool.schema.string().optional(),
        },
        async execute(args, context) {
          try {
            await bindConversation(context.sessionID, context.directory ? { dir: context.directory } : {})
          } catch (error) {
            const message = error instanceof Error ? error.message : String(error)
            throw new ToolError('refused', `the conversation's broker binding is unavailable: ${message}`)
          }
          const response = await callBridgeTool('group', args, {
            sessionId: context.sessionID,
            signal: context.abort,
          })
          const structured = (response.structured ?? {}) as Partial<GroupResult>
          const action = structured.action ?? (args.action as GroupResult['action']) ?? 'list'
          const result: GroupResult = {
            ...(structured as GroupResult),
            action,
            outcome: structured.outcome ?? 'ok',
          }
          const formatted = formatGroupOutput(result, response.text)
          return {
            title: formatted.title,
            output: response.text || formatted.output,
            metadata: response.structured && typeof response.structured === 'object'
              ? response.structured as Record<string, unknown>
              : formatted.metadata,
          }
        },
      }),

      avenor_peers: tool({
        description:
          "List the visible agent sessions, rename a run, read a run's last agent message, publish this session's working-on blurb, or search peers by keyword. `last` returns the target's final text with its stop reason, or an empty result when the target has no completed turn yet.",
        args: {
          action: tool.schema.enum(['list', 'rename', 'last', 'update', 'search']).optional().describe('list (the default) | rename | last | update | search'),
          name: tool.schema.string().optional().describe('New display name (rename)'),
          session_id: tool.schema.string().optional().describe('Run to rename; omitted renames the caller (rename)'),
          target: tool.schema.string().optional().describe('Peer to read: a run id, a label, or "self" (last)'),
          working_on: tool.schema.string().optional().describe('What this session is working on, up to 512 characters; omitted or empty clears the blurb (update)'),
          query: tool.schema.string().optional().describe("Keyword matched against each peer's label and working-on blurb (search)"),
          repo: tool.schema.string().optional().describe("Repo filter matched against each peer's working directory (search)"),
          node: tool.schema.string().optional().describe('Filter by node name (list/search/last)'),
          harness: tool.schema.string().optional().describe("Harness filter matched against each peer's backend (search)"),
        },
        async execute(args, context) {
          try {
            await bindConversation(context.sessionID, context.directory ? { dir: context.directory } : {})
          } catch (error) {
            const message = error instanceof Error ? error.message : String(error)
            throw new ToolError('refused', `the conversation's broker binding is unavailable: ${message}`)
          }
          const response = await callBridgeTool('peers', args, {
            sessionId: context.sessionID,
            signal: context.abort,
          })
          const structured = (response.structured ?? {}) as Record<string, any>
          const action = (args.action ?? 'list') as PeersRouterResult['action']
          const adapted: PeersRouterResult = {
            action,
            text: action === 'list' || action === 'search' ? '' : response.text,
            peers: action === 'list'
              ? (structured.peers ?? [])
              : action === 'search'
                ? (structured.search?.matches ?? [])
                : [],
            ...(structured.renamed ? { renamed: structured.renamed } : {}),
            ...(structured.updated ? { updated: structured.updated } : {}),
            ...(structured.search
              ? {
                search: {
                  query: structured.search.query ?? '',
                  repo: structured.search.repo ?? '',
                  harness: structured.search.harness ?? '',
                  ...(structured.search.node ? { node: structured.search.node } : {}),
                  matches: structured.search.matches ?? [],
                },
              }
              : {}),
            ...(structured.last ? { last: structured.last } : {}),
            ...(structured.matched_on ? { matched_on: structured.matched_on } : {}),
          }
          const formatted = formatPeersOutput(args, adapted)
          return {
            ...formatted,
            ...(response.text ? { output: response.text } : {}),
          }
        },
      }),

      avenor_events: tool({
        description: 'Read events from a run. Filter by type. Returns last N events. A broker peer has no event log; peers action last reads its last agent message. A label shared by several peers answers with the matching run ids.',
        args: {
          run_id: tool.schema.string().describe('Run ID to read events from'),
          types: tool.schema.array(tool.schema.string()).optional().describe('Filter by event types'),
          limit: tool.schema.number().optional().describe('Max events to return (default 50)'),
          supervisor_id: tool.schema.string().optional().describe('Reuse an existing supervisor by socket path'),
        },
        async execute(args, context) {
          const response = await callBridgeTool('events', {
            run_id: args.run_id,
            types: args.types,
            limit: args.limit,
            supervisor_id: args.supervisor_id,
          }, { signal: context.abort })
          const structured = (response.structured ?? { events: [] }) as { events: Array<Record<string, unknown>> }
          return formatEventsOutput(args, structured)
        },
      }),

      avenor_inspect: tool({
        description: 'Inspect a run with reduced snapshot, transcript, tools, permissions, and final output.',
        args: {
          run_id: tool.schema.string().describe('Run ID to inspect'),
          limit: tool.schema.number().optional().describe('Max events to reduce into the snapshot (default 50)'),
          after_seq: tool.schema.number().optional().describe('Only include events after this sequence number'),
          supervisor_id: tool.schema.string().optional().describe('Reuse an existing supervisor by socket path'),
        },
        async execute(args, context) {
          const response = await callBridgeTool('inspect', {
            run_id: args.run_id,
            limit: args.limit,
            after_seq: args.after_seq,
            supervisor_id: args.supervisor_id,
          }, { signal: context.abort })
          return formatInspectOutput(args, (response.structured ?? {}) as InspectResult)
        },
      }),

      avenor_kill: tool({
        description: 'Terminate a run without shutting down the supervisor. Other runs and the supervisor itself keep running.',
        args: {
          run_id: tool.schema.string().min(1).describe('Run ID or label of the run to terminate'),
          supervisor_id: tool.schema.string().optional().describe('Supervisor ID for multi-supervisor mode'),
        },
        async execute(args, context) {
          const response = await callBridgeTool('kill', {
            run_id: args.run_id,
            supervisor_id: args.supervisor_id,
          }, { signal: context.abort })
          return formatKillOutput(args, (response.structured ?? { killed: false, run_id: args.run_id }) as { killed: boolean; run_id: string; runtime_id?: string })
        },
      }),

      avenor_prompt: tool({
        description:
          'Send a prompt to a run. mode sets when it runs: steer delivers into the active turn before the next model call, or starts the next turn when idle. follow-up (default) queues the next turn after the current one ends. interrupt stops the current turn and runs this prompt next.',
        args: {
          run_id: tool.schema.string().min(1).describe('Run ID or label'),
          prompt: tool.schema.string().min(1).describe('Prompt text to send'),
          mode: tool.schema.enum(['steer', 'follow-up', 'interrupt']).optional().describe('Delivery mode (default follow-up)'),
          supervisor_id: tool.schema.string().optional().describe('Supervisor ID for multi-supervisor mode'),
        },
        async execute(args, context) {
          const response = await callBridgeTool('prompt', {
            run_id: args.run_id,
            prompt: args.prompt,
            mode: parsePromptMode(args.mode),
            supervisor_id: args.supervisor_id,
          }, { signal: context.abort })
          return formatPromptOutput(args, (response.structured ?? { accepted: true, run_id: args.run_id, runtime_id: '', mode: args.mode ?? 'follow-up' }) as {
            accepted: boolean
            run_id: string
            runtime_id: string
            mode: string
          })
        },
      }),

      avenor_shutdown: tool({
        description: 'Shut down the avenor supervisor and clean up temp files.',
        args: {
          supervisor_id: tool.schema.string().optional().describe('Supervisor to shut down (defaults to singleton)'),
          force: tool.schema.boolean().optional().describe('Force shutdown instead of graceful'),
        },
        async execute(args, context) {
          await stopTrackedRuns((run) => !args.supervisor_id || run.supervisorId === args.supervisor_id)
          // A supervisor going away means every conversation binding names a
          // dead run. A shutdown aimed at an explicit other supervisor leaves
          // the bound conversations untouched.
          if (args.supervisor_id === undefined || [...conversationBindings.values()].some(binding => binding.supervisorSocket === args.supervisor_id)) {
            resetConversationBindings()
          }
          const response = await callBridgeTool('shutdown', {
            supervisor_id: args.supervisor_id,
            force: args.force,
          }, { signal: context.abort })
          return formatShutdownOutput(args, (response.structured ?? { ok: false, cleaned_up: [] }) as { ok: boolean; cleaned_up: string[] })
        },
      }),

      // The merged workflow tool: one registration whose `action` selects the
      // verb, routed through the shared core router.
      avenor_workflow: tool({
        description: "Drive a durable workflow instance: read its status, detail, events or wait for it; report controller readiness or status; or record a gate decision, complete a handoff activation, or cancel the instance. One `action` selects the verb. Read-only actions need no permission; gate, complete and cancel keep their authority checks.",
        args: {
          action: tool.schema.enum(['status', 'inspect', 'events', 'wait', 'ready', 'controller_status', 'gate', 'complete', 'cancel']).describe('Action to perform'),
          workflow_id: tool.schema.string().optional().describe('Workflow ID'),
          controller_id: tool.schema.string().optional().describe('Controller ID; omit for controller_status to list all controllers'),
          after_seq: tool.schema.number().int().optional().describe('Only include events with sequence greater than this value (events)'),
          limit: tool.schema.number().int().optional().describe('Max events or candidates to return (0 for the server default)'),
          timeout: tool.schema.string().optional().describe('Maximum wait time, such as 30s, 5m, or 1h (default 30s; wait)'),
          node_id: tool.schema.string().optional().describe('Node ID (gate, complete)'),
          gate_id: tool.schema.string().optional().describe('Gate ID (gate)'),
          activation_id: tool.schema.string().optional().describe('Activation ID (gate, complete)'),
          attempt_id: tool.schema.string().optional().describe('Attempt ID (complete)'),
          lease_id: tool.schema.string().optional().describe('Lease ID (complete)'),
          owner_token: tool.schema.string().optional().describe('Lease owner token (complete)'),
          operation: tool.schema.enum(['satisfy', 'reject', 'waive', 'external_result']).optional().describe('Gate operation (gate)'),
          actor: tool.schema.string().optional().describe('Actor id (gate, cancel)'),
          reason: tool.schema.string().min(1).optional().describe('Reason (gate, cancel)'),
          outcome: tool.schema.string().optional().describe('Outcome (gate, complete)'),
          subject: tool.schema.unknown().optional().describe('Bound exact subject as JSON (gate)'),
          poll_id: tool.schema.string().optional().describe('External poll id (gate external_result)'),
          source: tool.schema.string().optional().describe('External result source (gate external_result)'),
          result: tool.schema.string().optional().describe('External result status (gate external_result)'),
          response_hash: tool.schema.string().optional().describe('Response hash (gate external_result)'),
          observed_at: tool.schema.string().optional().describe('Observed-at RFC3339 timestamp (gate external_result)'),
          evidence_ids: tool.schema.array(tool.schema.string()).optional().describe('Evidence IDs (gate)'),
          outputs: tool.schema.unknown().optional().describe('Declared outputs as JSON (complete)'),
          artifacts: tool.schema.unknown().optional().describe('Staged evidence artifacts as JSON (complete)'),
          supervisor_id: tool.schema.string().optional().describe('Supervisor ID for multi-supervisor mode'),
        },
        async execute(args, context) {
          const response = await callBridgeTool('workflow', args, { signal: context.abort })
          const value = response.structured
          if (args.action === 'controller_status') {
            return formatWorkflowControllerStatusOutput(args, (value ?? {}) as Record<string, unknown>)
          }
          return { title: 'workflow', output: JSON.stringify(value, null, 2) }
        },
      }),
    },
  }

  return {
    ...hooks,
    dispose() {
      disposed = true
      bindEpoch++
      unsubscribeNotifications()
      for (const active of activeMonitors.values()) {
        active.stopReason = active.stopReason ?? 'shutdown'
        active.wake?.()
      }
      for (const state of [...watchesByRun.values()]) void releaseWatch(state)
      activeMonitors.clear()
      for (const queue of inboundQueues.values()) {
        queue.active = false
        queue.tasks.length = 0
      }
      void bridge.close().catch(() => {})
    },
    panelSnapshot,
    // Handlers the V2 adapter registers through its own domains. The hooks
    // above carry the same behavior for the V1 generation, except where the
    // generations differ: V1 has no created event, so its hook binds on the
    // idle that ends a turn, and with no directory available nothing is
    // derived there — a native title still publishes at bind.
    onSessionStatus,
    onSessionIdle,
    onSessionAppeared,
    onSessionRenamed,
    onMessageUpdated,
    onPermissionAsk,
    onStepEnded,
    onChatMessage,
    onTextComplete,
    formatChannelBlocks,
  }
}
