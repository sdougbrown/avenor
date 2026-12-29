import type { RunPermissionSummary, StatusListResult, StatusResult, TerminalStatus } from '@dougbots/avenor-core'

function recordValue(value: unknown): Record<string, unknown> | undefined {
  return value && typeof value === 'object' && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined
}

function pickString(record: Record<string, unknown>, ...keys: string[]): string | undefined {
  for (const key of keys) {
    const value = record[key]
    if (typeof value === 'string' && value) return value
  }
  return undefined
}

/**
 * Normalize the permissions shape Go status carries on the wire, accepting
 * both the `{ pending_permission: true, permission: { ... } }` form and an
 * already-normalized `pending_permission` object.
 */
export function normalizePendingPermission(source: unknown): RunPermissionSummary | undefined {
  const record = recordValue(source)
  if (!record) return undefined
  const direct = record.pending_permission
  let candidate: Record<string, unknown> | undefined
  if (recordValue(direct)) {
    const object = recordValue(direct)!
    // An already-shaped object stays as-is so callers see the broker's fields
    // unchanged; only the boolean + permission split needs flattening.
    if (typeof object.description === 'string' || Array.isArray(object.options)) {
      return object as unknown as RunPermissionSummary
    }
    candidate = object
  }
  else if (direct === false) return undefined
  else if (direct === true || direct === undefined || direct === null) candidate = recordValue(record.permission)
  if (!candidate) return undefined

  const request_id = pickString(candidate, 'request_id', 'requestId') ?? ''
  const description = pickString(candidate, 'description', 'question', 'tool', 'title') ?? ''
  const rawOptions = Array.isArray(candidate.options) ? candidate.options : []
  const options = rawOptions.flatMap(item => {
    const option = recordValue(item)
    if (!option) return []
    const option_id = pickString(option, 'option_id', 'optionId') ?? ''
    const label = pickString(option, 'label', 'name') ?? ''
    const kind = pickString(option, 'kind') ?? ''
    return [{
      option_id,
      label,
      kind,
      ...((option.requires_message === true || option.requiresMessage === true)
        ? { requires_message: true }
        : {}),
    }]
  })
  if (!request_id && !description && options.length === 0) return undefined
  return { request_id, description, options }
}

/** Return a status/view record with its pending permission normalized. */
export function normalizePermissionRecord<T extends Record<string, unknown>>(record: T): T {
  const permission = normalizePendingPermission(record)
  if (permission) return { ...record, pending_permission: permission }
  return record
}

export function normalizeStatusPayload(raw: unknown): StatusResult | StatusListResult {
  if (Array.isArray(raw)) {
    return raw.map(item => normalizePermissionRecord(recordValue(item) ?? {})) as unknown as StatusListResult
  }
  const record = recordValue(raw)
  if (!record) return raw as StatusResult
  if (Array.isArray(record.runs)) {
    return {
      ...record,
      runs: record.runs.map(item => normalizePermissionRecord(recordValue(item) ?? {})),
    } as unknown as StatusListResult
  }
  return normalizePermissionRecord(record) as unknown as StatusResult
}

export interface TrackedRun {
  runId: string
  agent?: string
  label: string
  supervisorId?: string
  runtimeId?: string
  startTime: number
  lastStatus?: StatusResult
  /** true when delivery is owned by an in-flight spawn wait (wait=true) or
   * avenor_result call. A spawn-time blocking wait handles permissions via
   * onUpdate; a result wait suppresses the automatic completion notice while
   * it may still deliver the output itself. Clearing it hands delivery back
   * to the polling tick. */
  blocking?: boolean
  /** Active descendants seen by the last poll, carried into terminal telemetry. */
  nestedCount?: number
  /** Idle-send lifecycle for the current notice. Present only while a notice
   * is awaiting or awaiting confirmation of a model-facing send; one reset
   * clears the whole lifecycle, so no hand-back can forget a field. */
  idleSend?: IdleSendState
  /** true if we've injected a permission notification via sendUserMessage */
  permissionNotified?: boolean
  /** true once CHANNEL_RUN_TERMINAL has been emitted for this run. */
  terminalEventEmitted?: boolean
  /** One terminal completion waiting for a safe model-facing delivery. Run
   * identity lives on this tracked run. */
  pendingNotice?: CompletionNotice
  /** The terminal status the session was already told about, by either the
   * push path or the polling tick's notice, so the two paths stay mutually
   * exclusive per transition. */
  notifiedTerminal?: string
}

/** One terminal completion waiting for a safe model-facing delivery. */
export interface CompletionNotice {
  status: TerminalStatus
  text: string
}

/** The idle-send lifecycle of one pending notice. */
export interface IdleSendState {
  /** A send is in flight and unconfirmed; terminal processing for the run is
   * skipped until the send resolves. */
  inFlight: boolean
  /** When the in-flight send started, used to re-arm a send that was accepted
   * by the void API but never confirmed through message_end. */
  sentAt?: number
  /** Sends attempted for the current notice; bounds the re-arm loop. */
  attempts: number
  /** true once the retry budget is spent. Stops re-sends even while a sibling
   * run keeps the poll loop ticking. */
  capped: boolean
}

/**
 * Find a live status for a tracked run from the unqualified live-status list.
 *
 * `statusTool({})` only describes the current singleton supervisor, so it is
 * authoritative solely for runs that live in the singleton namespace. Runs on
 * another supervisor must be polled through their own supervisor; matching
 * them against this list could correlate a run with a colliding id (for
 * example a shared `rt_1`) owned by a different supervisor.
 *
 * @param singletonScope true when the tracked run belongs to the singleton
 *   supervisor (no explicit socket, or a socket equal to the current instance).
 */
export function findLiveStatusForTrackedRun(
  run: Pick<TrackedRun, 'runId' | 'runtimeId' | 'supervisorId' | 'lastStatus'>,
  liveStatuses: Iterable<StatusResult>,
  singletonScope: boolean,
): StatusResult | undefined {
  if (!singletonScope) return undefined
  const knownRunIds = new Set([run.runId, run.lastStatus?.run_id].filter((id): id is string => !!id))
  let runtimeMatch: StatusResult | undefined
  for (const status of liveStatuses) {
    if (knownRunIds.has(status.run_id)) return status
    // Runtime IDs are scoped to a supervisor. The unqualified live-status list and
    // tracked runs without an explicit supervisor both refer to the singleton.
    if (!run.supervisorId && run.runtimeId === status.runtime_id) {
      runtimeMatch = status
    }
  }
  return runtimeMatch
}

export interface RunStatusEntry {
  runId: string
  /** Supervisor socket provided at spawn time for namespace scoping. */
  supervisorId?: string
  /** Runtime ID scoped to the explicit or singleton supervisor. */
  runtimeId?: string
  label: string
  status: string
  phase?: string
  phaseLabel?: string
  agent: string
  pendingPermission?: boolean
  permissionDescription?: string
  /** OS PID of the spawned pi process (pi backend only), for discovering child supervisors. */
  pid?: number
  /** Backend type, used to determine whether to look for child supervisors. */
  backend?: string
  /** Count of active (non-terminal) descendants, if discovered. */
  nestedCount?: number
}

export const STATUS_EMOJI: Record<string, string> = {
  running: '🟢',
  idle: '🟡',
  done: '✅',
  failed: '❌',
  timeout: '⏱️',
  killed: '💀',
  permission: '🔒',
}

export function statusEmoji(status: string): string {
  return STATUS_EMOJI[status] ?? '⚪'
}

export function formatRunLine(entry: RunStatusEntry): string {
  const emoji = statusEmoji(entry.status)
  const perm = entry.pendingPermission ? ` — blocked: ${entry.permissionDescription ?? 'permission'}` : ''
  const phase = entry.phaseLabel ? ` (${entry.phaseLabel})` : ''
  return `${emoji} ${entry.label} (${entry.agent}) — ${entry.status}${phase}${perm}`
}
