import { renderGroup, type GroupResult, extractEventText, isTerminalStatus, peersDetails, renderPeerList, renderPeerMatches, sanitizeNoticeText } from '@dougbots/avenor-core'
import type {
  InspectResult,
  PeersRouterResult,
  ResultResult,
  StatusListResult,
  StatusResult,
} from '@dougbots/avenor-core'

const FINAL_OUTPUT_CHARS = 1_500
const SCALAR_CHARS = 240
const EVENT_CHARS = 600
const PREVIEW_LINES = 12
const STATUS_ROWS = 12
const COLLECTION_ITEMS = 8
const INSPECT_ITEMS = 5
const CLEANUP_ITEMS = 8

/** The structured result the Go bridge returns for a message tool call. */
export type MessageToolResult = {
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

type RichToolResult = {
  title: string
  output: string
  metadata: Record<string, unknown>
}

type RecordValue = Record<string, unknown>

type StatusArgs = { run_id?: string; view?: string; supervisor_id?: string }
type ResultArgs = { run_id?: string; wait?: boolean; timeout?: string; supervisor_id?: string }
type InspectArgs = { run_id?: string; limit?: number; after_seq?: number; supervisor_id?: string }
type PermissionArgs = { run_id?: string; option_id?: string; request_id?: string; message?: string; supervisor_id?: string }
type MessageArgs = {
  action?: string
  target?: string
  node?: string
  message?: string
  reply_to?: string
  message_id?: string
  timeout_ms?: number
  label?: string
  idempotency_key?: string
  payload?: unknown
}
type PeersArgs = { action?: string; name?: string; session_id?: string; target?: string; working_on?: string; query?: string; repo?: string; harness?: string; node?: string }
type EventsArgs = { run_id?: string; types?: string[]; limit?: number; supervisor_id?: string }
type ShutdownArgs = { supervisor_id?: string; force?: boolean }
type WorkflowControllerStatusArgs = { controller_id?: string; supervisor_id?: string }

function asRecord(value: unknown): RecordValue | undefined {
  return value && typeof value === 'object' && !Array.isArray(value)
    ? value as RecordValue
    : undefined
}

function stringValue(value: unknown): string | undefined {
  return typeof value === 'string' && value.trim() ? value : undefined
}

function numberValue(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) return value
  if (typeof value === 'string' && value.trim() && Number.isFinite(Number(value))) return Number(value)
  return undefined
}

/** This host's name for the shared rule core owns; every renderer here goes
 * through it. */
function sanitizeText(text: string): string {
  return sanitizeNoticeText(text)
}

function itemMarker(count: number): string {
  return `… ${count} items omitted`
}

function lineMarker(count: number): string {
  return `… ${count} lines omitted`
}

function characterMarker(count: number): string {
  return `[preview clipped: ${count} characters omitted]`
}

function cleanMultiline(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined
  const clean = sanitizeText(value).trim()
  return clean || undefined
}

function tailClip(value: string, limit: number): { text: string; omitted?: number } {
  if (value.length <= limit) return { text: value }

  let markerLength = characterMarker(value.length).length
  for (let attempt = 0; attempt < 3; attempt++) {
    const visibleLength = Math.max(0, limit - markerLength)
    const nextMarkerLength = characterMarker(value.length - visibleLength).length
    if (nextMarkerLength === markerLength) {
      return { text: value.slice(value.length - visibleLength), omitted: value.length - visibleLength }
    }
    markerLength = nextMarkerLength
  }
  const visibleLength = Math.max(0, limit - markerLength)
  return { text: value.slice(value.length - visibleLength), omitted: value.length - visibleLength }
}

function scalar(value: unknown, fallback = 'unknown', limit = SCALAR_CHARS): string {
  const clean = cleanMultiline(typeof value === 'string' ? value : undefined)
  if (!clean) return fallback
  const oneLine = clean.replace(/[\r\n]+/g, ' ').replace(/\s+/g, ' ').trim()
  const clipped = tailClip(oneLine, limit)
  return clipped.omitted === undefined ? clipped.text : `${clipped.text}${characterMarker(clipped.omitted)}`
}

function optionalScalar(value: unknown, limit = SCALAR_CHARS): string | undefined {
  const clean = cleanMultiline(typeof value === 'string' ? value : undefined)
  return clean ? scalar(clean, 'unknown', limit) : undefined
}

function preview(value: unknown, limit: number): string[] | undefined {
  const clean = cleanMultiline(value)
  if (!clean) return undefined
  const clipped = tailClip(clean, limit)
  const lines = clipped.text.split('\n').slice(-PREVIEW_LINES)
  const omittedLines = Math.max(0, clean.split('\n').length - lines.length)
  return [
    ...lines,
    ...(clipped.omitted === undefined ? [] : [characterMarker(clipped.omitted)]),
    ...(omittedLines === 0 ? [] : [lineMarker(omittedLines)]),
  ]
}

function selected(record: RecordValue | undefined, key: string, fallback?: unknown, defaultValue = 'unknown'): string {
  return scalar(stringValue(record?.[key]) ?? stringValue(fallback), defaultValue)
}

function selectedOptional(record: RecordValue | undefined, key: string): string | undefined {
  return optionalScalar(record?.[key])
}

function hasStatusIdentity(record: RecordValue | undefined): record is RecordValue {
  return !!record && !!(stringValue(record.run_id) || stringValue(record.label) || stringValue(record.status))
}

function fallback(tool: string): string[] {
  return [
    `Avenor ${tool} result unavailable.`,
    'Retry the tool or use avenor_status/avenor_inspect.',
  ]
}

function output(lines: string[] | undefined, tool: string): string {
  return (lines ?? fallback(tool)).join('\n')
}

function permission(record: RecordValue | undefined): RecordValue | undefined {
  return asRecord(record?.pending_permission === true ? record.permission : record?.pending_permission)
}

function permissionMetadata(record: RecordValue): RecordValue {
  const pending = permission(record)
  return pending ? { ...record, pending_permission: pending } : record
}

function permissionOptions(record: RecordValue | undefined): RecordValue[] {
  const options = record?.options
  return Array.isArray(options) ? options.map(asRecord).filter((value): value is RecordValue => !!value) : []
}

function optionRows(options: RecordValue[]): string {
  return options
    .slice(0, COLLECTION_ITEMS)
    .map(option => `${selected(option, 'option_id')} (${selected(option, 'label')})`)
    .join(', ')
}

function optionLine(prefix: string, options: RecordValue[]): string {
  const rows = optionRows(options)
  const omitted = options.length - Math.min(options.length, COLLECTION_ITEMS)
  return `${prefix}${rows ? ` ${rows}` : ''}${omitted > 0 ? ` ${itemMarker(omitted)}` : ''}`
}

function guidance(status: string, pending: RecordValue | undefined, runId: string): string {
  if (status === 'waiting') {
    const options = permissionOptions(pending)
    if (options.length > 0) {
      return `Guidance: Call avenor_answer_permission with run_id "${runId}" and option_id "${selected(options[0], 'option_id')}".`
    }
    if (pending) {
      return `Guidance: Permission input is required, but no options are available; call avenor_inspect with run_id "${runId}".`
    }
    return `Guidance: Call avenor_message with action "resume" or avenor_status with run_id "${runId}".`
  }
  if (isTerminalStatus(status)) return `Guidance: Call avenor_result or avenor_events with run_id "${runId}".`
  return `Guidance: Call avenor_result with run_id "${runId}".`
}

function statusExpanded(status: RecordValue): string[] {
  const fields: Array<[string, string]> = [
    ['Phase', 'phase'],
    ['Phase label', 'phase_label'],
    ['Session', 'session_id'],
    ['Backend', 'backend'],
    ['Agent', 'agent'],
    ['Model', 'model'],
    ['Latest sequence', 'latest_seq'],
    ['Stop reason', 'stop_reason'],
  ]
  return fields.flatMap(([label, key]) => {
    const value = key === 'latest_seq' ? numberValue(status[key])?.toString() : selectedOptional(status, key)
    return value === undefined ? [] : [`${label}: ${value}`]
  })
}

function statusLines(details: unknown, args: StatusArgs): string[] | undefined {
  if (Array.isArray(details)) {
    const statuses = details.map(asRecord)
    if (statuses.some(status => !hasStatusIdentity(status))) return undefined
    const displayed = statuses.slice(0, STATUS_ROWS) as RecordValue[]
    const lines = [
      `Avenor status — ${statuses.length} runs`,
      ...displayed.map(status => {
        const runId = selected(status, 'run_id', args.run_id)
        return `${selected(status, 'label', undefined, runId)} — ${selected(status, 'status')} (run_id: ${runId})`
      }),
      ...(statuses.length > displayed.length ? [itemMarker(statuses.length - displayed.length)] : []),
    ]
    for (const status of displayed) {
      const runId = selected(status, 'run_id', args.run_id)
      lines.push(
        `Run: ${runId}`,
        `Label: ${selected(status, 'label', undefined, runId)}`,
        `Status: ${selected(status, 'status')}`,
        ...statusExpanded(status),
      )
    }
    return lines
  }

  const status = asRecord(details)
  if (!hasStatusIdentity(status)) return undefined
  const runId = selected(status, 'run_id', args.run_id)
  const label = selected(status, 'label', undefined, runId)
  const state = selected(status, 'status')
  const pending = permission(status)
  const options = permissionOptions(pending)
  const finalPreview = preview(status.final_output, FINAL_OUTPUT_CHARS)
  return [
    `Status: ${label} — ${state}`,
    `Run: ${runId}`,
    ...(pending ? [`Permission: ${selected(pending, 'description')}`, optionLine('Options:', options)] : []),
    ...(status.final_output_truncated === true
      ? [`Warning: final output preview is truncated; call avenor_result with run_id "${runId}".`]
      : []),
    ...(finalPreview ? ['Final output:', ...finalPreview] : ['Final output: unavailable.']),
    guidance(state, pending, runId),
    ...statusExpanded(status),
  ]
}

function resultLines(details: unknown, args: ResultArgs): string[] | undefined {
  const result = asRecord(details)
  if (!hasStatusIdentity(result)) return undefined
  const runId = selected(result, 'run_id', args.run_id)
  const label = selected(result, 'label', undefined, runId)
  const state = selected(result, 'status')
  const pending = permission(result)
  const finalPreview = preview(result.output, FINAL_OUTPUT_CHARS)
  const session = selectedOptional(result, 'session_id')
  const stopReason = selectedOptional(result, 'stop_reason')
  return [
    `Result: ${label} — ${state}`,
    `Run: ${runId}`,
    ...(result.timed_out === true ? ['Warning: wait timed out; the run is still active.'] : []),
    ...(pending ? [`Permission: ${selected(pending, 'description')}`] : []),
    guidance(state, pending, runId),
    ...(result.output_truncated === true
      ? [stringValue(result.output_event_path)
        ? `Warning: final output may be truncated; retry avenor_result or read the durable event path "${scalar(result.output_event_path)}".`
        : `Warning: final output may be truncated; call avenor_events with run_id "${runId}".`]
      : []),
    ...(finalPreview ? ['Final output:', ...finalPreview] : ['Final output: unavailable.']),
    ...(session ? [`Session: ${session}`] : []),
    ...(stopReason ? [`Stop reason: ${stopReason}`] : []),
  ]
}

function permissionLines(details: unknown, args: PermissionArgs): string[] | undefined {
  const result = asRecord(details)
  if (!result || typeof result.ok !== 'boolean') return undefined
  const runId = scalar(args.run_id)
  return [
    `Permission answer: ${result.ok ? 'accepted' : 'failed'}.`,
    `Run: ${runId}`,
    `Option: ${scalar(args.option_id)}`,
    ...(stringValue(args.request_id) ? [`Request: ${scalar(args.request_id)}`] : []),
    `Guidance: Call avenor_status with run_id "${runId}" to verify the permission state.`,
  ]
}

function messageResumeLines(result: MessageToolResult, args: MessageArgs): string[] | undefined {
  const runId = stringValue(result.run_id)
  const label = stringValue(result.label)
  if (!runId || !label) return undefined
  return [
    `Message: ${label} — resumed.`,
    `Source run: ${scalar(args.target)}`,
    `Run: ${runId}`,
    `Label: ${label}`,
    `Guidance: Call avenor_status with run_id "${runId}".`,
  ]
}

function eventSequence(value: unknown): string | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) return String(value)
  return typeof value === 'string' && value.trim() && Number.isFinite(Number(value)) ? value : undefined
}

function eventRow(value: RecordValue): string {
  const name = stringValue(value.event) ?? stringValue(value.type) ?? 'unknown'
  const sequence = eventSequence(value.seq)
  const text = extractEventText(value)
  const previewText = text ? scalar(text, 'unknown', EVENT_CHARS) : undefined
  return `Event ${sequence ?? '?'}: ${scalar(name)}${previewText ? ` — ${previewText}` : ''}`
}

function eventsLines(details: unknown, args: EventsArgs): string[] | undefined {
  const result = asRecord(details)
  if (!result || !Array.isArray(result.events) || result.events.some(event => !asRecord(event))) return undefined
  const events = result.events.map(event => event as RecordValue)
  const runId = scalar(args.run_id)
  const types = Array.isArray(args.types) ? args.types : []
  const displayedTypes = types.slice(0, COLLECTION_ITEMS).map(type => scalar(type)).join(', ')
  const lines = [
    `Events: ${runId} — ${events.length} events`,
    ...(types.length > 0 ? [`Filter: ${displayedTypes}${types.length > COLLECTION_ITEMS ? ` ${itemMarker(types.length - COLLECTION_ITEMS)}` : ''}`] : []),
  ]
  if (events.length === 0) return [...lines, 'No events.']
  const displayed = events.slice(0, STATUS_ROWS)
  lines.push(...displayed.map(eventRow))
  if (events.length > displayed.length) lines.push(itemMarker(events.length - displayed.length))
  return lines
}

function inspectTranscriptRow(value: RecordValue): string | undefined {
  const kind = stringValue(value.kind)
  const text = optionalScalar(value.text)
  if (!kind) return undefined
  if (kind === 'tool') {
    const title = selected(value, 'title', stringValue(value.kind) ?? stringValue(value.key))
    const status = optionalScalar(value.status)
    return `${title}${status ? ` (${status})` : ''}${text ? `: ${text}` : ''}`
  }
  if (!text) return undefined
  if (['assistant', 'thought', 'user', 'permission', 'status', 'session'].includes(kind)) return `${kind}: ${text}`
  return undefined
}

function inspectToolRow(prefix: string, value: RecordValue): string {
  const title = selected(value, 'title', stringValue(value.kind) ?? stringValue(value.key))
  const status = optionalScalar(value.status)
  const text = optionalScalar(value.preview)
  return `${prefix}: ${title}${status ? ` (${status})` : ''}${text ? `: ${text}` : ''}`
}

function inspectPermissionRow(value: RecordValue): string {
  const description = scalar(
    stringValue(value.description)
      ?? stringValue(value.question)
      ?? stringValue(value.tool)
      ?? stringValue(value.kind),
  )
  const options = permissionOptions(value)
  const rows = optionRows(options)
  return `Permission: ${description} (request_id: ${selected(value, 'request_id')}); options:${rows ? ` ${rows}` : ''}${options.length > COLLECTION_ITEMS ? ` ${itemMarker(options.length - COLLECTION_ITEMS)}` : ''}`
}

function inspectGroup(title: string, values: unknown, row: (value: RecordValue) => string | undefined): string[] {
  const records = Array.isArray(values) ? values.map(asRecord).filter((value): value is RecordValue => !!value) : []
  const rows = records.map(row).filter((value): value is string => !!value)
  return [
    `${title}:`,
    ...rows.slice(0, INSPECT_ITEMS),
    ...(rows.length > INSPECT_ITEMS ? [itemMarker(rows.length - INSPECT_ITEMS)] : []),
  ]
}

function inspectLines(details: unknown, args: InspectArgs): string[] | undefined {
  const inspect = asRecord(details)
  const status = asRecord(inspect?.status)
  if (!inspect || !status || (!hasStatusIdentity(inspect) && !hasStatusIdentity(status))) return undefined
  const runId = selected(inspect, 'run_id', args.run_id)
  const label = selected(inspect, 'label', undefined, runId)
  const state = selected(status, 'status')
  const finalPreview = preview(inspect.final_output, FINAL_OUTPUT_CHARS)
  const transcript = Array.isArray(inspect.transcript) ? inspect.transcript : []
  const tools = Array.isArray(inspect.tools) ? inspect.tools : []
  const liveTools = Array.isArray(inspect.live_tools) ? inspect.live_tools : []
  const permissions = Array.isArray(inspect.permissions) ? inspect.permissions : []
  return [
    `Inspect: ${label} — ${state}`,
    `Run: ${runId}`,
    `Counts: transcript=${transcript.length}, tools=${tools.length}, live_tools=${liveTools.length}, permissions=${permissions.length}`,
    ...(finalPreview ? ['Final output:', ...finalPreview] : ['Final output: unavailable.']),
    `Guidance: Call avenor_events with run_id "${runId}" for raw events.`,
    ...inspectGroup('Transcript', transcript, inspectTranscriptRow),
    ...inspectGroup('Tools', tools, value => inspectToolRow('Tool', value)),
    ...inspectGroup('Live tools', liveTools, value => inspectToolRow('Live tool', value)),
    ...inspectGroup('Permissions', permissions, inspectPermissionRow),
  ]
}

function shutdownLines(details: unknown, args: ShutdownArgs): string[] | undefined {
  const result = asRecord(details)
  const cleaned = result?.cleaned_up ?? []
  if (!result || typeof result.ok !== 'boolean' || !Array.isArray(cleaned)) return undefined
  const paths = cleaned.filter((path): path is string => typeof path === 'string')
  const supervisor = stringValue(args.supervisor_id) ? scalar(args.supervisor_id) : 'singleton'
  return [
    `Avenor shutdown: ${result.ok ? 'succeeded' : 'failed'}.`,
    `Supervisor: ${supervisor}`,
    `Mode: ${args.force === true ? 'force' : 'graceful'}`,
    paths.length > 0 ? `Cleanup: ${paths.length} paths` : 'Cleanup: none',
    ...(!result.ok ? ['Warning: shutdown did not complete.', 'Guidance: retry avenor_shutdown.'] : []),
    ...paths.slice(0, CLEANUP_ITEMS).map(path => `Cleanup path: ${scalar(path)}`),
    ...(paths.length > CLEANUP_ITEMS ? [itemMarker(paths.length - CLEANUP_ITEMS)] : []),
  ]
}

type GoWaitingStatus = { status: string; pending_permission: boolean; permission: RecordValue }

export function formatStatusOutput(args: StatusArgs, result: StatusResult | StatusListResult | GoWaitingStatus): RichToolResult {
  const statuses = 'runs' in result ? result.runs : undefined
  if (statuses) {
    return {
      title: `Avenor status — ${statuses.length} runs`,
      output: output(statusLines(statuses, args), 'status'),
      metadata: { results: statuses.map(status => permissionMetadata({ ...status })), count: statuses.length },
    }
  }
  const record: RecordValue = { ...result }
  const runId = selected(record, 'run_id', args.run_id)
  const label = selected(record, 'label', undefined, runId)
  const state = selected(record, 'status')
  return {
    title: `${label} — ${state}`,
    output: output(statusLines(result, args), 'status'),
    metadata: permissionMetadata(record),
  }
}

export function formatResultOutput(args: ResultArgs, result: ResultResult): RichToolResult {
  const record: RecordValue = { ...result }
  const runId = selected(record, 'run_id', args.run_id)
  const label = selected(record, 'label', undefined, runId)
  const state = selected(record, 'status')
  return {
    title: `${label} — ${state}${result.timed_out === true ? ' (wait timed out)' : ''}`,
    output: output(resultLines(result, args), 'result'),
    metadata: permissionMetadata(record),
  }
}

export function formatAnswerPermissionOutput(args: PermissionArgs, result: { ok: boolean }): RichToolResult {
  const runId = scalar(args.run_id)
  return {
    title: `${runId} — permission answered`,
    output: output(permissionLines(result, args), 'answer_permission'),
    metadata: {
      ...result,
      run_id: args.run_id,
      option_id: args.option_id,
      request_id: args.request_id,
    },
  }
}

function messageMetadata(result: MessageToolResult): Record<string, unknown> {
  const out: Record<string, unknown> = {
    action: result.action ?? '',
    outcome: result.outcome ?? '',
    text: result.text ?? '',
  }
  if (result.message_id) out.message_id = result.message_id
  if (result.run_id) out.run_id = result.run_id
  if (result.label) out.label = result.label
  if (result.reply) out.reply = result.reply
  if (result.picked_up !== undefined) out.picked_up = result.picked_up
  if (result.target_status) out.target_status = result.target_status
  if (result.reply_id) out.reply_id = result.reply_id
  if (result.sentinel_file) out.sentinel_file = result.sentinel_file
  if (result.on_event) out.on_event = result.on_event
  return out
}

export function formatMessageResumeOutput(args: MessageArgs, result: MessageToolResult): RichToolResult {
  const runId = stringValue(result.run_id) ?? scalar(args.target)
  const label = stringValue(result.label) ?? scalar(args.label) ?? runId
  return {
    title: `${label} — resumed`,
    output: output(messageResumeLines(result, args), 'message'),
    metadata: messageMetadata(result),
  }
}

/** Every message action's prose comes from the contract's `text`; only a resume
 * keeps the structured acknowledgement lines the old follow-up tool rendered. */
export function formatMessageOutput(args: MessageArgs, result: MessageToolResult): RichToolResult {
  if (args.action === 'resume') return formatMessageResumeOutput(args, result)
  const action = stringValue(result.action) ?? scalar(args.action)
  const outcome = stringValue(result.outcome) ?? 'unknown'
  return {
    title: `Avenor ${action} — ${outcome}`,
    output: stringValue(result.text) ?? output(undefined, 'message'),
    metadata: messageMetadata(result),
  }
}

export function formatGroupOutput(result: GroupResult, text?: string): RichToolResult {
  const rendered = renderGroup(result)
  return { title: `Avenor group — ${result.action}`, output: text || rendered.text, metadata: rendered.details }
}

export function formatPeersOutput(args: PeersArgs, result: PeersRouterResult): RichToolResult {
  const text = result.action === 'list'
    ? [result.text, renderPeerList(result.peers)].filter(part => part !== '').join('\n\n')
    : result.action === 'search'
      ? [result.text, renderPeerMatches(result.peers, result.matched_on ?? {}, result.search?.query ?? '', result.search?.repo ?? '', result.search?.harness ?? '', result.search?.node)].filter(part => part !== '').join('\n\n')
      : result.text
  return {
    title: `Avenor peers — ${result.action}`,
    output: text || output(undefined, 'peers'),
    metadata: peersDetails(result),
  }
}

export function formatEventsOutput(args: EventsArgs, result: { events: Array<Record<string, unknown>> }): RichToolResult {
  const runId = scalar(args.run_id)
  return {
    title: `${runId} — ${result.events.length} events`,
    output: output(eventsLines(result, args), 'events'),
    metadata: { ...result, run_id: args.run_id, count: result.events.length },
  }
}

export function formatInspectOutput(args: InspectArgs, result: InspectResult): RichToolResult {
  const record = result as unknown as RecordValue
  const status = result.status as unknown as RecordValue
  const runId = selected(record, 'run_id', args.run_id)
  const label = selected(record, 'label', undefined, runId)
  return {
    title: `${label} — ${selected(status, 'status')}`,
    output: output(inspectLines(result, args), 'inspect'),
    metadata: { ...result },
  }
}

export function formatShutdownOutput(args: ShutdownArgs, result: { ok: boolean; cleaned_up: string[] | null }): RichToolResult {
  return {
    title: 'Avenor — shut down',
    output: output(shutdownLines(result, args), 'shutdown'),
    metadata: {
      ...result,
      supervisor_id: args.supervisor_id,
      force: args.force ?? false,
    },
  }
}

type PromptArgs = { run_id?: string; prompt?: string; mode?: string; supervisor_id?: string }

export function formatPromptOutput(args: PromptArgs, result: {
  accepted: boolean
  run_id: string
  runtime_id: string
  mode: string
}): RichToolResult {
  const runId = stringValue(result.run_id) ?? scalar(args.run_id)
  const mode = stringValue(result.mode) ?? scalar(args.mode) ?? 'follow-up'
  const lines = [
    `Prompt accepted (${mode}).`,
    `Run: ${runId} (runtime ${scalar(result.runtime_id)})`,
    ...(args.supervisor_id ? [`Supervisor: ${scalar(args.supervisor_id)}`] : []),
  ]
  return {
    title: `${runId} — prompt sent (${mode})`,
    output: lines.join('\n'),
    metadata: {
      ...result,
      run_id: runId,
      mode,
      supervisor_id: args.supervisor_id,
    },
  }
}

export function formatKillOutput(args: { run_id?: string; supervisor_id?: string }, result: {
  killed: boolean
  run_id: string
  runtime_id?: string
}): RichToolResult {
  return {
    title: 'Avenor — kill run',
    output: output(killLines(result, args), 'kill'),
    metadata: {
      ...result,
      supervisor_id: args.supervisor_id,
    },
  }
}

function killLines(details: unknown, args: { run_id?: string; supervisor_id?: string }): string[] | undefined {
  const result = asRecord(details)
  if (!result || typeof result.killed !== 'boolean' || typeof result.run_id !== 'string') return undefined
  const requested = stringValue(args.run_id) ? scalar(args.run_id) : scalar(result.run_id)
  const runtimeId = stringValue(result.runtime_id) ? scalar(result.runtime_id) : 'unresolved'
  const supervisor = stringValue(args.supervisor_id) ? scalar(args.supervisor_id) : 'singleton'
  return [
    `Kill: ${result.killed ? 'terminated' : 'failed'}.`,
    `Run: ${requested} (runtime ${runtimeId})`,
    `Supervisor: ${supervisor} — still running, other runs unaffected.`,
    ...(!result.killed ? ['Warning: kill did not complete.', 'Guidance: check avenor_status for the run state.'] : []),
  ]
}

function controllerLeaderLine(leader: RecordValue | undefined): string {
  if (!leader) return 'Leader: none'
  const owner = leader.is_this_process === true ? 'this process' : `other owner (${scalar(leader.owner_id)})`
  const expires = selectedOptional(leader, 'expires_at')
  return `Leader: ${owner}${expires ? ` — lease expires ${expires}` : ''}`
}

function controllerListRow(controller: RecordValue): string {
  const leader = asRecord(controller.leader)
  const owner = leader
    ? leader.is_this_process === true ? 'this process' : `other owner (${scalar(leader.owner_id)})`
    : 'none'
  return `${selected(controller, 'controller_id')} — ${selected(controller, 'desired_state')} — leader: ${owner}`
}

function controllerStatusLines(details: unknown, args: WorkflowControllerStatusArgs): string[] | undefined {
  const status = asRecord(details)
  if (!status || !stringValue(status.controller_id) || !stringValue(status.desired_state)) return undefined
  const controllerId = selected(status, 'controller_id', args.controller_id)
  const desiredState = selected(status, 'desired_state')
  const inflight = numberValue(status.inflight) ?? 0
  const maxInflight = numberValue(status.max_inflight)
  const blocked = asRecord(status.capacity_blocked)
  const blockedDetail = blocked ? selectedOptional(blocked, 'detail') : undefined
  const lines = [
    `Controller: ${controllerId} — ${desiredState}`,
    controllerLeaderLine(asRecord(status.leader)),
  ]
  const candidates = numberValue(status.candidate_count)
  if (candidates !== undefined) lines.push(`Candidates: ${candidates} (advisory)`)
  lines.push(`In-flight: ${inflight}${maxInflight !== undefined ? ` of ${maxInflight}` : ''}`)
  const lastReconcile = selectedOptional(status, 'last_reconcile')
  if (lastReconcile) lines.push(`Last reconcile: ${lastReconcile}`)
  const lastOutcome = selectedOptional(status, 'last_outcome')
  if (lastOutcome) lines.push(`Last outcome: ${lastOutcome}`)
  if (blocked) lines.push(`Capacity blocked: ${selected(blocked, 'source')}${blockedDetail ? ` — ${blockedDetail}` : ''}`)
  const backoff = selectedOptional(status, 'dispatch_backoff_until')
  if (backoff) lines.push(`Dispatch backoff: ${backoff}`)
  const retryBackoff = selectedOptional(status, 'retry_backoff_until')
  if (retryBackoff) lines.push(`Retry backoff: ${retryBackoff}`)
  const diagnostics = asRecord(status.diagnostics)
  for (const [key, detail] of Object.entries(diagnostics ?? {})) {
    lines.push(`Diagnostic ${key}: ${optionalScalar(detail)}`)
  }
  const nextPoll = selectedOptional(status, 'next_poll_at')
  if (nextPoll) lines.push(`Next external poll: ${nextPoll}`)
  lines.push(
    desiredState === 'disabled'
      ? `Guidance: Run \`avenor workflow controller enable ${controllerId}\` to start dispatch and polling.`
      : `Guidance: Call avenor_workflow with action "controller_status" and no controller_id to review all controllers.`,
  )
  return lines
}

function controllerListLines(details: unknown): string[] | undefined {
  const result = asRecord(details)
  if (!result || !Array.isArray(result.controllers) || result.controllers.some(controller => !asRecord(controller))) return undefined
  const controllers = result.controllers.map(controller => controller as RecordValue)
  if (controllers.length === 0) return ['No workflow controllers configured.']
  return [
    `Workflow controllers — ${controllers.length}`,
    ...controllers.slice(0, STATUS_ROWS).map(controllerListRow),
    ...(controllers.length > STATUS_ROWS ? [itemMarker(controllers.length - STATUS_ROWS)] : []),
  ]
}

export function formatWorkflowControllerStatusOutput(args: WorkflowControllerStatusArgs, result: Record<string, unknown>): RichToolResult {
  const status = asRecord(result)
  const statusLines = controllerStatusLines(result, args)
  if (statusLines) {
    const controllerId = selected(status, 'controller_id', args.controller_id)
    return {
      title: `Workflow controller ${controllerId}`,
      output: output(statusLines, 'workflow controller status'),
      metadata: { ...result },
    }
  }
  const listLines = controllerListLines(result)
  if (listLines) {
    const controllers = Array.isArray(status?.controllers) ? (status!.controllers as unknown[]).length : 0
    return {
      title: `Avenor workflow controllers — ${controllers}`,
      output: output(listLines, 'workflow controller list'),
      metadata: { ...result },
    }
  }
  return {
    title: 'Avenor workflow controllers',
    output: output(undefined, 'workflow controller status'),
    metadata: { ...result },
  }
}
