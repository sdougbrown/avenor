import type {
  AgentToolResult,
  Theme,
  ToolRenderResultOptions,
} from '@earendil-works/pi-coding-agent'
import { Text } from '@earendil-works/pi-tui'
import { renderGroup, type GroupResult, extractEventText, isTerminalStatus } from '@dougbots/avenor-core'
import { clipText, sanitizeText } from './watch.js'
import { normalizePendingPermission } from './types.js'

export function renderGroupCall(args: Record<string, unknown>, theme: Theme): Text {
  return linesText([`avenor_group ${quoted(args.action ?? 'list')}${args.group ? ` ${quoted(args.group)}` : ''}`], theme)
}

export function renderGroupResult(result: ToolResult, options: ToolRenderResultOptions, theme: Theme): Text {
  const first = result.content[0]
  if (first?.type !== 'text') return linesText(['Group result unavailable.'], theme)
  const lines = sanitizeText(first.text).split('\n')
  return linesText(options.expanded ? lines : lines.slice(0, PREVIEW_LINES), theme)
}

export function formatGroupOutput(result: GroupResult) {
  const { text, details } = renderGroup(result)
  return { content: [{ type: 'text' as const, text }], details }
}

const FINAL_OUTPUT_CHARS = 600
const SCALAR_CHARS = 240
const EVENT_CHARS = 600
const PREVIEW_LINES = 12
const STATUS_ROWS = 12
const COLLECTION_ITEMS = 8
const INSPECT_ITEMS = 5
const CLEANUP_ITEMS = 8

type RecordValue = Record<string, unknown>
type ToolResult = AgentToolResult<unknown>

type StatusArgs = { run_id?: string; view?: string; supervisor_id?: string }
type ResultArgs = { run_id?: string; wait?: boolean; timeout?: string; supervisor_id?: string }
type InspectArgs = { run_id?: string; limit?: number; after_seq?: number; supervisor_id?: string }
type PermissionArgs = { run_id?: string; option_id?: string; request_id?: string; message?: string; supervisor_id?: string }
type MessageResumeArgs = {
  action?: string
  target?: string
  message?: string
  label?: string
  reply_to?: string
  message_id?: string
  payload?: unknown
}
type EventsArgs = { run_id?: string; types?: string[]; limit?: number; supervisor_id?: string }
type ShutdownArgs = { supervisor_id?: string; force?: boolean }
type WorkflowControllerStatusArgs = { controller_id?: string; supervisor_id?: string }
type WorkflowArgs = { action?: string; workflow_id?: string; controller_id?: string; supervisor_id?: string; gate_id?: string; node_id?: string; activation_id?: string; operation?: string }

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

function leadingClip(value: string, limit: number): { text: string; omitted?: number } {
  if (value.length <= limit) return { text: value }

  let prefixLength = Math.max(0, limit - characterMarker(value.length).length)
  for (let attempt = 0; attempt < 3; attempt++) {
    const omitted = value.length - prefixLength
    const nextPrefixLength = Math.max(0, limit - characterMarker(omitted).length)
    if (nextPrefixLength === prefixLength) break
    prefixLength = nextPrefixLength
  }

  // clipText supplies the existing Pi leading-clip and sanitization behavior.
  const clipped = clipText(value, Math.max(1, prefixLength + 1)) ?? ''
  const text = clipped.endsWith('…') ? clipped.slice(0, -1) : clipped.slice(0, prefixLength)
  return { text, omitted: value.length - text.length }
}

function scalar(value: unknown, fallback = 'unknown', limit = SCALAR_CHARS): string {
  const clean = cleanMultiline(typeof value === 'string' ? value : undefined)
  if (!clean) return fallback
  const oneLine = clean.replace(/[\r\n]+/g, ' ').replace(/\s+/g, ' ').trim()
  const clipped = leadingClip(oneLine, limit)
  return clipped.omitted === undefined ? clipped.text : `${clipped.text}${characterMarker(clipped.omitted)}`
}

function optionalScalar(value: unknown, limit = SCALAR_CHARS): string | undefined {
  const clean = cleanMultiline(typeof value === 'string' ? value : undefined)
  return clean ? scalar(clean, 'unknown', limit) : undefined
}

function preview(value: unknown, limit: number): string[] | undefined {
  const clean = cleanMultiline(value)
  if (!clean) return undefined
  const clipped = leadingClip(clean, limit)
  const lines = clipped.text.split('\n').slice(0, PREVIEW_LINES)
  const omittedLines = Math.max(0, clean.split('\n').length - lines.length)
  return [
    ...lines,
    ...(clipped.omitted === undefined ? [] : [characterMarker(clipped.omitted)]),
    ...(omittedLines === 0 ? [] : [lineMarker(omittedLines)]),
  ]
}

function quoted(value: unknown): string {
  const text = scalar(value)
  return `"${text.replaceAll('\\', '\\\\').replaceAll('"', '\\"')}"`
}

function optionalQuoted(value: unknown): string | undefined {
  return stringValue(value) ? quoted(value) : undefined
}

function optionalNumber(value: unknown): string | undefined {
  return numberValue(value) === undefined ? undefined : String(numberValue(value))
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

function linesText(lines: string[], theme: Theme): Text {
  const text = lines
    .map((line, index) => theme.fg(index === 0 ? 'toolTitle' : 'muted', index === 0 ? theme.bold(line) : line))
    .join('\n')
  return new Text(text, 0, 0)
}

function fallback(tool: string): string[] {
  return [
    `Avenor ${tool} result unavailable.`,
    'Retry the tool or use avenor_status/avenor_inspect.',
  ]
}

function partial(result: ToolResult): string[] {
  const details = asRecord(result.details)
  const label = optionalScalar(details?.label)
  const status = optionalScalar(details?.status)
  if (label && status) return [`Working: ${label} — ${status}`]
  if (status) return [`Working: ${status}`]
  if (label) return [`Working: ${label}`]

  const content = (result as { content?: Array<{ text?: unknown }> }).content?.[0]?.text
  const firstLine = typeof content === 'string'
    ? content.split(/\r?\n/).find(line => line.trim())
    : undefined
  if (firstLine) {
    const clean = scalar(firstLine, '', SCALAR_CHARS)
    if (clean && !clean.startsWith('{') && !clean.startsWith('[')) return [`Working: ${clean}`]
  }
  return ['Working…']
}

function permission(record: RecordValue | undefined): RecordValue | undefined {
  if (!record) return undefined
  const normalized = normalizePendingPermission(record)
  if (normalized) return normalized as unknown as RecordValue
  return asRecord(record.pending_permission)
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
  return `${prefix}${rows ? ` ${rows}` : ''}${omitted > 0 ? `${rows ? ' ' : ' '}${itemMarker(omitted)}` : ''}`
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
    const value = key === 'latest_seq'
      ? optionalNumber(status[key])
      : selectedOptional(status, key)
    return value === undefined ? [] : [`${label}: ${value}`]
  })
}

function statusLines(details: unknown, args: StatusArgs, expanded: boolean): string[] | undefined {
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
    if (!expanded) return lines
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
  const lines = [
    `Status: ${label} — ${state}`,
    `Run: ${runId}`,
    ...(pending ? [`Permission: ${selected(pending, 'description')}`, optionLine('Options:', options)] : []),
    ...(status.final_output_truncated === true
      ? [`Warning: final output preview is truncated; call avenor_result with run_id "${runId}".`]
      : []),
    ...(finalPreview ? ['Final output:', ...finalPreview] : ['Final output: unavailable.']),
    guidance(state, pending, runId),
  ]
  return expanded ? [...lines, ...statusExpanded(status)] : lines
}

function resultLines(details: unknown, args: ResultArgs, expanded: boolean): string[] | undefined {
  const result = asRecord(details)
  if (!hasStatusIdentity(result)) return undefined
  const runId = selected(result, 'run_id', args.run_id)
  const label = selected(result, 'label', undefined, runId)
  const state = selected(result, 'status')
  const pending = permission(result)
  const finalPreview = preview(result.output, FINAL_OUTPUT_CHARS)
  const lines = [
    `Result: ${label} — ${state}`,
    `Run: ${runId}`,
    ...(result.timed_out === true ? ['Warning: wait timed out; the run is still active.'] : []),
    ...(result.backgrounded === true
      ? ['The wait was backgrounded; the run keeps going and its completion is delivered automatically.']
      : []),
    ...(pending ? [`Permission: ${selected(pending, 'description')}`] : []),
    result.backgrounded === true && !pending
      ? 'Guidance: The final result is delivered automatically; end your turn instead of re-polling.'
      : guidance(state, pending, runId),
    ...(result.output_truncated === true
      ? [stringValue(result.output_event_path)
        ? `Warning: final output may be truncated; retry avenor_result or read the durable event path "${scalar(result.output_event_path)}".`
        : `Warning: final output may be truncated; call avenor_events with run_id "${runId}".`]
      : []),
    ...(finalPreview ? ['Final output:', ...finalPreview] : ['Final output: unavailable.']),
  ]
  if (!expanded) return lines
  const session = selectedOptional(result, 'session_id')
  const stopReason = selectedOptional(result, 'stop_reason')
  return [...lines, ...(session ? [`Session: ${session}`] : []), ...(stopReason ? [`Stop reason: ${stopReason}`] : [])]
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

function messageLines(details: unknown, args: MessageResumeArgs): string[] | undefined {
  const result = asRecord(details)
  if (!result) return undefined
  const action = selectedOptional(result, 'action') ?? stringValue(args.action) ?? 'tell'
  if (action === 'resume') {
    const runId = selected(result, 'run_id', args.target)
    const label = selected(result, 'label', args.label, runId)
    if (!stringValue(runId) || !stringValue(label)) return undefined
    return [
      `Resume: ${label} — dispatched.`,
      `Source run: ${scalar(args.target)}`,
      `Run: ${runId}`,
      `Label: ${label}`,
      `Guidance: Call avenor_status with run_id "${runId}".`,
    ]
  }
  const outcome = selectedOptional(result, 'outcome') ?? 'done'
  const verb = action.charAt(0).toUpperCase() + action.slice(1)
  const lines = [`${verb}: ${outcome}.`]
  const text = selectedOptional(result, 'text')
  if (text) lines.push(scalar(text))
  const messageId = selectedOptional(result, 'message_id')
    ?? stringValue(args.reply_to)
    ?? stringValue(args.message_id)
  if (messageId) lines.push(`Message: ${scalar(messageId)}`)
  const reply = selectedOptional(result, 'reply')
  if (action === 'ask' && reply) lines.push(`Reply: ${scalar(reply)}`)
  const target = selectedOptional(result, 'label') ?? (action === 'reply' ? undefined : stringValue(args.target))
  if (target) lines.push(`Target: ${scalar(target)}`)
  return lines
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

function eventsLines(details: unknown, args: EventsArgs, expanded: boolean): string[] | undefined {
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
  if (!expanded) {
    lines.push(`Preview: ${eventRow(events[0])}`)
    if (events.length > 1) lines.push(itemMarker(events.length - 1))
    return lines
  }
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

function inspectLines(details: unknown, args: InspectArgs, expanded: boolean): string[] | undefined {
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
  const lines = [
    `Inspect: ${label} — ${state}`,
    `Run: ${runId}`,
    `Counts: transcript=${transcript.length}, tools=${tools.length}, live_tools=${liveTools.length}, permissions=${permissions.length}`,
    ...(finalPreview ? ['Final output:', ...finalPreview] : ['Final output: unavailable.']),
    `Guidance: Call avenor_events with run_id "${runId}" for raw events.`,
  ]
  if (!expanded) return lines
  return [
    ...lines,
    ...inspectGroup('Transcript', transcript, inspectTranscriptRow),
    ...inspectGroup('Tools', tools, value => inspectToolRow('Tool', value)),
    ...inspectGroup('Live tools', liveTools, value => inspectToolRow('Live tool', value)),
    ...inspectGroup('Permissions', permissions, inspectPermissionRow),
  ]
}

function shutdownLines(details: unknown, args: ShutdownArgs, expanded: boolean): string[] | undefined {
  const result = asRecord(details)
  if (!result || typeof result.ok !== 'boolean') return undefined
  const paths = Array.isArray(result.cleaned_up)
    ? result.cleaned_up.filter((path): path is string => typeof path === 'string')
    : []
  const supervisor = stringValue(args.supervisor_id) ? scalar(args.supervisor_id) : 'singleton'
  const lines = [
    `Avenor shutdown: ${result.ok ? 'succeeded' : 'failed'}.`,
    `Supervisor: ${supervisor}`,
    `Mode: ${args.force === true ? 'force' : 'graceful'}`,
    paths.length > 0 ? `Cleanup: ${paths.length} paths` : 'Cleanup: none',
    ...(!result.ok ? ['Warning: shutdown did not complete.', 'Guidance: retry avenor_shutdown.'] : []),
  ]
  if (!expanded) return lines
  return [
    ...lines,
    ...paths.slice(0, CLEANUP_ITEMS).map(path => `Cleanup path: ${scalar(path)}`),
    ...(paths.length > CLEANUP_ITEMS ? [itemMarker(paths.length - CLEANUP_ITEMS)] : []),
  ]
}

function controllerLeaderLine(leader: RecordValue | undefined): string {
  if (!leader) return 'Leader: none'
  const owner = leader.is_this_process === true ? 'this process' : `other owner (${scalar(leader.owner_id)})`
  const expires = optionalScalar(leader.expires_at)
  return `Leader: ${owner}${expires ? ` — lease expires ${expires}` : ''}`
}

function controllerStatusLines(details: unknown, args: WorkflowControllerStatusArgs, expanded: boolean): string[] | undefined {
  const status = asRecord(details)
  if (!status || !stringValue(status.controller_id) || !stringValue(status.desired_state)) return undefined
  const controllerId = selected(status, 'controller_id', args.controller_id)
  const desiredState = selected(status, 'desired_state')
  const inflight = numberValue(status.inflight) ?? 0
  const maxInflight = numberValue(status.max_inflight)
  const blocked = asRecord(status.capacity_blocked)
  const blockedDetail = blocked ? optionalScalar(blocked.detail) : undefined
  const lines = [
    `Controller: ${controllerId} — ${desiredState}`,
    controllerLeaderLine(asRecord(status.leader)),
  ]
  const candidates = numberValue(status.candidate_count)
  if (candidates !== undefined) lines.push(`Candidates: ${candidates} (advisory)`)
  lines.push(`In-flight: ${inflight}${maxInflight !== undefined ? ` of ${maxInflight}` : ''}`)
  const lastReconcile = optionalScalar(status.last_reconcile)
  if (lastReconcile) lines.push(`Last reconcile: ${lastReconcile}`)
  const lastOutcome = optionalScalar(status.last_outcome)
  if (lastOutcome) lines.push(`Last outcome: ${lastOutcome}`)
  if (blocked) lines.push(`Capacity blocked: ${selected(blocked, 'source')}${blockedDetail ? ` — ${blockedDetail}` : ''}`)
  const backoff = optionalScalar(status.dispatch_backoff_until)
  if (backoff) lines.push(`Dispatch backoff: ${backoff}`)
  const retryBackoff = optionalScalar(status.retry_backoff_until)
  if (retryBackoff) lines.push(`Retry backoff: ${retryBackoff}`)
  const diagnostics = asRecord(status.diagnostics)
  for (const [key, detail] of Object.entries(diagnostics ?? {})) {
    lines.push(`Diagnostic ${key}: ${optionalScalar(detail)}`)
  }
  const nextPoll = optionalScalar(status.next_poll_at)
  if (nextPoll) lines.push(`Next external poll: ${nextPoll}`)
  lines.push(
    desiredState === 'disabled'
      ? `Guidance: Run \`avenor workflow controller enable ${controllerId}\` to start dispatch and polling.`
      : `Guidance: Call avenor_workflow with action "controller_status" and no controller_id to review all controllers.`,
  )
  if (!expanded) return lines
  const supervisor = stringValue(args.supervisor_id) ? scalar(args.supervisor_id) : 'singleton'
  return [
    ...lines,
    `Supervisor: ${supervisor}`,
    ...(maxInflight !== undefined ? [`Max in-flight: ${maxInflight}`] : []),
    ...optionalNumber(status.revision) !== undefined ? [`Revision: ${optionalNumber(status.revision)}`] : [],
    ...optionalNumber(status.owner_epoch) !== undefined ? [`Owner epoch: ${optionalNumber(status.owner_epoch)}`] : [],
  ]
}

function controllerListLines(details: unknown, args: WorkflowControllerStatusArgs, expanded: boolean): string[] | undefined {
  const result = asRecord(details)
  if (!result || !Array.isArray(result.controllers) || result.controllers.some(controller => !asRecord(controller))) return undefined
  const controllers = result.controllers.map(controller => controller as RecordValue)
  const supervisor = stringValue(args.supervisor_id) ? scalar(args.supervisor_id) : 'singleton'
  if (controllers.length === 0) return ['No workflow controllers configured.']
  const displayed = controllers.slice(0, STATUS_ROWS)
  const lines = [
    `Workflow controllers — ${controllers.length}`,
    ...displayed.map(controllerListRow),
    ...(controllers.length > displayed.length ? [itemMarker(controllers.length - displayed.length)] : []),
  ]
  if (!expanded) return lines
  for (const controller of displayed) {
    const leader = asRecord(controller.leader)
    const ownerEpoch = leader ? numberValue(leader.owner_epoch) : undefined
    lines.push(
      `${selected(controller, 'controller_id')}:`,
      controllerLeaderLine(leader),
      ...(ownerEpoch !== undefined ? [`Owner epoch: ${ownerEpoch}`] : []),
    )
  }
  return lines
}

function controllerListRow(controller: RecordValue): string {
  const leader = asRecord(controller.leader)
  const owner = leader
    ? leader.is_this_process === true ? 'this process' : `other owner (${scalar(leader.owner_id)})`
    : 'none'
  return `${selected(controller, 'controller_id')} — ${selected(controller, 'desired_state')} — leader: ${owner}`
}

function render(tool: string, result: ToolResult, options: ToolRenderResultOptions, theme: Theme, build: () => string[] | undefined): Text {
  try {
    const lines = options.isPartial ? partial(result) : build() ?? fallback(tool)
    return linesText(lines, theme)
  } catch {
    return new Text(fallback(tool).join('\n'), 0, 0)
  }
}

export function renderStatusCall(args: StatusArgs, theme: Theme): Text {
  const pieces = stringValue(args.run_id)
    ? [`avenor_status run_id ${quoted(args.run_id)}`]
    : ['avenor_status (all runs)']
  const view = optionalQuoted(args.view)
  const supervisor = optionalQuoted(args.supervisor_id)
  if (view) pieces.push(`view ${view}`)
  if (supervisor) pieces.push(`supervisor_id ${supervisor}`)
  return linesText([pieces.join(' ')], theme)
}

export function renderResultCall(args: ResultArgs, theme: Theme): Text {
  const pieces = [`avenor_result run_id ${quoted(args.run_id)}`]
  if (args.wait !== undefined) pieces.push(`wait=${args.wait}`)
  const timeout = optionalQuoted(args.timeout)
  const supervisor = optionalQuoted(args.supervisor_id)
  if (timeout) pieces.push(`timeout ${timeout}`)
  if (supervisor) pieces.push(`supervisor_id ${supervisor}`)
  return linesText([pieces.join(' ')], theme)
}

export function renderInspectCall(args: InspectArgs, theme: Theme): Text {
  const pieces = [`avenor_inspect run_id ${quoted(args.run_id)}`]
  const limit = optionalNumber(args.limit)
  const afterSequence = optionalNumber(args.after_seq)
  const supervisor = optionalQuoted(args.supervisor_id)
  if (limit) pieces.push(`limit=${limit}`)
  if (afterSequence) pieces.push(`after_seq=${afterSequence}`)
  if (supervisor) pieces.push(`supervisor_id ${supervisor}`)
  return linesText([pieces.join(' ')], theme)
}

export function renderAnswerPermissionCall(args: PermissionArgs, theme: Theme): Text {
  const pieces = [
    `avenor_answer_permission run_id ${quoted(args.run_id)}`,
    `option_id ${quoted(args.option_id)}`,
  ]
  const request = optionalQuoted(args.request_id)
  const message = optionalQuoted(args.message)
  const supervisor = optionalQuoted(args.supervisor_id)
  if (request) pieces.push(`request_id ${request}`)
  if (message) pieces.push(`message ${message}`)
  if (supervisor) pieces.push(`supervisor_id ${supervisor}`)
  return linesText([pieces.join(' ')], theme)
}

export function renderMessageResumeCall(args: MessageResumeArgs, theme: Theme): Text {
  const action = stringValue(args.action) || 'tell'
  const pieces = [`avenor_message action ${quoted(action)}`]
  if (action === 'reply') {
    pieces.push(`reply_to ${quoted(args.reply_to)}`, `message ${quoted(args.message)}`)
  } else if (action === 'withdraw') {
    pieces.push(`message_id ${quoted(args.message_id)}`)
  } else if (action === 'control_reply') {
    pieces.push(`target ${quoted(args.target)}`)
    if (args.payload !== undefined) pieces.push(`payload ${quoted(JSON.stringify(args.payload))}`)
  } else {
    pieces.push(`target ${quoted(args.target)}`, `message ${quoted(args.message)}`)
    if (action === 'resume') {
      const label = optionalQuoted(args.label)
      if (label) pieces.push(`label ${label}`)
    }
  }
  return linesText([pieces.join(' ')], theme)
}

export function renderEventsCall(args: EventsArgs, theme: Theme): Text {
  const pieces = [`avenor_events run_id ${quoted(args.run_id)}`]
  if (Array.isArray(args.types)) {
    const shown = args.types.slice(0, COLLECTION_ITEMS).map(quoted).join(', ')
    pieces.push(`types=[${shown}]${args.types.length > COLLECTION_ITEMS ? ` ${itemMarker(args.types.length - COLLECTION_ITEMS)}` : ''}`)
  }
  const limit = optionalNumber(args.limit)
  const supervisor = optionalQuoted(args.supervisor_id)
  if (limit) pieces.push(`limit=${limit}`)
  if (supervisor) pieces.push(`supervisor_id ${supervisor}`)
  return linesText([pieces.join(' ')], theme)
}

export function renderShutdownCall(args: ShutdownArgs, theme: Theme): Text {
  const pieces = ['avenor_shutdown']
  const supervisor = optionalQuoted(args.supervisor_id)
  if (supervisor) pieces.push(`supervisor_id ${supervisor}`)
  if (args.force !== undefined) pieces.push(`force=${args.force}`)
  return linesText([pieces.join(' ')], theme)
}

export function renderStatusResult(result: ToolResult, options: ToolRenderResultOptions, theme: Theme, args: StatusArgs): Text {
  return render('status', result, options, theme, () => statusLines(result.details, args, options.expanded))
}

export function renderResultResult(result: ToolResult, options: ToolRenderResultOptions, theme: Theme, args: ResultArgs): Text {
  return render('result', result, options, theme, () => resultLines(result.details, args, options.expanded))
}

export function renderInspectResult(result: ToolResult, options: ToolRenderResultOptions, theme: Theme, args: InspectArgs): Text {
  return render('inspect', result, options, theme, () => inspectLines(result.details, args, options.expanded))
}

export function renderAnswerPermissionResult(result: ToolResult, options: ToolRenderResultOptions, theme: Theme, args: PermissionArgs): Text {
  return render('answer_permission', result, options, theme, () => permissionLines(result.details, args))
}

export function renderMessageResumeResult(result: ToolResult, options: ToolRenderResultOptions, theme: Theme, args: MessageResumeArgs): Text {
  return render('message', result, options, theme, () => messageLines(result.details, args))
}

export function renderEventsResult(result: ToolResult, options: ToolRenderResultOptions, theme: Theme, args: EventsArgs): Text {
  return render('events', result, options, theme, () => eventsLines(result.details, args, options.expanded))
}

export function renderShutdownResult(result: ToolResult, options: ToolRenderResultOptions, theme: Theme, args: ShutdownArgs): Text {
  return render('shutdown', result, options, theme, () => shutdownLines(result.details, args, options.expanded))
}

export function renderWorkflowCall(args: WorkflowArgs, theme: Theme): Text {
  const pieces = [`avenor_workflow action ${quoted(args.action)}`]
  // The action's identifying fields, so two gate decisions or completions in
  // one transcript are distinguishable.
  for (const name of ['workflow_id', 'controller_id', 'node_id', 'gate_id', 'activation_id', 'operation'] as const) {
    const value = stringValue(args[name])
    if (value) pieces.push(`${name} ${quoted(value)}`)
  }
  const supervisor = optionalQuoted(args.supervisor_id)
  if (supervisor) pieces.push(`supervisor_id ${supervisor}`)
  return linesText([pieces.join(' ')], theme)
}

/**
 * The workflow actions other than controller_status return the control
 * method's result object unchanged, and their shapes differ per action. The
 * renderer shows that object as JSON: a preview when collapsed, the whole
 * object when expanded.
 */
function workflowLines(details: unknown, expanded: boolean): string[] | undefined {
  if (details === undefined || details === null) return undefined
  const json = JSON.stringify(details, null, 2)
  if (!json) return undefined
  const lines = json.split('\n')
  if (expanded || lines.length <= STATUS_ROWS) return lines
  return [...lines.slice(0, STATUS_ROWS), lineMarker(lines.length - STATUS_ROWS)]
}

export function renderWorkflowResult(result: ToolResult, options: ToolRenderResultOptions, theme: Theme, args: WorkflowArgs): Text {
  if (args.action === 'controller_status') {
    return render('workflow controller status', result, options, theme, () =>
      controllerStatusLines(result.details, args, options.expanded) ?? controllerListLines(result.details, args, options.expanded))
  }
  return render('workflow', result, options, theme, () => workflowLines(result.details, options.expanded))
}

