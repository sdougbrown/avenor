import contract from '../../../schemas/group.input.json'
import { escapeXML, ToolError, UNTRUSTED_INSTRUCTION } from './message.js'
import { quote } from './text.js'

export type GroupAction = 'list' | 'join' | 'leave' | 'post' | 'read' | 'update' | 'close'
export interface GroupRequest {
  action: Exclude<GroupAction, 'post' | 'update'> | 'posts' | 'summary'
  group?: string
  scope?: 'hub' | 'local' | 'all'
  limit?: number
  cursor?: string
  include_closed?: boolean
  after_seq?: number
  role?: string
  summary?: string
  expected_version?: number
  body?: string
  notify?: string[]
  notify_members?: boolean
  node?: string
  reason?: string
}
export interface GroupProvider {
  group(request: GroupRequest): Promise<unknown>
}
export interface GroupConflict {
  code: 'version-conflict'
  current_version: number
  current_summary: string
  summary_updated_by?: string
  summary_updated_at?: number
}
interface GroupRow {
  name: string
  scope: string
  summary_version: number
  closed_at?: number
  post_count: number
}
interface GroupPost {
  seq: number
  from_conversation_id: string
  from_run_id: string
  body: string
  notified?: string[]
}
export interface GroupResult {
  action: GroupAction
  outcome: 'ok' | 'version_conflict'
  conflict?: GroupConflict
  groups?: (GroupRow & { member_count: number; summary_preview?: string })[]
  has_more?: boolean
  next_cursor?: string
  partial?: boolean
  hub_error?: string
  group?: GroupRow & {
    summary?: string
    members?: { conversation_id: string; label?: string; run_id?: string; live: boolean; role?: string; working_on?: string }[]
  }
  posts?: GroupPost[]
  next_seq?: number
  truncated?: boolean
  left?: boolean
  reason?: string
  post?: GroupPost
  notify_results?: { target: string; outcome: string }[]
}

export function normalizeGroupKey(name: string): string { return name.toLowerCase() }
export function validGroupName(name: string): boolean {
  return /^[A-Za-z0-9._-]{1,64}$/.test(name) && !['.', '..', 'all', 'members'].includes(normalizeGroupKey(name))
}

function object(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === 'object' && !Array.isArray(value)
}

function admit(input: unknown) {
  const invalid = (detail: string): never => { throw new ToolError('invalid_request', detail) }
  if (!object(input)) return invalid('expected an object')
  const { action = 'list', message, ...fields } = input
  if (typeof action !== 'string') return invalid('expected a string action')
  const branch = contract.oneOf.find(b => b.properties.action.const === action)
  if (!branch) throw new ToolError('invalid_action', 'Expected list, join, leave, post, read, update or close.')
  for (const [key, value] of Object.entries(input)) {
    if (key === 'action') continue
    const rule = Object.hasOwn(branch.properties, key) && branch.properties[key as keyof typeof branch.properties]
    const valid = rule && 'type' in rule && (rule.type === 'integer'
      ? typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
      : rule.type === 'array' ? Array.isArray(value) && value.length <= 32 && value.every(v => typeof v === 'string')
      : typeof value === rule.type)
    if (!valid) return invalid(`unexpected or invalid field ${quote(key)}`)
  }
  if (action !== 'list' && (typeof fields.group !== 'string' || !validGroupName(fields.group))) return invalid('a valid group name is required')
  if (fields.scope !== undefined && fields.scope !== 'hub' && fields.scope !== 'local' && !(action === 'list' && fields.scope === 'all')) return invalid('invalid scope')
  if (typeof fields.limit === 'number' && (fields.limit < 1 || fields.limit > 100)) return invalid('limit must be 1..100')
  if (action === 'update' && (fields.summary === undefined || fields.expected_version === undefined)) return invalid('summary and expected_version are required')
  if (action === 'post' && !message) return invalid('message is required')
  const wire = action === 'post' ? 'posts' : action === 'update' ? 'summary' : action
  return { action: action as GroupAction, request: { ...fields, action: wire, ...(message ? { body: message } : {}) } as GroupRequest }
}

export async function executeGroup(provider: Partial<GroupProvider>, input: unknown): Promise<GroupResult> {
  const { action, request } = admit(input)
  if (!provider.group) throw new ToolError('refused', 'Group calls require a bound broker peer.')
  let res: unknown
  try {
    res = await provider.group(request)
  } catch (error) {
    if (error instanceof ToolError) throw error
    throw new ToolError('refused', error instanceof Error ? error.message : String(error))
  }
  if (object(res) && res.code === 'version-conflict' && typeof res.current_version === 'number' && typeof res.current_summary === 'string') {
    return { action, outcome: 'version_conflict', conflict: res as unknown as GroupConflict }
  }
  const rows = (v: unknown) => Array.isArray(v) && v.every(object)
  if (!object(res) || (action === 'list' ? !rows(res.groups) : !object(res.group) || (res.group.members != null && !rows(res.group.members))) ||
      (action === 'post' && !object(res.post)) || (res.posts != null && !rows(res.posts)) || (res.notify_results != null && !rows(res.notify_results))) {
    throw new ToolError('invalid_response', 'Invalid group response.')
  }
  return { ...res, action, outcome: 'ok', conflict: undefined }
}

export function renderGroup(res: GroupResult) {
  const { action, outcome, conflict, group } = res
  const details: Record<string, unknown> = { action, outcome }
  let text = `${action}: ${outcome}`
  function frame(field: string, value = '') {
    if (!value) return ''
    const block = `<channel source="agent-agent" field="${field}">${escapeXML(value)}</channel>`
    details.untrusted_content_note = UNTRUSTED_INSTRUCTION
    text += `\n${block}`
    return block
  }
  function post(p: GroupPost) {
    text += `\npost seq=${p.seq ?? 0} from=${quote(p.from_conversation_id ?? '')} run=${quote(p.from_run_id ?? '')}`
    return { ...p, body: frame('body', p.body) }
  }
  if (conflict) {
    const { current_version, summary_updated_by = '', summary_updated_at = 0 } = conflict
    text += ` current_version=${current_version} summary_updated_by=${quote(summary_updated_by)} summary_updated_at=${summary_updated_at}. Merge changes before retrying with expected_version=${current_version}.`
    Object.assign(details, { current_version, summary_updated_by, summary_updated_at, current_summary: frame('current_summary', conflict.current_summary) })
  } else if (action === 'list') {
    details.groups = res.groups?.map(g => {
      text += `\n${g.name} (${g.scope}) members=${g.member_count ?? 0} posts=${g.post_count ?? 0} summary_version=${g.summary_version ?? 0} closed=${!!g.closed_at}`
      return g.summary_preview ? { ...g, summary_preview: frame('summary_preview', g.summary_preview) } : g
    })
    details.has_more = !!res.has_more
    details.next_cursor = res.next_cursor ?? ''
    if (res.has_more) text += `\nnext_cursor=${quote(res.next_cursor ?? '')}`
    if (res.partial) {
      details.partial = true
      details.hub_error = res.hub_error ?? ''
      text += `\npartial: ${details.hub_error}`
    }
  } else if (group) {
    text += ` ${group.name ?? ''} (${group.scope ?? ''}) summary_version=${group.summary_version ?? 0} closed=${!!group.closed_at}`
    const g = { ...group }
    if (g.summary) g.summary = frame('summary', g.summary)
    if (g.members) g.members = g.members.map(member => {
      const m = { ...member }
      text += `\nmember ${quote(m.conversation_id ?? '')} ${quote(m.label ?? '')} run=${quote(m.run_id ?? '')} live=${!!m.live}`
      if (m.role) m.role = frame('role', m.role)
      if (m.working_on) m.working_on = frame('working_on', m.working_on)
      return m
    })
    details.group = g
    if (action === 'read') {
      details.posts = res.posts?.map(post) ?? null
      details.next_seq = res.next_seq ?? 0
      details.has_more = !!res.has_more
      details.truncated = !!res.truncated
      text += `\nnext_seq=${details.next_seq} has_more=${details.has_more} truncated=${details.truncated}`
    } else if (action === 'leave') {
      details.left = !!res.left
      text += `\nleft=${details.left}`
    } else if (action === 'close' && res.reason) {
      details.reason = frame('reason', res.reason)
    } else if (action === 'post' && res.post) {
      details.post = post(res.post)
      details.notified = res.post.notified?.length ?? 0
      details.notify_results = res.notify_results ?? null
      text += `\nnotified=${details.notified}`
      for (const n of res.notify_results ?? []) if (n.outcome !== 'sent') text += `\n${quote(n.target)}: ${n.outcome}`
    }
  }
  if (details.untrusted_content_note) text += `\n\n${UNTRUSTED_INSTRUCTION}`
  return { details, text }
}

export function groupContent(result: GroupResult) { return renderGroup(result).text }
export function groupDetails(result: GroupResult) { return renderGroup(result).details }
