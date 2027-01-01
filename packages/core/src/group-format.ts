// Pure group argument validation and rendering shared by the host surfaces.
import contract from '../../../schemas/group.input.json'
import repairsSchema from '../../../schemas/repairs.json'
import { quote, substitute } from './text.js'
import { ToolError, UNTRUSTED_INSTRUCTION, escapeXML } from './peer-format.js'
import type { GroupResult } from './types.js'

const repairs = (repairsSchema as unknown as { repairs: Record<string, string> }).repairs

function invalidRequest(action: string, detail: string): ToolError {
  const facts = { action: quote(action), detail }
  return new ToolError('invalid_request', substitute(repairs.invalid_request, facts), facts)
}

export function normalizeGroupKey(name: string): string {
  return name.toLowerCase()
}

export function validGroupName(name: string): boolean {
  return /^[A-Za-z0-9._-]{1,64}$/.test(name) && !['.', '..', 'all', 'members'].includes(normalizeGroupKey(name))
}

function object(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === 'object' && !Array.isArray(value)
}

export function prepareGroupArguments(input: unknown): Record<string, unknown> {
  if (!object(input)) throw invalidRequest('list', 'expected an object')
  const { action = 'list', message, ...fields } = input
  if (typeof action !== 'string') throw invalidRequest('', 'expected a string action')
  const invalid = (detail: string): never => { throw invalidRequest(action, detail) }
  const branch = contract.oneOf.find(b => b.properties.action.const === action)
  if (!branch) throw new ToolError('invalid_action', 'Expected list, join, leave, post, read, update or close.')
  for (const [key, value] of Object.entries(input)) {
    if (key === 'action') continue
    const rule = Object.hasOwn(branch.properties, key) && branch.properties[key as keyof typeof branch.properties]
    const valid = rule && 'type' in rule && (rule.type === 'integer'
      ? typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
      : rule.type === 'array' ? Array.isArray(value) && value.length <= 32 && value.every(v => typeof v === 'string')
      : typeof value === rule.type)
    if ((key === 'from' || key === 'query') && typeof value === 'string') {
      const normalized = key === 'query' ? value.replaceAll('\r\n', '\n') : value
      const check = key === 'query' ? normalized.replaceAll('\n', '').replaceAll('\t', '') : normalized
      if (new TextEncoder().encode(normalized).length > 256 || /[\p{Cc}\p{Cf}\p{Cs}\p{Zl}\p{Zp}]/u.test(check)) {
        return invalid(`invalid filter ${quote(key)}`)
      }
    }
    if (!valid) return invalid(`unexpected or invalid field ${quote(key)}`)
  }
  if (action !== 'list' && (typeof fields.group !== 'string' || !validGroupName(fields.group))) return invalid('a valid group name is required')
  if (fields.scope !== undefined && fields.scope !== 'hub' && fields.scope !== 'local' && !(action === 'list' && fields.scope === 'all')) return invalid('invalid scope')
  if (typeof fields.limit === 'number' && (fields.limit < 1 || fields.limit > 100)) return invalid('limit must be 1..100')
  if (action === 'update' && (fields.summary === undefined || fields.expected_version === undefined)) return invalid('summary and expected_version are required')
  if (action === 'post' && !message) return invalid('message is required')
  return input
}

type GroupPost = NonNullable<GroupResult['post']>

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
