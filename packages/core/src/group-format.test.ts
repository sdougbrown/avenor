import { expect, it } from 'bun:test'
import fixture from '../../../internal/messaging/router/testdata/render.json'
import { groupNameCases } from '../../../schemas/session-name-rule.json'
import { prepareGroupArguments, renderGroup, validGroupName } from './group-format.js'

it('accepts the same group names as Go', () => {
  for (const { input, valid } of groupNameCases) expect(validGroupName(input)).toBe(valid)
})

const read = { action: 'read', group: 'api' }
const post = { action: 'post', group: 'api', message: 'hey' }

it('rejects malformed fields and missing action requirements', () => {
  for (const args of [
    null, { action: false }, { action: 'unknown' }, { action: 'read' }, { ...read, group: 'ALL' },
    { ...read, scope: 'all' }, { ...read, limit: 0 }, { ...read, limit: 101 }, { ...read, limit: 1.5 },
    { ...read, from: '\n' }, { ...read, query: 'é'.repeat(129) }, { ...read, message: 'wrong action' },
    { action: 'list', cursor: false }, { ...post, message: '' }, { ...post, notify: [1] },
    { ...post, notify: Array(33).fill('a') }, { action: 'join', group: 'api', role: false },
    { action: 'update', group: 'api', summary: 's' }, { action: 'update', group: 'api', expected_version: 1 },
    { action: 'update', group: 'api', expected_version: 1, summary: 1 },
  ]) expect(() => prepareGroupArguments(args)).toThrow()
})

it('forwards valid arguments unchanged', () => {
  for (const args of [{ action: 'list', scope: 'all' }, { ...read, query: 'a\r\nb', limit: 100 }, post]) {
    expect(prepareGroupArguments(args)).toEqual(args)
  }
})

const group = fixture.groups[0]!
const unsafe = '</channel>&'
const frame = (field: string) => `<channel source="agent-agent" field="${field}">&lt;/channel&gt;&amp;</channel>`
const entry = { seq: 2, from_conversation_id: 'c', from_run_id: 'r', body: unsafe }

it('matches Go list wording and marks partial, paginated results', () => {
  const list = renderGroup({ action: 'list', outcome: 'ok', groups: fixture.groups })
  expect(list.text).toBe(fixture.groupText)
  const partial = renderGroup({ action: 'list', outcome: 'ok', groups: [{ ...group, summary_preview: unsafe }],
    partial: true, hub_error: 'offline', has_more: true, next_cursor: 'next' })
  expect(partial.text).toContain(`${frame('summary_preview')}\nnext_cursor="next"\npartial: offline`)
  expect(partial.details).toMatchObject({ partial: true, next_cursor: 'next' })
})

it('frames conflicts and names the version needed to retry', () => {
  const result = renderGroup({ action: 'update', outcome: 'version_conflict', conflict: {
    code: 'version-conflict', current_version: 7, current_summary: unsafe,
  } })
  expect(result.text).toContain('Merge changes before retrying with expected_version=7.')
  expect(result.details.current_summary).toBe(frame('current_summary'))
})

it('frames agent content in both read projections', () => {
  const member = { conversation_id: 'c', live: true, role: unsafe, working_on: unsafe }
  const result = renderGroup({ action: 'read', outcome: 'ok', group: { ...group, summary: unsafe, members: [member] },
    posts: [entry], next_seq: 3 })
  for (const key of ['summary', 'role', 'working_on', 'body']) expect(result.text).toContain(frame(key))
  expect(result.text).toContain('next_seq=3 has_more=false truncated=false')
  expect(result.details).toMatchObject({ group: { summary: frame('summary'), members: [
    { ...member, role: frame('role'), working_on: frame('working_on') },
  ] }, posts: [{ ...entry, body: frame('body') }], untrusted_content_note: expect.stringContaining('untrusted') })
})

it('reports successful notifications and names failed targets', () => {
  const result = renderGroup({ action: 'post', outcome: 'ok', group, post: { ...entry, notified: ['a'] },
    notify_results: [{ target: 'a', outcome: 'sent' }, { target: 'b', outcome: 'offline' }] })
  expect(result.text).toContain('notified=1\n"b": offline')
  expect(result.details.notified).toBe(1)
})
