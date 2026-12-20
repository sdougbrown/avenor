import { expect, test } from 'bun:test'
import contract from '../../../schemas/group.input.json'
import flat from '../../../schemas/group.input.flat.json'
import names from '../../../schemas/session-name-rule.json'
import { createBrokerChildBroker, decodePeerRecords } from './broker-http.js'
import { executeGroup, groupContent, groupDetails, normalizeGroupKey, validGroupName } from './group.js'
import { peersDetails, renderPeerList } from './message.js'

test('group names and flat fields follow the shared fixtures', () => {
  for (const c of names.groupNameCases) expect(validGroupName(c.input)).toBe(c.valid)
  expect(normalizeGroupKey('API_v2.sync')).toBe('api_v2.sync')
  expect(contract.oneOf.map(b => b.properties.action.const)).toEqual(flat.properties.action.enum)
  const keys = new Set(contract.oneOf.flatMap(b => Object.keys(b.properties)))
  expect([...keys].sort()).toEqual(Object.keys(flat.properties).sort())
})

test('rejects invalid requests before contacting the broker', async () => {
  for (const input of [null, { group: 'x' }, { limit: 101 }, { cursor: false }, { action: 'read', group: 'x', scope: 'all' },
    { action: 'join', group: 'members' }, { action: 'post', group: 'x', message: 'x', notify: [null] },
    { action: 'update', group: 'x', summary: '' }, { action: 'close', group: 'x', role: '' }]) {
    await expect(executeGroup({}, input)).rejects.toMatchObject({ code: 'invalid_request' })
  }
})

test('malformed successes are not empty lists or successful mutations', async () => {
  for (const body of [null, {}, { groups: null }, { groups: [null] }]) {
    await expect(executeGroup({ group: async () => body }, {})).rejects.toMatchObject({ code: 'invalid_response' })
  }
  await expect(executeGroup({ group: async () => ({ group: {} }) }, { action: 'post', group: 'x', message: 'hi' })).rejects.toMatchObject({ code: 'invalid_response' })
})

test('group HTTP actions preserve peer content, conflict metadata and explicit CAS retry', async () => {
  const calls: string[] = []
  const group = { name: 'X', scope: 'hub', summary: '<peer>', summary_version: 2,
    members: [{ conversation_id: 'c', role: '<review>', working_on: '<task>', live: true }] }
  const post = { body: '<hello>', seq: 1, from_conversation_id: 'c', from_run_id: 'r' }
  const server = Bun.serve({ hostname: '127.0.0.1', port: 0, async fetch(req) {
    const url = new URL(req.url)
    calls.push(`${req.method} ${url.pathname}${url.search}`)
    if (req.method === 'GET') {
      if (req.headers.get('X-Avenor-Run-Token') !== 'tok') return new Response(null, { status: 401 })
      return Response.json(url.pathname === '/groups' ? { groups: [{ ...group, summary_preview: '<preview>' }] } : { group, posts: [post], next_seq: 1 })
    }
    const body = await req.json() as Record<string, unknown>
    if (body.run_id !== 'r' || body.token !== 'tok') return new Response(null, { status: 401 })
    if (url.pathname.endsWith('/summary')) {
      if (body.expected_version !== group.summary_version) return Response.json({ code: 'version-conflict', current_version: 2,
        current_summary: group.summary, summary_updated_by: 'peer', summary_updated_at: 123 }, { status: 409 })
      group.summary_version++
      group.summary = String(body.summary)
    }
    return Response.json({ group, post: { ...post, body: body.body }, reason: body.reason, left: true })
  } })
  try {
    const broker = createBrokerChildBroker({ brokerUrl: server.url.origin, runId: 'r', token: 'tok' })
    const call = (action: string, fields = {}) => executeGroup(broker, { action, group: 'X', ...fields })
    const list = await executeGroup(broker, { scope: 'all' })
    expect(groupContent(list)).toContain('field="summary_preview">&lt;preview&gt;</channel>')
    expect(groupContent(await call('join', { role: 'review' }))).toContain('field="summary"')
    expect(groupContent(await call('post', { message: '<hello>' }))).toContain('field="body">&lt;hello&gt;')
    const conflict = await call('update', { summary: 'mine', expected_version: 1 })
    expect(groupDetails(conflict)).toMatchObject({ outcome: 'version_conflict', current_version: 2, summary_updated_by: 'peer',
      summary_updated_at: 123, current_summary: '<channel source="agent-agent" field="current_summary">&lt;peer&gt;</channel>' })
    expect(groupContent(conflict)).toContain('Merge changes before retrying with expected_version=2.')
    const read = await call('read')
    const text = groupContent(read)
    const details = groupDetails(read)
    for (const field of ['summary', 'role', 'working_on', 'body']) expect(text).toContain(`field="${field}"`)
    expect(JSON.stringify(details)).not.toContain('<task>')
    expect(text.match(/IMPORTANT:/g)).toHaveLength(1)
    expect(text.endsWith(`\n\n${details.untrusted_content_note}`)).toBe(true)
    const retry = await call('update', { summary: `${read.group?.summary} + mine`, expected_version: read.group?.summary_version })
    expect(retry.group).toMatchObject({ summary: '<peer> + mine', summary_version: 3 })
    expect(groupContent(await call('leave'))).toContain('left=true')
    expect(groupContent(await call('close', { reason: '<done>' }))).toContain('field="reason">&lt;done&gt;')
    expect(calls).toEqual(['GET /groups?cursor=&include_closed=false&scope=all', 'POST /groups/X/join', 'POST /groups/X/posts',
      'POST /groups/X/summary', 'GET /groups/X/posts?after_seq=0&scope=', 'POST /groups/X/summary', 'POST /groups/X/leave', 'POST /groups/X/close'])
  } finally { server.stop(true) }
})

test('projected and legacy peer rosters preserve scope-qualified groups', () => {
  const groups = ['api', 'local:api']
  for (const projected of [true, false]) {
    const peers = decodePeerRecords([{ run_id: 'r', conversation_id: 'c', groups }], projected, false)
    expect(renderPeerList(peers)).toContain('groups=api,local:api')
    expect(peersDetails({ action: 'list', text: '', peers })).toMatchObject({ peers: [{ groups }] })
  }
})
