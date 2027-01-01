import { afterEach, describe, expect, it, mock } from 'bun:test'
import conformance from '../../../schemas/message_route.conformance.json'
import workflowConformance from '../../../schemas/workflow_route.conformance.json'
import resultFixture from '../../../schemas/message_route.result.json'
import groupFlat from '../../../schemas/group.input.flat.json'
import groupContract from '../../../schemas/group.input.json'
import { startExtensionHarness } from './test-fixtures.js'

const openHarnesses: Array<{ harness: any; closed: boolean }> = []

async function startHarness(options: Parameters<typeof startExtensionHarness>[0] = {}) {
  const harness = await startExtensionHarness(options)
  const record = { harness, closed: false }
  const shutdown = harness.eventHandlers.session_shutdown
  harness.eventHandlers.session_shutdown = async (...args: any[]) => {
    record.closed = true
    return shutdown(...args)
  }
  openHarnesses.push(record)
  return harness
}

afterEach(async () => {
  const leaked = openHarnesses.splice(0)
  for (const record of leaked) {
    if (!record.closed) await record.harness.eventHandlers.session_shutdown({}, {})
  }
})

const workflowFixture = workflowConformance as unknown as {
  applicability: Record<string, { permitted: string[]; types: Record<string, string> }>
}
const fixture = conformance as unknown as {
  applicability: Record<string, { permitted: string[]; types: Record<string, string> }>
  peers_applicability: Record<string, { permitted: string[]; types: Record<string, string> }>
}

function fieldSet(table: Record<string, { permitted: string[] }>): string[] {
  const names = new Set<string>()
  for (const entry of Object.values(table)) {
    for (const name of entry.permitted) names.add(name)
  }
  return [...names].sort()
}

function contractTypes(table: Record<string, { types: Record<string, string> }>): Record<string, string> {
  const types: Record<string, string> = {}
  for (const entry of Object.values(table)) {
    for (const [name, type] of Object.entries(entry.types)) {
      if (types[name] !== undefined && types[name] !== type) throw new Error(`contract declares ${name} as both ${types[name]} and ${type}`)
      types[name] = type
    }
  }
  return types
}

function declaredType(schema: unknown): string | null {
  const json = schema as { type?: unknown; anyOf?: Array<{ const?: unknown }> }
  if (typeof json.type === 'string') return json.type
  const constants = json.anyOf ?? []
  if (constants.length > 0 && constants.every(entry => typeof entry.const === 'string')) return 'string'
  return null
}

function typeMismatches(
  toolName: string,
  schema: unknown,
  table: Record<string, { types: Record<string, string> }>,
): string[] {
  const properties = (schema as { properties: Record<string, unknown> }).properties
  const mismatched: string[] = []
  for (const [name, want] of Object.entries(contractTypes(table))) {
    const declared = declaredType(properties[name])
    if (declared !== null && declared !== want) mismatched.push(`${toolName}.${name}: ${declared}, contract ${want}`)
  }
  return mismatched
}

function actionValues(schema: unknown): string[] {
  const properties = (schema as { properties: Record<string, { anyOf?: Array<{ const?: string }> }> }).properties
  const anyOf = properties.action.anyOf ?? []
  return anyOf.map(entry => entry.const ?? '').sort()
}

function registered(schema: unknown): { fields: string[]; actions: string[] } {
  return {
    fields: Object.keys((schema as { properties: Record<string, unknown> }).properties).sort(),
    actions: actionValues(schema),
  }
}

describe('Pi message tool parity', () => {
  it('rejects explicit null scope before Pi normalizes a group close', async () => {
    const harness = await startHarness({})
    try {
      const tool = harness.registeredTools.avenor_group
      expect(() => tool.prepareArguments({ action: 'close', group: 'x', scope: null })).toThrow(
        expect.objectContaining({ code: 'invalid_request', facts: { action: '"close"', detail: 'unexpected or invalid field "scope"' } }),
      )
    } finally { await harness.eventHandlers.session_shutdown({}, {}) }
  })

  it('publishes the group union as a flat tool', async () => {
    const harness = await startHarness({})
    const schema = harness.registeredTools.avenor_group.parameters
    expect(schema.properties).toEqual(groupFlat.properties)
    expect(schema.properties.action.enum).toEqual(groupContract.oneOf.map(b => b.properties.action.const))
    await harness.eventHandlers.session_shutdown({}, {})
  })

  it('registers avenor_message with the contract field set in host mode', async () => {
    const harness = await startHarness({})
    const tool = harness.registeredTools.avenor_message
    const { fields, actions } = registered(tool.parameters)
    expect(fields).toEqual(fieldSet(fixture.applicability))
    expect(actions).toEqual(['ask', 'control_reply', 'reply', 'resume', 'tell', 'withdraw'])
    await harness.eventHandlers.session_shutdown({}, {})
  })

  it('registers avenor_peers with the contract field set in host mode', async () => {
    const harness = await startHarness({})
    const { fields, actions } = registered(harness.registeredTools.avenor_peers.parameters)
    expect(fields).toEqual(fieldSet(fixture.peers_applicability))
    expect(actions).toEqual(['last', 'list', 'rename', 'search', 'update'])
    await harness.eventHandlers.session_shutdown({}, {})
  })

  it('keeps the contract JSON type for every shared parameter', async () => {
    const harness = await startHarness({})
    expect([
      ...typeMismatches('avenor_message', harness.registeredTools.avenor_message.parameters, fixture.applicability),
      ...typeMismatches('avenor_peers', harness.registeredTools.avenor_peers.parameters, fixture.peers_applicability),
    ]).toEqual([])
    await harness.eventHandlers.session_shutdown({}, {})
  })

  it('keeps both tool field sets in child mode', async () => {
    const harness = await startHarness({
      extOptions: { subAgentEnv: { broker_url: 'http://127.0.0.1:1', run_id: 'rt_child', broker_token: 'tok' } },
    })
    expect(registered(harness.registeredTools.avenor_message.parameters).fields)
      .toEqual(fieldSet(fixture.applicability))
    const peers = registered(harness.registeredTools.avenor_peers.parameters)
    expect(peers.fields).toEqual(fieldSet(fixture.peers_applicability))
    expect(peers.actions).toEqual(['last', 'list', 'rename', 'search', 'update'])
    await harness.eventHandlers.session_shutdown({}, {})
  })
})

describe('Pi bridge tool forwarding', () => {
  it('forwards avenor_message actions through BridgeClient.toolCall and returns the wire result', async () => {
    const expected = resultFixture as unknown as {
      message: Record<string, Record<string, unknown>>
      peers: Record<string, Record<string, unknown>>
    }
    const h = await startHarness({})
    try {
      const calls: Array<{ args: Record<string, unknown>; signal?: AbortSignal; sessionId?: string }> = []
      h.fake.setTool('message', (args, options) => {
        calls.push({ args, signal: options?.signal, sessionId: options?.sessionId })
        const key = args.action === 'reply' ? 'reply_edge_absent' : args.action === 'resume' ? 'resume' : 'tell'
        const structured = expected.message[key]!
        return { text: String(structured.text ?? ''), structured, is_error: false }
      })
      const tell = await h.registeredTools.avenor_message.execute('t1', { action: 'tell', target: 'mesh-a', message: 'hi' })
      expect(calls.at(-1)).toMatchObject({
        args: { action: 'tell', target: 'mesh-a', message: 'hi' },
        sessionId: 'pi',
      })
      expect(tell.details).toEqual(expected.message.tell)
      expect(tell.content[0].text).toBe(expected.message.tell.text)

      const resume = await h.registeredTools.avenor_message.execute('t2', { action: 'resume', target: 'mesh-a', message: 'again' })
      expect(resume.details).toEqual(expected.message.resume)

      const reply = await h.registeredTools.avenor_message.execute('t3', { action: 'reply', reply_to: 'a-1', message: 'pong' })
      expect(reply.details).toEqual(expected.message.reply_edge_absent)

      const controller = new AbortController()
      await h.registeredTools.avenor_message.execute(
        't4', { action: 'ask', target: 'mesh-a', message: 'question', timeout_ms: 2500 }, controller.signal,
      )
      expect(calls.at(-1)?.signal).toBe(controller.signal)
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  it('propagates a refused tool call as an error', async () => {
    const h = await startHarness({})
    try {
      h.fake.setTool('message', { text: 'no pending ask', is_error: true, error_code: 'refused' })
      await expect(
        h.registeredTools.avenor_message.execute('t1', { action: 'reply', reply_to: 'ask-1', message: 'x' }),
      ).rejects.toThrow('no pending ask')
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  it('forwards peers list, rename and last through BridgeClient.toolCall with text and structured details', async () => {
    const expected = resultFixture as unknown as { peers: Record<string, Record<string, unknown>> }
    const h = await startHarness({})
    try {
      const seen: Array<Record<string, unknown>> = []
      h.fake.setTool('peers', args => {
        seen.push(args)
        const key = args.action === 'rename' ? 'rename' : args.action === 'last' ? 'last' : 'list'
        const structured = expected.peers[key]!
        return { text: `peers-${key}`, structured, is_error: false }
      })
      const list = await h.registeredTools.avenor_peers.execute('p1', { action: 'list' })
      expect(list.details).toEqual(expected.peers.list)
      expect(list.content[0].text).toBe('peers-list')
      const rename = await h.registeredTools.avenor_peers.execute('p2', { action: 'rename', name: 'mesh-renamed' })
      expect(rename.details).toEqual(expected.peers.rename)
      const last = await h.registeredTools.avenor_peers.execute('p3', { action: 'last', target: 'mesh-a' })
      expect(last.details).toEqual(expected.peers.last)
      expect(seen.map(args => args.action)).toEqual(['list', 'rename', 'last'])
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  it('forwards group and workflow calls unchanged and returns their structured payloads', async () => {
    const h = await startHarness({})
    try {
      const groupCalls: unknown[] = []
      h.fake.setTool('group', args => {
        groupCalls.push(args)
        return { text: 'list: ok', structured: { action: 'list', outcome: 'ok', groups: [] }, is_error: false }
      })
      const group = await h.registeredTools.avenor_group.execute('g1', { action: 'list' })
      expect(groupCalls).toEqual([{ action: 'list' }])
      expect(group.content[0].text).toBe('list: ok')
      expect(group.details).toEqual({ action: 'list', outcome: 'ok', groups: [] })

      const runTool = mock(async () => ({ action: 'status', value: { status: 'active' } }))
      const wf = await startHarness({ deps: { runWorkflowTool: runTool } })
      try {
        const outcome = await wf.registeredTools.avenor_workflow.execute('tool-1', { action: 'status', workflow_id: 'wf-1', supervisor_id: 'sup-a' })
        expect(runTool).toHaveBeenCalledWith({ action: 'status', workflow_id: 'wf-1', supervisor_id: 'sup-a' })
        expect(JSON.parse(outcome.content[0].text)).toEqual({ status: 'active' })
        expect(outcome.details).toEqual({ status: 'active' })
      } finally {
        await wf.eventHandlers.session_shutdown({}, {})
      }
    } finally {
      await h.eventHandlers.session_shutdown({}, {})
    }
  })

  it('registers avenor_workflow with the contract field set', async () => {
    const harness = await startHarness({})
    const { fields, actions } = registered(harness.registeredTools.avenor_workflow.parameters)
    expect(fields).toEqual(fieldSet(workflowFixture.applicability))
    expect(actions).toEqual(['cancel', 'complete', 'controller_status', 'events', 'gate', 'inspect', 'ready', 'status', 'wait'])
    expect(typeMismatches('avenor_workflow', harness.registeredTools.avenor_workflow.parameters, workflowFixture.applicability)).toEqual([])
    await harness.eventHandlers.session_shutdown({}, {})
  })
})
