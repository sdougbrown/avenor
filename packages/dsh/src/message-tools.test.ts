import { describe, it, expect } from 'bun:test'
import {
  MESSAGE_TOOL_NAME,
  PEERS_TOOL_NAME,
  messageToolDefinition,
  peersToolDefinition,
} from './message-tools.js'
import { createMessagingHost, type MessagingHost } from './messaging.js'

function fakeHost() {
  const calls: Array<{ tool: string; args: unknown }> = []
  const host: MessagingHost = {
    hostRunId: 'supervisor',
    async message(args) {
      calls.push({ tool: 'message', args })
      return { outcome: 'sent', text: 'delivered' }
    },
    async peers(args) {
      calls.push({ tool: 'peers', args })
      // The real router returns an empty `text` for a successful listing
      // (message.ts routes list results through renderPeerList on the surface
      // side), so the fake mirrors that shape.
      return { action: 'list', peers: [{ run_id: 'run-1', label: 'one', status: 'running' }], text: '' }
    },
  }
  return { host, calls }
}

describe('avenor_message tool', () => {
  it('publishes the shared flat schema, action required', () => {
    const { host } = fakeHost()
    const tool = messageToolDefinition(async () => host)
    expect(tool.name).toBe(MESSAGE_TOOL_NAME)
    expect(tool.parameters.required).toContain('action')
    expect(Object.keys(tool.parameters.properties)).toContain('target')
    expect(tool.description).toContain('supervisor')
  })

  it('delegates the call to the host and renders its text', async () => {
    const { host, calls } = fakeHost()
    // The host is built on first call, not at registration.
    let builds = 0
    const tool = messageToolDefinition(async () => {
      builds += 1
      return host
    })
    expect(builds).toBe(0)

    const result = await tool.execute({ action: 'tell', target: 'run-1', message: 'hi' })
    expect(calls).toEqual([{ tool: 'message', args: { action: 'tell', target: 'run-1', message: 'hi' } }])
    expect(result).toEqual({ outcome: 'sent', text: 'delivered' })
    expect(tool.output.render({}, result)[0]).toEqual({ type: 'text', text: 'delivered' })
    expect(builds).toBe(1)
  })

  it('falls back to the outcome when the host sends no text', () => {
    const tool = messageToolDefinition(async () => fakeHost().host)
    expect(tool.output.render({}, { outcome: 'sent' })[0]).toEqual({
      type: 'text',
      text: 'message sent',
    })
  })
})

describe('avenor_peers tool', () => {
  it('publishes the peers schema and delegates', async () => {
    const { host, calls } = fakeHost()
    const tool = peersToolDefinition(async () => host)
    expect(tool.name).toBe(PEERS_TOOL_NAME)
    expect(Object.keys(tool.parameters.properties)).toContain('action')

    const result = await tool.execute({ action: 'list' })
    expect(calls).toEqual([{ tool: 'peers', args: { action: 'list' } }])
    // A listing renders through the shared renderPeerList, like the MCP surface.
    const rendered = tool.output.render({}, result)[0]
    expect(rendered.type).toBe('text')
    expect(rendered.text).toContain('run-1')
    expect(rendered.text).toContain('one (run-1)')
    expect(rendered.text).toContain('**Active sessions:**')
  })

  it('renders a real router listing with the shared peer list, never a JSON dump', async () => {
    // The fake client returns the wire shape the control client really hands
    // back, so the result rendered here is what the router itself produced.
    const client = {
      async messagePreflight() {
        return { protocol: 1, generation: 'gen-1' }
      },
      async messagePeers() {
        return {
          generation: 'gen-1',
          peers: [{ run_id: 'run-1', session: { run_id: 'run-1', label: 'one', status: 'running' } }],
        }
      },
    } as never
    const host = await createMessagingHost({ client, supervisorId: 'in-process' })
    const tool = peersToolDefinition(async () => host)

    const result = (await tool.execute({ action: 'list' })) as {
      action: string
      text: string
      peers: unknown[]
    }
    expect(result.action).toBe('list')
    expect(result.text).toBe('')
    const rendered = tool.output.render({}, result)[0]
    expect(rendered.type).toBe('text')
    expect(rendered.text).toContain('**Active sessions:**')
    expect(rendered.text).toContain('one (run-1)')
    expect(rendered.text).not.toContain('"action"')
  })

  it('renders a lost listing like the MCP surface: outcome text plus the empty list block', () => {
    const tool = peersToolDefinition(async () => fakeHost().host)
    const result = { action: 'list', peers: [], text: 'peers_list lost: broker unreachable' }
    expect(tool.output.render({}, result)[0]).toEqual({
      type: 'text',
      text: 'peers_list lost: broker unreachable\n\nNo other agent sessions connected.',
    })
  })
})
