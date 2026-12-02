import { describe, it, expect } from 'bun:test'
import { apply, inject, register, type HostConfig, type SeamRequest } from './index.js'
import type { AvenorSeam } from './provider.js'
import type { MessagingHost } from './messaging.js'
import type { HostContext, SubagentProvider } from './types.js'

function fakeContext() {
  const providers: SubagentProvider[] = []
  const tools: unknown[] = []
  const ctx: HostContext = {
    subagents: {
      registerProvider(provider) {
        providers.push(provider)
        return () => {}
      },
    },
    tools: {
      register(definition) {
        tools.push(definition)
        return () => {}
      },
    },
  }
  return { ctx, providers, tools }
}

/** A seam that never runs anything, recording the request it was built from. */
function recordingSeamFactory() {
  const requests: SeamRequest[] = []
  const seam: AvenorSeam = {
    async spawn() {
      throw new Error('not used in this test')
    },
  }
  return {
    requests,
    makeSeam(request: SeamRequest) {
      requests.push(request)
      return seam
    },
  }
}

function fakeMessagingHost() {
  const calls: string[] = []
  const host: MessagingHost = {
    hostRunId: 'supervisor',
    async message() {
      calls.push('message')
      return { outcome: 'sent' }
    },
    async peers() {
      calls.push('peers')
      return { outcome: 'listed' }
    },
  }
  return { host, calls, getMessagingHost: async () => host }
}

const toolNames = (tools: unknown[]) =>
  tools.map((tool) => (tool as { name: string }).name)

describe('plugin entry', () => {
  it('waits for the subagent registry and the tool registry', () => {
    expect(inject).toEqual(['subagents', 'tools'])
  })

  it('registers the provider and the three tools', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    const messaging = fakeMessagingHost()
    register(
      fake.ctx,
      {},
      { answer: async () => ({ ok: true }) },
      seams.makeSeam,
      messaging.getMessagingHost,
    )

    expect(fake.providers.map((provider) => provider.name)).toEqual(['avenor'])
    expect(fake.providers[0].inheritsParentContext).toBe(false)
    expect(toolNames(fake.tools)).toEqual([
      'avenor_answer_permission',
      'avenor_message',
      'avenor_peers',
    ])
  })

  it('publishes output schemas the tool registry accepts', () => {
    const fake = fakeContext()
    register(
      fake.ctx,
      {},
      { answer: async () => ({ ok: true }) },
      recordingSeamFactory().makeSeam,
      fakeMessagingHost().getMessagingHost,
    )
    // tools.register asserts the raw JSON Schema subset; an authoring-only type
    // such as 'json' throws there and takes the plugin's other tools with it.
    const allowed = ['object', 'array', 'string', 'number', 'integer', 'boolean', 'null', undefined]
    for (const tool of fake.tools as Array<{ name: string; output: { schema: { type?: string } } }>) {
      expect(allowed).toContain(tool.output.schema.type)
    }
  })

  it('passes the row config through to the child selection', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    // Direct identity only: roster_entry is present in the roster-mode case
    // below, where core's validator refuses the direct fields.
    const config: HostConfig = {
      backend: 'dsh',
      model: 'grace/qwen',
    }

    register(fake.ctx, config, { answer: async () => ({ ok: true }) }, seams.makeSeam)

    expect(seams.requests).toEqual([
      { selection: { backend: 'dsh', model: 'grace/qwen' }, messaging: false, parentRunId: 'supervisor' },
    ])
  })

  it('passes a roster-only row through to the child selection', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    const config: HostConfig = {
      rosterFile: '/roster.json',
      rosterEntry: 'reviewer',
    }

    register(fake.ctx, config, { answer: async () => ({ ok: true }) }, seams.makeSeam)

    expect(seams.requests).toEqual([
      { selection: { rosterFile: '/roster.json', rosterEntry: 'reviewer' }, messaging: false, parentRunId: 'supervisor' },
    ])
  })

  it('binds messaging to the supervisor by default when enabled', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    register(fake.ctx, { messaging: true }, { answer: async () => ({ ok: true }) }, seams.makeSeam)

    expect(seams.requests).toEqual([
      { selection: {}, messaging: true, parentRunId: 'supervisor' },
    ])
  })

  it('falls back to the supervisor host run for an empty parentRunId', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    register(
      fake.ctx,
      { messaging: true, parentRunId: '' },
      { answer: async () => ({ ok: true }) },
      seams.makeSeam,
    )

    // An empty parentRunId would produce `parent_run_id: ''`, which the Go
    // spawn gate treats as unset and skips EnsureRun and the parent note.
    expect(seams.requests).toEqual([
      { selection: {}, messaging: true, parentRunId: 'supervisor' },
    ])
  })

  it('omits unset selection fields rather than passing empty strings', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    register(fake.ctx, { agent: 'planner' }, { answer: async () => ({ ok: true }) }, seams.makeSeam)

    expect(seams.requests[0]?.selection).toEqual({ agent: 'planner' })
  })

  it('rejects an invalid selection at activation time', () => {
    const fake = fakeContext()
    // roster_entry puts the row in roster mode, where the direct model field
    // is refused — validateSpawnSelection throws before anything registers.
    expect(() =>
      register(fake.ctx, { model: 'grace/qwen', rosterEntry: 'reviewer' }),
    ).toThrow(/invalid spawn selector/)
    expect(fake.providers).toHaveLength(0)
    expect(fake.tools).toHaveLength(0)
  })

  it('registers both halves from apply', () => {
    const fake = fakeContext()
    apply(fake.ctx)
    expect(fake.providers).toHaveLength(1)
    expect(fake.tools).toHaveLength(3)
  })
})
