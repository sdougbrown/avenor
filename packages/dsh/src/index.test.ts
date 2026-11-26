import { describe, it, expect } from 'bun:test'
import { apply, inject, register, type HostConfig, type SeamRequest } from './index.js'
import type { AvenorSeam } from './provider.js'
import type { MessagingHost, MessagingRuntime } from './messaging.js'
import type { InboundAsk } from '@dougbots/avenor-core'
import type { HostContext, ParentAgent, SubagentProvider } from './types.js'

function fakeContext() {
  const providers: SubagentProvider[] = []
  const tools: unknown[] = []
  const effects: Array<() => void> = []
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
    effect(scope) {
      effects.push((scope() ?? (() => {})) as () => void)
      return () => {}
    },
  }
  return { ctx, providers, tools, effects }
}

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

function fakeRuntime() {
  const calls: string[] = []
  const parents = new Map<string, ParentAgent>()
  const asks: InboundAsk[] = []
  const host: MessagingHost = {
    hostRunId: 'supervisor',
    async message() {
      return { outcome: 'sent' }
    },
    async peers() {
      return { outcome: 'listed' }
    },
  }
  const runtime: MessagingRuntime = {
    host: async () => host,
    remember(runId, parent) {
      calls.push(`remember:${runId}`)
      parents.set(runId, parent)
    },
    forget(runId) {
      calls.push(`forget:${runId}`)
      parents.delete(runId)
    },
    parentFor: (runId) => parents.get(runId),
    registerAsk(ask) {
      calls.push(`ask:${ask.message_id}`)
      asks.push(ask)
    },
    ensureInbound() {
      calls.push('inbound')
    },
    stop() {
      calls.push('stop')
    },
  }
  return { runtime, calls, asks }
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
    register(fake.ctx, {}, {
      answer: { answer: async () => ({ ok: true }) },
      makeSeam: seams.makeSeam,
      runtime: fakeRuntime().runtime,
    })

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
    register(fake.ctx, {}, {
      answer: { answer: async () => ({ ok: true }) },
      makeSeam: recordingSeamFactory().makeSeam,
      runtime: fakeRuntime().runtime,
    })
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

    register(fake.ctx, config, {
      answer: { answer: async () => ({ ok: true }) },
      makeSeam: seams.makeSeam,
      runtime: fakeRuntime().runtime,
    })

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

    register(fake.ctx, config, {
      answer: { answer: async () => ({ ok: true }) },
      makeSeam: seams.makeSeam,
      runtime: fakeRuntime().runtime,
    })

    expect(seams.requests).toEqual([
      { selection: { rosterFile: '/roster.json', rosterEntry: 'reviewer' }, messaging: false, parentRunId: 'supervisor' },
    ])
  })

  it('binds messaging to the supervisor by default when enabled', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    register(fake.ctx, { messaging: true }, {
      answer: { answer: async () => ({ ok: true }) },
      makeSeam: seams.makeSeam,
      runtime: fakeRuntime().runtime,
    })

    expect(seams.requests).toEqual([
      { selection: {}, messaging: true, parentRunId: 'supervisor' },
    ])
  })

  it('falls back to the supervisor host run for an empty parentRunId', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    register(fake.ctx, { messaging: true, parentRunId: '' }, {
      answer: { answer: async () => ({ ok: true }) },
      makeSeam: seams.makeSeam,
      runtime: fakeRuntime().runtime,
    })

    // An empty parentRunId would produce `parent_run_id: ''`, which the Go
    // spawn gate treats as unset and skips EnsureRun and the parent note.
    expect(seams.requests).toEqual([
      { selection: {}, messaging: true, parentRunId: 'supervisor' },
    ])
  })

  it('omits unset selection fields rather than passing empty strings', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    register(fake.ctx, { agent: 'planner' }, {
      answer: { answer: async () => ({ ok: true }) },
      makeSeam: seams.makeSeam,
      runtime: fakeRuntime().runtime,
    })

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

  it('registers everything from apply and stops the runtime on unload', () => {
    const fake = fakeContext()
    const parts = fakeRuntime()
    apply(fake.ctx, {}, { runtime: parts.runtime })

    expect(fake.providers).toHaveLength(1)
    expect(fake.tools).toHaveLength(3)
    // Activation starts no broker work: the receive loop waits for a delegation
    // or a message call.
    expect(parts.calls).toEqual([])

    for (const dispose of fake.effects) dispose()
    expect(parts.calls).toEqual(['stop'])
  })
})
