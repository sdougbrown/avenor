import { describe, it, expect } from 'bun:test'
import { apply, inject, register, workingDirectoryOf, type HostConfig, type SeamRequest } from './index.js'
import type { AvenorSeam } from './provider.js'
import type { MessagingRuntime } from './messaging.js'
import type { HostContext, ParentAgent, SubagentProvider } from './types.js'

import { fakeBridge } from './fake-bridge.js'

it('delegates without a parent route for a sessionless parent', async () => {
  const fake = fakeContext()
  const { bridge } = fakeBridge()
  let wire: object | undefined
  register(fake.ctx, {}, { bridge: { ...bridge, async toolCall(tool, args) {
    if (tool === 'spawn') wire = args
    return { text: '', is_error: false, structured: tool === 'spawn'
      ? { run_id: 'child' } : { ready: true, status: 'completed' } }
  } } })
  await fake.providers[0].start!({
    parent: { status: 'idle', inject() {}, followup() {} },
    prompt: [{ type: 'text', text: 'hello' }], signal: new AbortController().signal,
  })
  expect(wire).toMatchObject({ messaging: true })
  expect(wire).not.toHaveProperty('parent_run_id')
})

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
  const runtime: MessagingRuntime = {
    async message() {
      return { outcome: 'sent' }
    },
    async peers() {
      return { outcome: 'listed' }
    },
    async bind(sessionId) {
      calls.push(`bind:${sessionId}`)
      return { sessionId, runId: 'bound-1', brokerUrl: 'http://127.0.0.1:1', token: 'tok' }
    },
    dirFor() {
      return '/repo'
    },
    remember(runId, parent) {
      calls.push(`remember:${runId}`)
      parents.set(runId, parent)
    },
    forget(runId) {
      calls.push(`forget:${runId}`)
      parents.delete(runId)
    },
    parentFor: (runId) => parents.get(runId),
    ensureInbound(sessionId) {
      calls.push(`inbound:${sessionId}`)
    },
    stopInbound(sessionId) {
      calls.push(`stop-inbound:${sessionId}`)
    },
    async stop() {
      calls.push('stop')
    },
  }
  return { runtime, calls }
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
      'avenor_status',
      'avenor_result',
      'avenor_kill',
      'avenor_prompt',
    ])
  })

  it('passes the row config through to the child selection', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    const config: HostConfig = { backend: 'dsh', model: 'grace/qwen' }

    register(fake.ctx, config, {
      answer: { answer: async () => ({ ok: true }) },
      makeSeam: seams.makeSeam,
      runtime: fakeRuntime().runtime,
    })

    expect(seams.requests).toEqual([
      { selection: { backend: 'dsh', model: 'grace/qwen' }, messaging: true },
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

    expect(seams.requests).toEqual([
      { selection: { agent: 'planner' }, messaging: true },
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
      { selection: { rosterFile: '/roster.json', rosterEntry: 'reviewer' }, messaging: true },
    ])
  })

  it('binds messaging to the supervisor by default', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    register(fake.ctx, {}, {
      answer: { answer: async () => ({ ok: true }) },
      makeSeam: seams.makeSeam,
      runtime: fakeRuntime().runtime,
    })

    // Messaging defaults on: each session binds its own conversation, so its
    // children are addressable without a bundle row opting in.
    expect(seams.requests).toEqual([
      { selection: {}, messaging: true },
    ])
  })

  it('leaves spawns one-shot when messaging is off', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    register(fake.ctx, { messaging: false }, {
      answer: { answer: async () => ({ ok: true }) },
      makeSeam: seams.makeSeam,
      runtime: fakeRuntime().runtime,
    })

    expect(seams.requests).toEqual([
      { selection: {}, messaging: false },
    ])
  })

  it('omits an empty parentRunId', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    register(fake.ctx, { parentRunId: '' }, {
      answer: { answer: async () => ({ ok: true }) },
      makeSeam: seams.makeSeam,
      runtime: fakeRuntime().runtime,
    })

    expect(seams.requests).toEqual([
      { selection: {}, messaging: true },
    ])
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
    expect(fake.tools).toHaveLength(7)
    expect(parts.calls).toEqual([])

    for (const dispose of fake.effects) dispose()
    expect(parts.calls).toEqual(['stop'])
  })
})

describe('workingDirectoryOf', () => {
  const parent = { session: { id: 's1' } } as unknown as ParentAgent

  it('returns the session directory the host service reports', () => {
    const ctx = fakeContext().ctx as HostContext & { workingDirectory: { get(session: unknown): string } }
    ctx.workingDirectory = { get: () => '/repo/dir' }
    expect(workingDirectoryOf(ctx, parent)).toBe('/repo/dir')
  })

  it('returns undefined when the host offers no workingDirectory service', () => {
    const ctx = fakeContext().ctx
    expect(workingDirectoryOf(ctx, parent)).toBeUndefined()
  })

  it('returns undefined when the service has no directory for the session', () => {
    const ctx = fakeContext().ctx as HostContext & { workingDirectory: { get(session: unknown): string } }
    ctx.workingDirectory = { get: () => '' }
    expect(workingDirectoryOf(ctx, parent)).toBeUndefined()
  })

  it('returns undefined when the service throws', () => {
    const ctx = fakeContext().ctx as HostContext & { workingDirectory: { get(session: unknown): string } }
    ctx.workingDirectory = { get: () => { throw new Error('gone') } }
    expect(workingDirectoryOf(ctx, parent)).toBeUndefined()
  })
})
