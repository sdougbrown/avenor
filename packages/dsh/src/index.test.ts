import { describe, it, expect } from 'bun:test'
import { apply, inject, register, type HostConfig } from './index.js'
import type { AvenorSeam, AvenorSelection } from './provider.js'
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

/** A seam that never runs anything, recording the selection it was built with. */
function recordingSeamFactory() {
  const selections: AvenorSelection[] = []
  const seam: AvenorSeam = {
    async spawn() {
      throw new Error('not used in this test')
    },
  }
  return {
    selections,
    makeSeam(selection: AvenorSelection) {
      selections.push(selection)
      return seam
    },
  }
}

describe('plugin entry', () => {
  it('waits for the subagent registry and the tool registry', () => {
    expect(inject).toEqual(['subagents', 'tools'])
  })

  it('registers the avenor provider and the answer tool', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    register(fake.ctx, {}, { answer: async () => ({ ok: true }) }, seams.makeSeam)

    expect(fake.providers.map((provider) => provider.name)).toEqual(['avenor'])
    expect(fake.providers[0].inheritsParentContext).toBe(false)
    expect(fake.tools).toHaveLength(1)
    expect((fake.tools[0] as { name: string }).name).toBe('avenor_answer_permission')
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

    expect(seams.selections).toEqual([{ backend: 'dsh', model: 'grace/qwen' }])
  })

  it('passes a roster-only row through to the child selection', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    const config: HostConfig = {
      rosterFile: '/roster.json',
      rosterEntry: 'reviewer',
    }

    register(fake.ctx, config, { answer: async () => ({ ok: true }) }, seams.makeSeam)

    expect(seams.selections).toEqual([
      { rosterFile: '/roster.json', rosterEntry: 'reviewer' },
    ])
  })

  it('omits unset selection fields rather than passing empty strings', () => {
    const fake = fakeContext()
    const seams = recordingSeamFactory()
    register(fake.ctx, { agent: 'planner' }, { answer: async () => ({ ok: true }) }, seams.makeSeam)
    expect(seams.selections).toEqual([{ agent: 'planner' }])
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
    expect(fake.tools).toHaveLength(1)
  })
})
