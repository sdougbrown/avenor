import { describe, expect, it } from 'bun:test'
import policy from '../../../schemas/thinking_policy.umpire.json'
import fixture from '../../../schemas/thinking_policy.conformance.json'

import {
  spawnFieldDescription,
  spawnFieldNames,
  spawnFieldProperties,
  spawnSurfaceFields,
  THINKING_LEVELS,
} from './spawn-schema'

it('publishes exactly the canonical thinking levels accepted by Go', () => {
  const rule = policy.rules.find(r => r.check?.op === 'in')
  expect(rule?.check?.value).toEqual([...THINKING_LEVELS])
  const levels = new Set<string>(THINKING_LEVELS)
  for (const { value, valid } of fixture.canonicalCases) {
    if (value !== '') expect(levels.has(value)).toBe(valid)
  }
})

const SURFACES = ['go', 'pi', 'opencode'] as const

describe('spawn input schema', () => {
  it('describes every field it declares', () => {
    expect(spawnFieldNames.length).toBeGreaterThan(10)
    for (const name of spawnFieldNames) {
      expect(spawnFieldDescription(name).length).toBeGreaterThan(20)
    }
  })

  it('names at least one known surface for every field', () => {
    for (const name of spawnFieldNames) {
      const surfaces = spawnFieldProperties[name]?.['x-avenor-surfaces'] ?? []
      expect(surfaces.length).toBeGreaterThan(0)
      for (const surface of surfaces) {
        expect(SURFACES).toContain(surface as (typeof SURFACES)[number])
      }
    }
  })

  it('gives each surface the field set its annotations name', () => {
    expect(spawnSurfaceFields('go')).toEqual([
      'agent', 'auto_approve', 'backend', 'delegation', 'dir', 'idempotency_key',
      'label', 'launch_wrapper', 'messaging', 'model', 'park', 'persist_sessions', 'prompt',
      'prompt_file', 'roster_entry', 'roster_file', 'server_url', 'supervisor_id',
      'thinking', 'timeout',
    ])
    expect(spawnSurfaceFields('pi')).toEqual([
      'agent', 'backend', 'delegation', 'dir', 'label', 'messaging', 'model',
      'persist_sessions', 'prompt', 'prompt_file', 'roster_entry', 'roster_file', 'server_url',
      'supervisor_id', 'thinking', 'timeout', 'wait',
    ])
    expect(spawnSurfaceFields('opencode')).toEqual([
      'agent', 'backend', 'dir', 'label', 'model', 'prompt', 'prompt_file',
      'roster_entry', 'roster_file', 'server_url', 'supervisor_id', 'thinking',
      'timeout', 'wait',
    ])
  })

  it('states each rule once across the file', () => {
    // The mutual-exclusion rule belongs to roster_entry and the tool
    // description; repeating it on every identity field is how the schema
    // grew to 459 words while saying six things. A sentence shared by two
    // fields means one of them is re-explaining another field's contract.
    const owners = new Map<string, string>()
    for (const name of spawnFieldNames) {
      for (const raw of spawnFieldDescription(name).split(/(?<=\.)\s+/)) {
        const sentence = raw.trim().toLowerCase()
        if (sentence.split(/\s+/).length < 5) continue
        const owner = owners.get(sentence)
        if (owner) throw new Error(`fields "${owner}" and "${name}" both state: ${raw.trim()}`)
        owners.set(sentence, name)
      }
    }
  })

  it('refuses a field it does not declare', () => {
    expect(() => spawnFieldDescription('system')).toThrow('has no description')
  })
})
