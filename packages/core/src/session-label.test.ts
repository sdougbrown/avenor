import { describe, expect, it } from 'bun:test'

import { testWorktree } from '../../test-worktree.js'
import fixture from '../../../schemas/session-name-rule.json'
import { MAX_SESSION_NAME_RUNES, stripDisallowedSessionNameRunes } from './message.js'
import { gitRepoName, repoNameFromGitCommonDir, defaultHostLabel, labelUsable, sanitizeSessionLabel, takenLabelsFromListing } from './session-label.js'

it('resolves main and linked checkouts to the same repository', async () => {
  const tree = testWorktree()
  try {
    expect(await gitRepoName(tree.main)).toBe('avenor')
    expect(await gitRepoName(tree.cwd)).toBe('avenor')
    expect(await gitRepoName(tree.root)).toBe('')
    expect(repoNameFromGitCommonDir('/work/avenor/sub', '../.git')).toBe('avenor')
    expect(repoNameFromGitCommonDir('/work', '/srv/avenor.git')).toBe('avenor')
    for (const common of ['bad\nname', 'é'.repeat(129), '...git']) {
      expect(repoNameFromGitCommonDir('/work', common)).toBe('')
    }
  } finally { tree.cleanup() }
})

type NameRuleFixture = {
  limit: number
  reservedReferences: string[]
  cases: Array<{ name: string; input: string; valid: boolean; disallowedRunes: boolean }>
  sanitizeCases: Array<{ name: string; input: string; label: string }>
  hostLabelCases: Array<{
    name: string
    host: string
    dir: string
    toplevel: string
    runId: string
    taken: string[] | null
    label: string
  }>
}

const rule = fixture as NameRuleFixture

it('counts only local and unknown peers as label collisions', () => {
  const peers = [
    { run_id: 'own', run_ids: ['caller'], node_id: 'a', node: 'Grace', label: 'own' },
    { run_id: 'one', node_id: 'b', node: 'Grace', label: 'remote' },
    { run_id: 'two', node: 'grace', label: 'local' },
    { run_id: 'three', label: 'unknown' },
  ]
  expect(takenLabelsFromListing({ peers }, 'caller')).toEqual(new Set(['local', 'unknown']))
})

/**
 * The strip path removes exactly the disallowed runes and nothing else: a
 * name with none passes through unchanged. Checked separately from the rule
 * below, which stands on its own via labelUsable.
 */
const stripChanged = (name: string): boolean => stripDisallowedSessionNameRunes(name) !== name

describe('session name rule conformance', () => {
  it('the fixture limit matches the shared name limit', () => {
    expect(rule.limit).toBe(MAX_SESSION_NAME_RUNES)
  })

  it('the fixture reserved references match the shared reserved set', () => {
    expect([...rule.reservedReferences].sort()).toEqual(['self', 'supervisor'])
    for (const ref of rule.reservedReferences) {
      expect(labelUsable(ref)).toBe(false)
    }
  })

  for (const c of rule.cases) {
    it(`accepts/refuses case: ${c.name}`, () => {
      expect(labelUsable(c.input)).toBe(c.valid)
      expect(stripChanged(c.input)).toBe(c.disallowedRunes)
    })
  }

  for (const c of rule.sanitizeCases) {
    it(`sanitizes case: ${c.name}`, () => {
      expect(sanitizeSessionLabel(c.input)).toBe(c.label)
      // Every label the derivation produces must itself pass the name rule.
      expect(labelUsable(c.label)).toBe(true)
    })
  }

  for (const c of rule.hostLabelCases) {
    it(`derives host label case: ${c.name}`, () => {
      const { name: _name, label, taken, ...input } = c
      expect(defaultHostLabel({ ...input, taken: taken === null ? null : new Set(taken) })).toBe(label)
    })
  }
})

describe('takenLabelsFromListing', () => {
  const peers = [
    { run_id: 'a', label: 'one' },
    { run_id: 'b', label: 'two' },
    { run_id: 'c' },
    { run_id: 'd', label: '' },
  ]

  it('collects the labels the listed peers hold', () => {
    expect(takenLabelsFromListing({ peers })).toEqual(new Set(['one', 'two']))
  })

  it('leaves out the excluded run', () => {
    expect(takenLabelsFromListing({ peers }, 'a')).toEqual(new Set(['two']))
  })

  it('leaves out a projected conversation whose run_ids include the excluded run', () => {
    const projected = [
      { run_id: 'conv-self', conversation_id: 'conv-self', label: 'mine', run_ids: ['a', 'a@branch'] },
      { run_id: 'conv-other', conversation_id: 'conv-other', label: 'theirs', run_ids: ['b'] },
    ]
    expect(takenLabelsFromListing({ peers: projected }, 'a')).toEqual(new Set(['theirs']))
  })

  it('is no information when the listing is marked incomplete', () => {
    expect(takenLabelsFromListing({ peers, detail: 'one host did not answer' })).toBeUndefined()
  })
})
