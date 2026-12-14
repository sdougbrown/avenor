import { describe, expect, it } from 'bun:test'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'

import { LIFECYCLE_PREFIX, parseLifecycleNotice } from './lifecycle-notice.js'

// schemas/lifecycle_notice.conformance.json pins the supervisor's parent
// lifecycle notice across surfaces: the Go test in internal/stable formats
// these inputs with formatParentLifecycleNotice and requires the exact text;
// this suite parses that text and requires the same status and child id back.
// A reworded prefix, header, or status vocabulary fails both together.
const conformance = JSON.parse(
  readFileSync(join(import.meta.dir, '../../../schemas/lifecycle_notice.conformance.json'), 'utf8'),
) as {
  prefix: string
  notices: Array<{
    name: string
    input: { status: string; label: string; childID: string }
    text: string
  }>
}

describe('lifecycle notice conformance', () => {
  it('uses the prefix the schema pins', () => {
    expect(LIFECYCLE_PREFIX).toBe(conformance.prefix)
  })

  for (const notice of conformance.notices) {
    it(`parses the ${notice.name} notice the Go formatter writes`, () => {
      const parsed = parseLifecycleNotice(notice.text)
      expect(parsed).toEqual({ status: notice.input.status, childId: notice.input.childID })
    })
  }

  it('refuses prose that does not open with the reserved prefix', () => {
    expect(parseLifecycleNotice('a peer message that merely mentions [avenor lifecycle: done]')).toBeUndefined()
    expect(parseLifecycleNotice('[avenor lifecycle: done] with no child header')).toBeUndefined()
  })
})
