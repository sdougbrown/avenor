// Validate the direct-versus-roster selector contract from
// schemas/spawn_selection.umpire.json. The conformance fixture
// (schemas/spawn_selection.conformance.json) pins these rules and messages to
// the Go validator.

export interface SpawnSelectionInput {
  agent?: string
  model?: string
  backend?: string
  roster_file?: string
  roster_entry?: string
}

const selectorFields = ['agent', 'model', 'backend', 'roster_file', 'roster_entry'] as const
const selectorFieldSet = new Set<string>(selectorFields)
const directIdentityFields = ['agent', 'model', 'backend'] as const

function assertInput(input: unknown): asserts input is SpawnSelectionInput {
  if (input === null || typeof input !== 'object' || Array.isArray(input)) {
    throw new Error('invalid spawn selector: expected an object')
  }

  for (const key of Object.keys(input)) {
    if (!selectorFieldSet.has(key)) {
      throw new Error(`invalid spawn selector: unknown field "${key}"`)
    }
    const value = (input as Record<string, unknown>)[key]
    if (value !== undefined && typeof value !== 'string') {
      throw new Error(`invalid spawn selector: ${key} must be a string`)
    }
  }
}

/** Validate the direct-versus-roster selector contract. */
export function validateSpawnSelection(
  input: unknown,
  rosterConfigured = false,
): void {
  assertInput(input)
  if (typeof rosterConfigured !== 'boolean') {
    throw new Error('invalid spawn selector: rosterConfigured must be a boolean')
  }

  const values: Record<string, string> = {}
  for (const field of selectorFields) {
    const value = input[field]
    if (value !== undefined && value !== '') {
      values[field] = value
    }
  }

  if (values.roster_file !== undefined && values.roster_entry === undefined) {
    throw new Error('invalid spawn selector: roster_file requires roster_entry')
  }
  if (values.roster_entry !== undefined) {
    for (const field of directIdentityFields) {
      if (values[field] === undefined) continue
      throw new Error(
        `invalid spawn selector: ${field} is a direct identity field, disabled in roster mode (roster_entry is set); drop ${field} to use the roster entry, or drop roster_file and roster_entry to use direct identity`,
      )
    }
  }
  if (values.roster_entry !== undefined && values.roster_file === undefined && !rosterConfigured) {
    throw new Error(
      'invalid spawn selector: roster_entry requires roster_file unless a roster context is configured',
    )
  }
}
