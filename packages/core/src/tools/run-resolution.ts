import type { Client } from '../client.js'
import { Supervisor, type RunInfo } from '../supervisor.js'

// A bare runtime ID also matches because the control server keys runs by
// runtime ID. The list includes it alongside the public run ID and label.
function matchEntry(entry: Record<string, unknown>, reference: string): string | undefined {
  const runtimeId = typeof entry.runtime_id === 'string' ? entry.runtime_id : ''
  if (!runtimeId) return undefined
  if (runtimeId === reference) return runtimeId
  if (typeof entry.label === 'string' && entry.label === reference) return runtimeId
  if (typeof entry.run_id === 'string' && entry.run_id === reference) return runtimeId
  if (typeof entry.session_id === 'string' && entry.session_id === reference) return runtimeId
  return undefined
}

/** Resolve a reference from the runtime list the control server returns. */
export async function resolveRuntimeId(client: Client, reference: string): Promise<string> {
  const list = await client.list()
  for (const entry of list) {
    const runtimeId = matchEntry(entry, reference)
    if (runtimeId) return runtimeId
  }
  throw new Error(`run not found: ${reference}`)
}

/** Resolve a local public run ID before considering a label alias. */
export function findLocalRunByReference(
  sup: Supervisor,
  reference: string,
): RunInfo | undefined {
  return sup.getRunByReference(reference)
}

/** Match a supervisor list entry to its stored runtime identity. */
export function findLocalRunByRuntimeId(
  sup: Supervisor,
  runtimeId: string,
): RunInfo | undefined {
  return sup.getRunByRuntimeId(runtimeId)
}
