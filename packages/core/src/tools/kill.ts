import type { RunInfo } from '../supervisor.js'
import { validateRunId } from './validate.js'
import { getSupervisorClient as realGetSupervisorClient } from './get-supervisor-client.js'
import { findExternalRun } from './run-registry.js'
import { findLocalRunByReference, resolveRuntimeId } from './run-resolution.js'

export interface KillToolArgs {
  runId: string
  supervisorId?: string
}

export interface KillResult {
  killed: boolean
  run_id: string
  runtime_id?: string
}

async function executeKillTool(
  args: KillToolArgs,
  getSupervisorClient: typeof realGetSupervisorClient,
): Promise<KillResult> {
  // Validate before any supervisor interaction: an empty or malformed
  // reference must never reach the control server, where cancel without a
  // runtime_id targets the supervisor's own root run.
  validateRunId(args.runId)

  const { client, isSingleton, sup, supervisorId } = await getSupervisorClient(args.supervisorId, { owner: true })
  try {
    const runInfo: RunInfo | undefined = isSingleton && sup
      ? findLocalRunByReference(sup, args.runId)
      : findExternalRun(supervisorId, args.runId)
    const runtimeId = runInfo?.runtimeId ?? await resolveRuntimeId(client, args.runId)
    await client.cancel(runtimeId)
    return {
      killed: true,
      run_id: args.runId,
      runtime_id: runtimeId,
    }
  } finally {
    if (!isSingleton) {
      client.close()
    }
  }
}

export function createKillTool(
  getSupervisorClient: typeof realGetSupervisorClient,
): (args: KillToolArgs) => Promise<KillResult> {
  return args => executeKillTool(args, getSupervisorClient)
}

export const killTool = createKillTool(realGetSupervisorClient)
