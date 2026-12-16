import type { PromptMode } from '../client.js'
import { parsePromptMode } from '../client.js'
import { getSupervisorClient as realGetSupervisorClient } from './get-supervisor-client.js'
import { validateRunId } from './validate.js'
import { findExternalRun } from './run-registry.js'
import { findLocalRunByReference, resolveRuntimeId } from './run-resolution.js'

export interface PromptToolArgs {
  runId: string
  prompt: string
  mode?: PromptMode
  supervisorId?: string
}

export interface PromptResult {
  accepted: boolean
  run_id: string
  runtime_id: string
  mode: PromptMode
}

async function executePromptTool(
  args: PromptToolArgs,
  getSupervisorClient: typeof realGetSupervisorClient,
): Promise<PromptResult> {
  validateRunId(args.runId)
  if (typeof args.prompt !== 'string' || args.prompt.trim() === '') {
    throw new Error('prompt is required')
  }
  const mode = parsePromptMode(args.mode ?? 'follow-up')

  const { client, isSingleton, sup, supervisorId } = await getSupervisorClient(args.supervisorId, { owner: true })
  try {
    const runInfo = isSingleton && sup
      ? findLocalRunByReference(sup, args.runId)
      : findExternalRun(supervisorId, args.runId)
    const runtimeId = runInfo?.runtimeId ?? await resolveRuntimeId(client, args.runId)
    await client.prompt(runtimeId, args.prompt, mode)
    return {
      accepted: true,
      run_id: args.runId,
      runtime_id: runtimeId,
      mode,
    }
  } finally {
    if (!isSingleton) {
      client.close()
    }
  }
}

export function createPromptTool(
  getSupervisorClient: typeof realGetSupervisorClient,
): (args: PromptToolArgs) => Promise<PromptResult> {
  return args => executePromptTool(args, getSupervisorClient)
}

export const promptTool = createPromptTool(realGetSupervisorClient)
