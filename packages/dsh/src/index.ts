import {
  answerPermissionTool,
  validateSpawnSelection,
} from '@dougbots/avenor-core'
import { answerToolDefinition, type AnswerDeps } from './answer-tool.js'
import {
  createAvenorProvider,
  createCoreSeam,
  type AvenorSeam,
  type AvenorSelection,
} from './provider.js'
import type { HostContext } from './types.js'

/** Wait for both services this plugin registers into. */
export const inject = ['subagents', 'tools']

/**
 * The bundle row's `config`. Every field names how the delegated child runs;
 * anything omitted is left to Avenor's own defaults, which means the harness's
 * own roster and environment decide. Pinned to the seam's selection type so a
 * new selection knob cannot be dropped here.
 */
export type HostConfig = AvenorSelection

/** Builds the broker seam for one selection; injectable for tests. */
export type SeamFactory = (selection: AvenorSelection) => AvenorSeam

const defaultAnswer: AnswerDeps = {
  answer: (request) => answerPermissionTool(request),
}

const defaultSeamFactory: SeamFactory = (selection) => createCoreSeam({ selection })

/**
 * Register the provider and the answer tool. Kept separate from `apply` so
 * tests can supply an answerer and a seam without a running broker.
 */
export function register(
  ctx: HostContext,
  config: HostConfig = {},
  answer: AnswerDeps = defaultAnswer,
  makeSeam: SeamFactory = defaultSeamFactory,
): void {
  // Fail activation, not the first delegation: the same selection check core's
  // spawn tool runs, but a typo'd bundle row is rejected when the plugin loads.
  validateSpawnSelection({
    agent: config.agent,
    model: config.model,
    backend: config.backend,
    roster_file: config.rosterFile,
    roster_entry: config.rosterEntry,
  })
  ctx.subagents.registerProvider(createAvenorProvider(makeSeam(config)))
  ctx.tools.register(answerToolDefinition(answer))
}

/**
 * Cordis entry point. `config` is the patch row's `config` object, so a profile
 * chooses the delegated child's route in YAML rather than in code.
 */
export function apply(ctx: HostContext, config: HostConfig = {}): void {
  register(ctx, config)
}
