import {
  answerPermissionTool,
  validateSpawnSelection,
} from '@dougbots/avenor-core'
import { answerToolDefinition, type AnswerDeps } from './answer-tool.js'
import { messageToolDefinition, peersToolDefinition, type LazyMessagingHost } from './message-tools.js'
import { createLazyMessagingHost, HOST_RUN_ID } from './messaging.js'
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
export type HostConfig = AvenorSelection & {
  /** Make each delegated child addressable in Avenor's broker. */
  readonly messaging?: boolean
  /** The run id a messaging-enabled child addresses; defaults to `supervisor`. */
  readonly parentRunId?: string
}

/** The child-selection fields of a config row, without the messaging knobs. */
function selectionOf(config: HostConfig): AvenorSelection {
  const { agent, model, backend, rosterFile, rosterEntry } = config
  return {
    ...(agent === undefined ? {} : { agent }),
    ...(model === undefined ? {} : { model }),
    ...(backend === undefined ? {} : { backend }),
    ...(rosterFile === undefined ? {} : { rosterFile }),
    ...(rosterEntry === undefined ? {} : { rosterEntry }),
  }
}

export interface SeamRequest {
  readonly selection: AvenorSelection
  readonly messaging: boolean
  readonly parentRunId: string
}

/** Builds the broker seam for one start; injectable for tests. */
export type SeamFactory = (request: SeamRequest) => AvenorSeam

const defaultAnswer: AnswerDeps = {
  answer: (request) => answerPermissionTool(request),
}

const defaultSeamFactory: SeamFactory = ({ selection, messaging, parentRunId }) =>
  createCoreSeam({
    selection,
    ...(messaging ? { messaging: true, parentRunId } : {}),
  })

/**
 * Register the provider and the answer tool. Kept separate from `apply` so
 * tests can supply an answerer and a seam without a running broker.
 */
export function register(
  ctx: HostContext,
  config: HostConfig = {},
  answer: AnswerDeps = defaultAnswer,
  makeSeam: SeamFactory = defaultSeamFactory,
  getMessagingHost: LazyMessagingHost = createLazyMessagingHost(),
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
  ctx.subagents.registerProvider(
    createAvenorProvider(
      makeSeam({
        selection: selectionOf(config),
        messaging: config.messaging === true,
        parentRunId: config.parentRunId || HOST_RUN_ID,
      }),
    ),
  )
  ctx.tools.register(answerToolDefinition(answer))

  ctx.tools.register(messageToolDefinition(getMessagingHost))
  ctx.tools.register(peersToolDefinition(getMessagingHost))
}

/**
 * Cordis entry point. `config` is the patch row's `config` object, so a profile
 * chooses the delegated child's route in YAML rather than in code.
 */
export function apply(ctx: HostContext, config: HostConfig = {}): void {
  register(ctx, config)
}
