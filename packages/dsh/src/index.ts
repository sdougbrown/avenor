import {
  answerPermissionTool,
  validateSpawnSelection,
} from '@dougbots/avenor-core'
import { answerToolDefinition, type AnswerDeps } from './answer-tool.js'
import { controlToolDefinitions, type ControlTools } from './control-tools.js'
import { messageToolDefinition, peersToolDefinition } from './message-tools.js'
import { createMessagingRuntime, HOST_RUN_ID, type MessagingRuntime } from './messaging.js'
import {
  createAvenorProvider,
  createCoreSeam,
  type AvenorSeam,
  type AvenorSelection,
} from './provider.js'
import type { HostContext, ParentAgent } from './types.js'

/** Wait for both services this plugin registers into. */
export const inject = ['subagents', 'tools']

/**
 * The bundle row's `config`. Every field names how the delegated child runs;
 * anything omitted is left to Avenor's own defaults, which means the harness's
 * own roster and environment decide. Pinned to the seam's selection type so a
 * new selection knob cannot be dropped here.
 */
export type HostConfig = AvenorSelection & {
  /**
   * Bind each session's conversation and make its children messaging children
   * of it. Defaults on; `false` leaves the spawns one-shot and the tools
   * send-only.
   */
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

export interface RegisterDeps {
  readonly answer?: AnswerDeps
  readonly makeSeam?: SeamFactory
  readonly runtime?: MessagingRuntime
  readonly control?: ControlTools
}

/**
 * Register the provider, the answer tool, and the messaging tools. Kept
 * separate from `apply` so tests can supply an answerer, a seam, and a runtime
 * without a running broker.
 */
export function register(
  ctx: HostContext,
  config: HostConfig = {},
  deps: RegisterDeps = {},
): MessagingRuntime {
  const answer = deps.answer ?? defaultAnswer
  const makeSeam = deps.makeSeam ?? defaultSeamFactory
  // Messaging defaults on: each session binds its own conversation, so its
  // children are addressable without a bundle row opting in.
  const messaging = config.messaging !== false
  const parentRunId = config.parentRunId || HOST_RUN_ID
  const runtime =
    deps.runtime ??
    // The host context offers no logger, so delivery errors go to stderr.
    createMessagingRuntime({
      dirFor: (parent) => workingDirectoryOf(ctx, parent),
      onError: (error) => console.error('[dsh-avenor] inbound delivery error:', error),
    })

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
      makeSeam({ selection: selectionOf(config), messaging, parentRunId }),
      messaging ? runtime : undefined,
    ),
  )
  ctx.tools.register(answerToolDefinition(answer))

  // The tools speak through the runtime, which routes each call by the
  // calling session: activation starts no broker work.
  ctx.tools.register(messageToolDefinition(runtime))
  ctx.tools.register(peersToolDefinition(runtime))
  for (const definition of controlToolDefinitions(deps.control)) ctx.tools.register(definition)
  return runtime
}

/**
 * The parent's directory, for naming its conversation; undefined when no
 * directory is known for the session — a conversation the host cannot place
 * must not be named after the harness process's own cwd.
 */
export function workingDirectoryOf(ctx: HostContext, parent: ParentAgent): string | undefined {
  const service = ctx.workingDirectory
  if (!service) return undefined
  try {
    return service.get(parent.session) || undefined
  } catch {
    return undefined
  }
}

/**
 * Cordis entry point. `config` is the patch row's `config` object, so a profile
 * chooses the delegated child's route in YAML rather than in code.
 */
export function apply(ctx: HostContext, config: HostConfig = {}, deps: RegisterDeps = {}): void {
  const runtime = register(ctx, config, deps)
  // Cordis runs the effect callback now and its returned disposer on unload.
  if (ctx.effect) ctx.effect(() => () => runtime.stop())
}
