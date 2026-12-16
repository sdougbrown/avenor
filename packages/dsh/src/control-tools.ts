import type { ToolDefinitionLike } from './answer-tool.js'
import { optionalString, renderTextOrDump, requiredString, toolOutputSchema } from './answer-tool.js'
import { parsePromptMode, type PromptMode, type StatusView } from '@dougbots/avenor-core'
import { defaultControlTools } from './tool-defaults.js'

export const STATUS_TOOL_NAME = 'avenor_status'
export const RESULT_TOOL_NAME = 'avenor_result'
export const KILL_TOOL_NAME = 'avenor_kill'
export const PROMPT_TOOL_NAME = 'avenor_prompt'
export const promptModes = ['steer', 'follow-up', 'interrupt'] as const satisfies readonly PromptMode[]

/**
 * A waiting result with no caller timeout would poll core forever; this is the
 * default bound, matching pi's background-after value.
 */
export const DEFAULT_RESULT_WAIT_TIMEOUT = '120s'

/** Pinned to core's StatusView so a new view value cannot be dropped here. */
export const statusViews = ['lifecycle', 'full'] as const satisfies readonly StatusView[]

export interface StatusRequest {
  readonly runId?: string
  readonly view?: StatusView
  readonly supervisorId?: string
}

export interface ResultRequest {
  readonly runId: string
  readonly wait?: boolean
  readonly timeout?: string
  readonly supervisorId?: string
}

export interface KillRequest {
  readonly runId: string
  readonly supervisorId?: string
}

export interface PromptRequest {
  readonly runId: string
  readonly prompt: string
  readonly mode?: PromptMode
  readonly supervisorId?: string
}

/** The control calls these tools make; injectable so tests need no broker. */
export interface ControlTools {
  status(request: StatusRequest): Promise<unknown>
  result(request: ResultRequest): Promise<unknown>
  kill(request: KillRequest): Promise<unknown>
  prompt(request: PromptRequest): Promise<unknown>
}

const controlDefaults = defaultControlTools

/**
 * The registry validates a tool's canonical output as lossless JSON, and a
 * control result can carry `undefined` fields (`stop_reason`, `output`, …).
 * Round-tripping drops those rather than failing the whole call.
 */
function jsonSafe(value: unknown): unknown {
  return JSON.parse(JSON.stringify(value ?? null)) as unknown
}

/**
 * One control tool per verb. These act on the session's supervisor, not on the
 * bound conversation: they read and stop any run it knows, including one this
 * session never spawned.
 */
export function controlToolDefinitions(control: ControlTools = controlDefaults): ToolDefinitionLike[] {
  return [
    {
      name: STATUS_TOOL_NAME,
      description:
        'Report Avenor run status: one run, or every run on the supervisor. The result carries ' +
        'pending_permission when a run is blocked, so it is also how a stalled delegation is found ' +
        'after its notice was missed.',
      parameters: {
        type: 'object',
        properties: {
          run_id: { type: 'string', description: 'Run id, label, or runtime id. Omit to list every run.' },
          view: {
            type: 'string',
            enum: [...statusViews],
            description: 'lifecycle omits final output and diagnostics; full is the default.',
          },
          supervisor_id: { type: 'string', description: 'Reuse an existing supervisor by socket path' },
        },
        required: [],
      },
      output: { schema: toolOutputSchema, render: (_args, value) => renderTextOrDump(value) },
      execute: async (args) => jsonSafe(await control.status(parseStatus(args))),
    },
    {
      name: RESULT_TOOL_NAME,
      description:
        'Read a finished Avenor run’s final output. A delegation from this session already delivers ' +
        'its result when the child settles, so this is for a run you did not spawn, one whose notice ' +
        'was compacted away, or one read after a restart. It does not wait unless wait is true.',
      parameters: {
        type: 'object',
        properties: {
          run_id: { type: 'string', description: 'Run id, label, or runtime id.' },
          wait: {
            type: 'boolean',
            description: 'Block until the run finishes (default false: report what is ready now).',
          },
          timeout: {
            type: 'string',
            description:
              'Bound on the wait, such as 90s or 5m. Only used when wait is true; defaults to 120000ms when waiting.',
          },
          supervisor_id: { type: 'string', description: 'Reuse an existing supervisor by socket path' },
        },
        required: ['run_id'],
      },
      output: { schema: toolOutputSchema, render: (_args, value) => renderTextOrDump(value) },
      execute: async (args) => jsonSafe(await control.result(parseResult(args))),
    },
    {
      name: KILL_TOOL_NAME,
      description:
        'Cancel an Avenor run. The delegation has no other stop path: a child that hangs, or one ' +
        'blocked on a permission nobody will answer, keeps its slot until this is called.',
      parameters: {
        type: 'object',
        properties: {
          run_id: { type: 'string', description: 'Run id, label, or runtime id.' },
          supervisor_id: { type: 'string', description: 'Reuse an existing supervisor by socket path' },
        },
        required: ['run_id'],
      },
      output: { schema: toolOutputSchema, render: (_args, value) => renderTextOrDump(value) },
      execute: async (args) => jsonSafe(await control.kill(parseKill(args))),
    },
    {
      name: PROMPT_TOOL_NAME,
      description:
        'Send a prompt to an ongoing Avenor run. mode selects how it meets the current turn: ' +
        'steer delivers into the active turn before its next model call (starting the next turn ' +
        'when idle), follow-up (the default) queues it for the next turn, and interrupt stops the ' +
        'current turn and runs this prompt next.',
      parameters: {
        type: 'object',
        properties: {
          run_id: { type: 'string', description: 'Run id, label, or runtime id.' },
          prompt: { type: 'string', description: 'Prompt text to send.' },
          mode: {
            type: 'string',
            enum: [...promptModes],
            description: 'Delivery mode (default follow-up).',
          },
          supervisor_id: { type: 'string', description: 'Reuse an existing supervisor by socket path' },
        },
        required: ['run_id', 'prompt'],
      },
      output: { schema: toolOutputSchema, render: (_args, value) => renderTextOrDump(value) },
      execute: async (args) => jsonSafe(await control.prompt(parsePrompt(args))),
    },
  ]
}

function parseStatus(args: unknown): StatusRequest {
  const record = objectOf(args)
  const runId = optionalString(record, 'run_id')
  const view = record.view
  if (view !== undefined && !(statusViews as readonly string[]).includes(view as string)) {
    throw new Error(`view must be ${statusViews.join(' or ')}`)
  }
  const statusView = view === undefined ? undefined : (view as StatusView)
  const supervisorId = optionalString(record, 'supervisor_id')
  return {
    ...(runId === undefined ? {} : { runId }),
    ...(statusView === undefined ? {} : { view: statusView }),
    ...(supervisorId === undefined ? {} : { supervisorId }),
  }
}

function parseResult(args: unknown): ResultRequest {
  const record = objectOf(args)
  const runId = requiredString(record, 'run_id')
  const wait = record.wait
  if (wait !== undefined && typeof wait !== 'boolean') throw new Error('wait must be a boolean')
  const timeout = optionalString(record, 'timeout')
  const boundedTimeout = wait === true && timeout === undefined ? DEFAULT_RESULT_WAIT_TIMEOUT : timeout
  const supervisorId = optionalString(record, 'supervisor_id')
  return {
    runId,
    wait: wait === true,
    ...(boundedTimeout === undefined ? {} : { timeout: boundedTimeout }),
    ...(supervisorId === undefined ? {} : { supervisorId }),
  }
}

function parseKill(args: unknown): KillRequest {
  const record = objectOf(args)
  const supervisorId = optionalString(record, 'supervisor_id')
  return {
    runId: requiredString(record, 'run_id'),
    ...(supervisorId === undefined ? {} : { supervisorId }),
  }
}

function parsePrompt(args: unknown): PromptRequest {
  const record = objectOf(args)
  const supervisorId = optionalString(record, 'supervisor_id')
  const mode = record.mode
  if (mode !== undefined && !(promptModes as readonly string[]).includes(mode as string)) {
    throw new Error(`mode must be ${promptModes.join(', ')}`)
  }
  return {
    runId: requiredString(record, 'run_id'),
    prompt: requiredString(record, 'prompt'),
    ...(mode === undefined ? {} : { mode: parsePromptMode(mode) }),
    ...(supervisorId === undefined ? {} : { supervisorId }),
  }
}

function objectOf(args: unknown): Record<string, unknown> {
  if (typeof args !== 'object' || args === null) throw new Error('args must be an object')
  return args as Record<string, unknown>
}
