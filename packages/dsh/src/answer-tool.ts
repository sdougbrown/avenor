import type { ContentBlock } from './types.js'

export const ANSWER_TOOL_NAME = 'avenor_answer_permission'

export interface AnswerRequest {
  readonly runId: string
  readonly optionId: string
  readonly supervisorId?: string
  readonly requestId?: string
  readonly message?: string
}

export interface AnswerDeps {
  answer(request: AnswerRequest): Promise<{ ok: boolean }>
}

/** The bit of the executor's context a tool needs to know who is calling. */
export interface ToolExecContext {
  readonly agent?: { readonly session?: { readonly id?: string } }
}

/**
 * A tool definition as `ctx.tools.register` consumes it.
 *
 * Normally authored with `defineTool` from `@deepseek-ai/dsh-tools`, which
 * compiles the schema DSL and wraps `execute` with argument validation. A
 * bundle cannot import that module — DSH resolves shipped packages for *loader
 * rows*, not for imports from a plugin's own JS — so this declares the same
 * contract directly, in plain JSON Schema, and validates its own arguments.
 */
export interface ToolDefinitionLike {
  readonly name: string
  readonly description: string
  readonly parameters: {
    readonly type: 'object'
    readonly properties: Record<string, unknown>
    readonly required?: readonly string[]
  }
  readonly output: {
    readonly schema: unknown
    render(args: unknown, value: unknown): ContentBlock[]
  }
  execute(args: unknown, exec?: ToolExecContext): Promise<unknown>
}

/**
 * The raw JSON Schema the registry accepts for a tool's output: no authoring
 * DSL types. `tools.register` asserts this raw subset, where the only types
 * are object/array/string/number/integer/boolean/null — `{ type: 'json' }`, the
 * DSL's shorthand, throws at registration and rolls the whole plugin back,
 * tools included. One hoisted constant so the registry contract is stated once.
 */
export const toolOutputSchema = { type: 'object', properties: {}, additionalProperties: true }

/**
 * The shared render convention: a result's `text` field wins when it is a
 * non-empty string, otherwise the whole value is dumped as JSON.
 */
export function renderTextOrDump(value: unknown): ContentBlock[] {
  const record = (value ?? {}) as { text?: unknown }
  const text =
    typeof record.text === 'string' && record.text !== '' ? record.text : JSON.stringify(value)
  return [{ type: 'text', text }]
}

/**
 * Argument-string validation shared with the control tools: one copy so the
 * empty-string rule and error wording are stated once.
 */
export function requiredString(record: Record<string, unknown>, key: string): string {
  const value = optionalString(record, key)
  if (value === undefined) throw new Error(`${key} is required`)
  return value
}

export function optionalString(record: Record<string, unknown>, key: string): string | undefined {
  const value = record[key]
  if (value === undefined) return undefined
  if (typeof value !== 'string' || value === '') throw new Error(`${key} must be a non-empty string`)
  return value
}

/**
 * The tool speaks the same snake_case contract as the control tools
 * (`run_id`, `option_id`, `supervisor_id`); the parser maps to the core
 * answer call's camelCase args. A camelCase body is rejected: the
 * model-facing contract changed deliberately.
 */
function parseAnswerRequest(args: unknown): AnswerRequest {
  if (typeof args !== 'object' || args === null) throw new Error('args must be an object')
  const record = args as Record<string, unknown>
  const runId = requiredString(record, 'run_id')
  const optionId = requiredString(record, 'option_id')
  const supervisorId = optionalString(record, 'supervisor_id')
  const requestId = optionalString(record, 'request_id')
  const message = optionalString(record, 'message')
  return {
    runId,
    optionId,
    ...(supervisorId === undefined ? {} : { supervisorId }),
    ...(requestId === undefined ? {} : { requestId }),
    ...(message === undefined ? {} : { message }),
  }
}

/**
 * The tool the orchestrator calls to answer a blocked child. The option ids
 * come from the request Avenor reported (`allow_once`, `allow_always`, `deny`
 * today), never hardcoded here.
 */
export function answerToolDefinition(deps: AnswerDeps): ToolDefinitionLike {
  return {
    name: ANSWER_TOOL_NAME,
    description:
      'Answer a permission request from an Avenor run you delegated. Parameters are snake_case ' +
      '(run_id, option_id, supervisor_id), matching the control tools. Pass run_id and one of ' +
      'the option ids from the request; the run continues or stops accordingly. Pass a message ' +
      'too when the chosen option is marked "requires a message".',
    parameters: {
      type: 'object',
      properties: {
        run_id: {
          type: 'string',
          description: 'Run id reported in the permission notice.',
        },
        option_id: {
          type: 'string',
          description: 'One option id from the notice, e.g. allow_once, allow_always, or deny.',
        },
        supervisor_id: {
          type: 'string',
          description: 'Reuse an existing supervisor by socket path',
        },
        request_id: {
          type: 'string',
          description: 'Request id from the notice; omit to answer the currently pending one.',
        },
        message: {
          type: 'string',
          description:
            'Write-in response text. Required only when the selected option is marked "requires a message".',
        },
      },
      required: ['run_id', 'option_id'],
    },
    output: {
      schema: {
        type: 'object',
        properties: { ok: { type: 'boolean' } },
        required: ['ok'],
      },
      render: (_args, value) => {
        const ok = (value as { ok?: unknown } | null)?.ok === true
        return [
          {
            type: 'text',
            text: ok ? 'The permission answer was accepted.' : 'The permission answer was not accepted.',
          },
        ]
      },
    },
    execute: async (args) => deps.answer(parseAnswerRequest(args)),
  }
}
