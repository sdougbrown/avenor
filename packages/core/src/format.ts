import type { PromptMode, TerminalStatus } from './types.js'

const TERMINAL_STATUSES: ReadonlySet<string> = new Set<TerminalStatus>([
  'done',
  'failed',
  'timeout',
  'killed',
])

/** Whether a consumer-facing status is terminal. */
export function isTerminalStatus(status: string | undefined): status is TerminalStatus {
  return status !== undefined && TERMINAL_STATUSES.has(status)
}

export const SUPERVISOR_RUN_ID = 'supervisor'

export const PROMPT_MODES: readonly PromptMode[] = ['steer', 'follow-up', 'interrupt']

export function parsePromptMode(value: unknown): PromptMode {
  if (value === undefined || value === null || value === '') return 'follow-up'
  if (typeof value === 'string' && (PROMPT_MODES as readonly string[]).includes(value)) {
    return value as PromptMode
  }
  throw new Error(`invalid prompt mode ${JSON.stringify(value)}: want steer, follow-up, or interrupt`)
}
