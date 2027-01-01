import type { DshBridge } from './messaging.js'
import type { CoreTools } from './provider.js'
import type { AnswerDeps } from './answer-tool.js'
import type { ControlTools, ResultRequest, KillRequest } from './control-tools.js'

export async function callTool<T>(bridge: DshBridge, tool: string, args: object, options?: { sessionId?: string; signal?: AbortSignal }): Promise<T> {
  await bridge.start()
  const result = await bridge.toolCall(tool, args, options)
  if (result.is_error) throw new Error(result.text || result.error_code)
  const value = result.structured
  return (result.text ? { ...value as object, text: result.text } : value) as T
}

// The provider and the registered controls share the same wire conversions.
export function bridgeTools(bridge: DshBridge): CoreTools & ControlTools & AnswerDeps {
  return {
    spawn({ sessionId, parent_run_id: _parent, rosterFile, rosterEntry, ...args }) {
      return callTool(bridge, 'spawn', { ...args, roster_file: rosterFile, roster_entry: rosterEntry }, { sessionId })
    },
    async result({ runId, supervisorId, wait, timeout, signal }: ResultRequest & { signal?: AbortSignal }) {
      type Result = Awaited<ReturnType<CoreTools['result']>>
      const result = await callTool<Result & { permission?: Result['pending_permission'] }>(
        bridge, 'result', { run_id: runId, supervisor_id: supervisorId, wait, timeout }, { signal },
      )
      return { ...result, pending_permission: result.permission ?? result.pending_permission }
    },
    kill({ runId, supervisorId }: KillRequest) {
      return callTool(bridge, 'kill', { run_id: runId, supervisor_id: supervisorId })
    },
    status({ runId, supervisorId, view }) {
      return callTool(bridge, 'status', { run_id: runId, supervisor_id: supervisorId, view })
    },
    prompt({ runId, supervisorId, prompt, mode }) {
      return callTool(bridge, 'prompt', { run_id: runId, supervisor_id: supervisorId, prompt, mode })
    },
    answer({ runId, supervisorId, requestId, optionId, message }) {
      return callTool(bridge, 'answer_permission', {
        run_id: runId, supervisor_id: supervisorId, request_id: requestId, option_id: optionId, message,
      })
    },
  }
}
