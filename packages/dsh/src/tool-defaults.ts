import { Supervisor, killTool, promptTool, resultTool, spawnTool, statusTool } from '@dougbots/avenor-core'
import type { CoreTools } from './provider.js'
import type { ControlTools } from './control-tools.js'

/**
 * Core's control tools wrapped once, so the provider lifecycle seam and the
 * registered control tools share one wrapper per call: a change to how this
 * package calls core happens here, not in two default sets.
 */
const passThroughResult = (request: Parameters<typeof resultTool>[0]) => resultTool(request)
const passThroughKill = (request: Parameters<typeof killTool>[0]) => killTool(request)
const passThroughPrompt = (request: Parameters<typeof promptTool>[0]) => promptTool(request)

/**
 * Both injection seams' defaults live here, and the one convention they carry
 * — awaiting `Supervisor.get()` before first use — is stated once.
 */
export const defaultControlTools: ControlTools = {
  status: (request) => statusTool(request),
  result: passThroughResult,
  kill: passThroughKill,
  prompt: passThroughPrompt,
}

export const defaultCoreTools: CoreTools = {
  // The supervisor owns the broker process; starting it belongs to the real
  // implementation, not to the seam's lifecycle rules.
  async spawn(request) {
    await Supervisor.get()
    return spawnTool(request)
  },
  result: passThroughResult,
  kill: passThroughKill,
}
