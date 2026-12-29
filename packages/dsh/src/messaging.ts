import { SUPERVISOR_RUN_ID, type BridgeClient } from '@dougbots/avenor-core'
import { inboundMessage } from './inbound.js'
import type { ParentAgent } from './types.js'
import type { DelegationTracker } from './provider.js'
import { callTool } from './tool-defaults.js'

export const HOST_RUN_ID = SUPERVISOR_RUN_ID
export type DshBridge = Pick<BridgeClient, 'start' | 'sessionBind' | 'sessionInbound' | 'toolCall' | 'onNotification' | 'close'>

export interface MessagingSurface {
  message(args: unknown, sessionId?: string): Promise<unknown>
  peers(args: unknown, sessionId?: string): Promise<unknown>
}

export interface MessagingRuntime extends MessagingSurface, DelegationTracker {
  parentFor(runId: string): ParentAgent | undefined
  stop(): Promise<void>
}

interface MessagingRuntimeOptions {
  bridge: DshBridge
  dirFor?: (parent: ParentAgent) => string | undefined
  onError?: (error: unknown) => void
}

export function createMessagingRuntime({ bridge, dirFor, onError }: MessagingRuntimeOptions): MessagingRuntime {
  const parents = new Map<string, ParentAgent>()
  const parentFor = (runId: string) => parents.get(runId)
  const unsubscribe = bridge.onNotification(notification => {
    if (notification.method !== 'inbound.ask') return
    const ask = notification.params
    const parent = parentFor(ask.from_run_id) ?? parentFor(ask.sender ?? '')
    if (!parent || parent.session?.id !== ask.session_id) return
    const message = inboundMessage({ ...ask, expects_reply: ask.expects_reply && ask.answerable })
    if (parent.status === 'running') parent.inject(message)
    else parent.followup(message)
  })

  async function bind(sessionId: string, seed?: { dir?: string }) {
    await bridge.start()
    const result = await bridge.sessionBind({ session_id: sessionId, ...seed })
    return { runId: result.run_id }
  }

  async function route(tool: 'message' | 'peers', args: unknown, sessionId?: string) {
    if (!args || typeof args !== 'object') throw new Error('args must be an object')
    if (sessionId !== undefined) await bind(sessionId)
    return callTool(bridge, tool, args, { sessionId })
  }

  // The bridge executes requests concurrently. Order toggles for one session
  // so a quick dispose/restart cannot leave the new delegation without an inbox.
  const pending = new Map<string, Promise<void>>()
  function inbound(id: string, active: boolean) {
    const next = (pending.get(id) ?? Promise.resolve())
      .then(() => bridge.sessionInbound(id, active))
      .catch(error => onError?.(error))
      .finally(() => { if (pending.get(id) === next) pending.delete(id) })
    pending.set(id, next)
  }

  return {
    message: (args, sessionId) => route('message', args, sessionId),
    peers: (args, sessionId) => route('peers', args, sessionId),
    bind,
    dirFor,
    parentFor,
    remember(runId, parent) { parents.set(runId, parent) },
    forget(runId) { parents.delete(runId) },
    ensureInbound: id => inbound(id, true),
    stopInbound: id => inbound(id, false),
    stop() {
      unsubscribe()
      parents.clear()
      return bridge.close()
    },
  }
}
