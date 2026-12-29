import type {
  BridgeInboundAskNotification,
  BridgeInitResult,
  BridgeLifecycleNoticeNotification,
  BridgeNotification,
  BridgeRunClosedNotification,
  BridgeRunSnapshot,
  BridgeRunSnapshotNotification,
  BridgeRunWatchParams,
  BridgeRunWatchResult,
  BridgeSessionActivityParams,
  BridgeSessionBindParams,
  BridgeSessionBindResult,
  BridgeSessionHarnessNameParams,
  BridgeSessionLastTurnParams,
  BridgeToolCallResult,
  BridgeInboundDeliveryFailedParams,
} from '@dougbots/avenor-core'
import type { OpenCodeBridge } from './core.js'

export type ToolCallOptions = { sessionId?: string; signal?: AbortSignal }
export type ToolHandler = (args: Record<string, any>, options?: ToolCallOptions) => BridgeToolCallResult | Promise<BridgeToolCallResult>

export function emptyBridgeSnapshot(runId = 'run-1', identity: BridgeRunSnapshot['identity'] = {}): BridgeRunSnapshot {
  return {
    identity: { run_id: runId, ...identity },
    limits: {
      transcript_entries: 64,
      text_chars: 4_000,
      tool_preview_chars: 1_000,
      tools: 24,
      permissions: 16,
      legacy_keys: 128,
    },
    ended: false,
    assistant_text: '',
    thought_text: '',
    user_text: '',
    transcript: [],
    tools: [],
    live_tools: [],
    permissions: [],
  }
}

const defaultToolResults = (tool: string, args: Record<string, any>): BridgeToolCallResult => {
  switch (tool) {
    case 'spawn':
      return {
        text: '',
        is_error: false,
        structured: {
          run_id: 'run-1',
          runtime_id: 'rt-1',
          label: 'test run',
          supervisor_id: '/tmp/avenor.sock',
          parent_route: Boolean(args.messaging),
        },
      }
    case 'status':
      return {
        text: '',
        is_error: false,
        structured: {
          run_id: args.run_id ?? 'run-1',
          runtime_id: 'rt-1',
          session_id: 'child-session',
          status: 'running',
          latest_seq: 0,
        },
      }
    case 'result':
      return {
        text: '',
        is_error: false,
        structured: {
          run_id: args.run_id ?? 'run-1',
          label: 'test run',
          status: 'done',
          ready: true,
          output: 'final answer',
        },
      }
    case 'inspect': {
      const snapshot = emptyBridgeSnapshot(args.run_id ?? 'run-1', {
        runtime_id: 'rt-1',
        session_id: 'child-session',
        run_label: 'test run',
      })
      snapshot.phase = 'done'
      snapshot.latest_seq = 5
      snapshot.ended = true
      snapshot.final_output = 'final answer'
      snapshot.transcript = [{
        kind: 'assistant', event: 'agent.message_chunk', source_event: 'agent.message_chunk', text: 'final answer',
      }]
      return {
        text: '',
        is_error: false,
        structured: {
          run_id: args.run_id ?? 'run-1',
          label: 'test run',
          status: {
            run_id: args.run_id ?? 'run-1',
            label: 'test run',
            status: 'done',
            runtime_id: 'rt-1',
            session_id: 'child-session',
            latest_seq: 5,
            final_output: 'final answer',
          },
          snapshot,
          transcript: snapshot.transcript,
          tools: [],
          live_tools: [],
          permissions: [],
          final_output: 'final answer',
        },
      }
    }
    case 'events':
      return { text: '', is_error: false, structured: { events: [], latest_seq: 0 } }
    case 'answer_permission':
      return { text: '', is_error: false, structured: { ok: true } }
    case 'prompt':
      return {
        text: '',
        is_error: false,
        structured: { accepted: true, run_id: args.run_id, runtime_id: 'rt-1', mode: args.mode ?? 'follow-up' },
      }
    case 'kill':
      return {
        text: '',
        is_error: false,
        structured: { killed: true, run_id: args.run_id, runtime_id: 'rt-1' },
      }
    case 'shutdown':
      return { text: '', is_error: false, structured: { ok: true, cleaned_up: [] } }
    case 'workflow':
      return { text: '', is_error: false, structured: {} }
    case 'message':
      return {
        text: 'sent',
        is_error: false,
        structured: { action: args.action ?? 'tell', outcome: 'sent', text: 'sent' },
      }
    case 'peers':
      return { text: '', is_error: false, structured: { peers: [] } }
    case 'group':
      return { text: '', is_error: false, structured: { action: args.action ?? 'list', outcome: 'ok', groups: [] } }
    default:
      return { text: '', is_error: false, structured: {} }
  }
}

export function fakeBridge() {
  const state = {
    started: 0,
    closed: 0,
    toolCalls: [] as Array<{ tool: string; args: Record<string, any>; options?: ToolCallOptions }>,
    bindCalls: [] as BridgeSessionBindParams[],
    unbindCalls: [] as string[],
    inboundCalls: [] as Array<{ sessionId: string; active: boolean }>,
    activityCalls: [] as BridgeSessionActivityParams[],
    harnessNameCalls: [] as BridgeSessionHarnessNameParams[],
    lastTurnCalls: [] as BridgeSessionLastTurnParams[],
    deliveryFailedCalls: [] as BridgeInboundDeliveryFailedParams[],
    watchCalls: [] as BridgeRunWatchParams[],
    unwatchCalls: [] as string[],
  }
  const toolHandlers = new Map<string, ToolHandler>()
  const listeners = new Set<(n: BridgeNotification) => void>()
  let bindHandler: (params: BridgeSessionBindParams) => BridgeSessionBindResult | Promise<BridgeSessionBindResult> = params => ({
    run_id: `oc-run-${params.session_id}`,
    supervisor_socket: '/tmp/avenor.sock',
    label: params.label ?? 'opencode-test',
  })
  let watchHandler: (params: BridgeRunWatchParams) => BridgeRunWatchResult | Promise<BridgeRunWatchResult> = params => ({
    watch_id: `watch-${++watchCounter}`,
    snapshot: emptyBridgeSnapshot(params.run_id, { runtime_id: 'rt-1', session_id: 'child-session', run_label: 'test run' }),
  })
  let harnessNameHandler: (params: BridgeSessionHarnessNameParams) => { ok: true; refused?: boolean; message?: string } | Promise<{ ok: true; refused?: boolean; message?: string }> = () => ({ ok: true })
  let activityHandler: (params: BridgeSessionActivityParams) => void | Promise<void> = () => {}
  let inboundHandler: (sessionId: string, active: boolean) => void | Promise<void> = () => {}
  let lastTurnHandler: (params: BridgeSessionLastTurnParams) => void | Promise<void> = () => {}
  let deliveryFailedHandler: (params: BridgeInboundDeliveryFailedParams) => void | Promise<void> = () => {}

  let watchCounter = 0
  const watches = new Map<string, string>()
  const currentWatch = (run: string) => [...watches].reverse().find(([, id]) => id === run)?.[0] ?? ''
  function closeWatch(watch_id: string, reason: string) {
    const run_id = watches.get(watch_id)
    if (!run_id) return
    watches.delete(watch_id)
    for (const listener of listeners) listener({
      jsonrpc: '2.0', method: 'run.closed', params: { watch_id, run_id, reason, retryable: false },
    })
  }

  const bridge: OpenCodeBridge = {
    async start(): Promise<BridgeInitResult> {
      state.started++
      return { protocol_version: 1, mode: 'host', host: 'opencode' }
    },
    async toolCall(tool, args = {}, options) {
      state.toolCalls.push({ tool, args: args as Record<string, any>, ...(options ? { options } : {}) })
      const handler = toolHandlers.get(tool)
      if (handler) return handler(args as Record<string, any>, options)
      return defaultToolResults(tool, args as Record<string, any>)
    },
    async sessionBind(params) {
      state.bindCalls.push(params)
      return bindHandler(params)
    },
    async sessionUnbind(sessionId) {
      state.unbindCalls.push(sessionId)
    },
    async sessionInbound(sessionId, active) {
      state.inboundCalls.push({ sessionId, active })
      await inboundHandler(sessionId, active)
    },
    async sessionActivity(params) {
      state.activityCalls.push(params)
      await activityHandler(params)
      return { ok: true }
    },
    async sessionHarnessName(params) {
      state.harnessNameCalls.push(params)
      return harnessNameHandler(params)
    },
    async sessionLastTurn(params) {
      await lastTurnHandler(params)
      state.lastTurnCalls.push(params)
      return { ok: true }
    },
    async inboundDeliveryFailed(params) {
      state.deliveryFailedCalls.push(params)
      await deliveryFailedHandler(params)
      return { ok: true }
    },
    async runWatch(params) {
      state.watchCalls.push(params)
      const result = await watchHandler(params)
      watches.set(result.watch_id, params.run_id)
      return result
    },
    async runUnwatch(watchId) {
      state.unwatchCalls.push(watchId)
      closeWatch(watchId, 'unwatch')
      return { ok: true }
    },
    onNotification(listener) {
      listeners.add(listener)
      return () => { listeners.delete(listener) }
    },
    async close() {
      state.closed++
      for (const id of watches.keys()) closeWatch(id, 'bridge_disconnected')
    },
    // Fake-side helpers used only by tests (not part of the bridge contract).
    ...({} as object),
  }

  return {
    bridge,
    state,
    setTool(tool: string, handler: ToolHandler | BridgeToolCallResult) {
      toolHandlers.set(tool, typeof handler === 'function' ? handler : () => handler)
    },
    setBind(handler: typeof bindHandler) { bindHandler = handler },
    setWatch(handler: typeof watchHandler) { watchHandler = handler },
    setHarnessName(handler: typeof harnessNameHandler) { harnessNameHandler = handler },
    setActivity(handler: typeof activityHandler) { activityHandler = handler },
    setInbound(handler: typeof inboundHandler) { inboundHandler = handler },
    setLastTurn(handler: typeof lastTurnHandler) { lastTurnHandler = handler },
    setDeliveryFailed(handler: typeof deliveryFailedHandler) { deliveryFailedHandler = handler },
    emit(notification: BridgeNotification) {
      for (const listener of [...listeners]) listener(notification)
    },
    snapshot(params: { watchId?: string; runId?: string; snapshot: BridgeRunSnapshot }) {
      const n: BridgeRunSnapshotNotification = {
        jsonrpc: '2.0',
        method: 'run.snapshot',
        params: {
          watch_id: params.watchId ?? currentWatch(params.runId ?? 'run-1'),
          run_id: params.runId ?? params.snapshot.identity.run_id ?? 'run-1',
          snapshot: params.snapshot,
        },
      }
      this.emit(n)
    },
    closed(params: { watchId?: string; runId?: string; reason?: string; retryable?: boolean; finalSnapshot?: BridgeRunSnapshot }) {
      const n: BridgeRunClosedNotification = {
        jsonrpc: '2.0',
        method: 'run.closed',
        params: {
          watch_id: params.watchId ?? currentWatch(params.runId ?? 'run-1'),
          run_id: params.runId ?? 'run-1',
          reason: params.reason ?? 'terminal',
          retryable: params.retryable ?? false,
          ...(params.finalSnapshot ? { final_snapshot: params.finalSnapshot } : {}),
        },
      }
      watches.delete(n.params.watch_id)
      this.emit(n)
    },
    inboundAsk(params: Partial<BridgeInboundAskNotification['params']> & { session_id?: string } = {}) {
      const n: BridgeInboundAskNotification = {
        jsonrpc: '2.0',
        method: 'inbound.ask',
        params: {
          session_id: params.session_id ?? 'orchestrator-session',
          from_run_id: params.from_run_id ?? 'child-run',
          ...(params.sender ? { sender: params.sender } : {}),
          message_id: params.message_id ?? 'm-1',
          message: params.message ?? 'hello',
          expects_reply: params.expects_reply ?? false,
          answerable: params.answerable ?? true,
        },
      }
      this.emit(n)
    },
    lifecycleNotice(params: Partial<BridgeLifecycleNoticeNotification['params']> = {}) {
      const n: BridgeLifecycleNoticeNotification = {
        jsonrpc: '2.0',
        method: 'lifecycle.notice',
        params: {
          session_id: params.session_id ?? 'orchestrator-session',
          ...(params.message_id ? { message_id: params.message_id } : {}),
          notice: params.notice ?? { status: 'done', child_id: 'rt-1', body: 'Output: final answer' },
          raw_text: params.raw_text ?? '[avenor lifecycle: done] run "test run" (rt-1)\nOutput: final answer',
        },
      }
      this.emit(n)
    },
    nextWatchId() { return `watch-${++watchCounter}` },
  }
}
