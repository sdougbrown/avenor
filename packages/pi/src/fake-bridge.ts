import type {
  BridgeInboundAskNotification,
  BridgeInitResult,
  BridgeLifecycleNoticeNotification,
  BridgeNotification,
  BridgeNoticeNotification,
  BridgePublishResult,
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
import type { PiBridge } from './bridge.js'

export type ToolCallOptions = { sessionId?: string; signal?: AbortSignal }
export type ToolHandler = (args: Record<string, any>, options?: ToolCallOptions) => BridgeToolCallResult | Promise<BridgeToolCallResult>

export function emptyBridgeSnapshot(
  runId = 'run-1',
  identity: Partial<BridgeRunSnapshot['identity']> = {},
): BridgeRunSnapshot {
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
          label: args.label ?? 'test run',
          supervisor_id: '/tmp/avenor.sock',
          parent_route: Boolean(args.messaging),
        },
      }
    case 'status':
      return {
        text: '',
        is_error: false,
        structured: args.run_id
          ? {
              run_id: args.run_id,
              runtime_id: 'rt-1',
              label: args.run_id,
              status: 'running',
              latest_seq: 0,
            }
          : { runs: [], count: 0 },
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
      return { text: 'peers', is_error: false, structured: { peers: [] } }
    case 'group':
      return { text: 'ok', is_error: false, structured: { action: args.action ?? 'list', outcome: 'ok', groups: [] } }
    default:
      return { text: '', is_error: false, structured: {} }
  }
}

export interface FakeBridgeOptions {
  mode?: 'host' | 'child'
}

export function fakeBridge(options: FakeBridgeOptions = {}) {
  const state = {
    started: 0,
    closed: 0,
    mode: options.mode ?? 'host' as 'host' | 'child',
    toolCalls: [] as Array<{ tool: string; args: Record<string, any>; options?: ToolCallOptions }>,
    bindCalls: [] as BridgeSessionBindParams[],
    unbindCalls: [] as string[],
    inboundCalls: [] as Array<{ sessionId: string; active: boolean }>,
    activityCalls: [] as BridgeSessionActivityParams[],
    harnessNameCalls: [] as BridgeSessionHarnessNameParams[],
    lastTurnCalls: [] as BridgeSessionLastTurnParams[],
    deliveryFailedCalls: [] as BridgeInboundDeliveryFailedParams[],
    nestedCountCalls: [] as Array<string | undefined>,
    watchCalls: [] as BridgeRunWatchParams[],
    unwatchCalls: [] as string[],
  }
  const toolHandlers = new Map<string, ToolHandler>()
  const listeners = new Set<(n: BridgeNotification) => void>()
  const bindings = new Map<string, { native?: string; runId: string; label: string; supervisorSocket: string }>()
  const watches = new Map<string, { runId: string; snapshot: BridgeRunSnapshot; watchers: Set<(s: BridgeRunSnapshot) => void> }>()
  let runCounter = 0
  let watchCounter = 0

  let bindHandler: ((params: BridgeSessionBindParams) => BridgeSessionBindResult | Promise<BridgeSessionBindResult>) | undefined
  let watchHandler: ((params: BridgeRunWatchParams) => BridgeRunWatchResult | Promise<BridgeRunWatchResult>) | undefined
  let harnessNameHandler: ((params: BridgeSessionHarnessNameParams) => BridgePublishResult | Promise<BridgePublishResult>) | undefined
  let activityHandler: ((params: BridgeSessionActivityParams) => BridgePublishResult | Promise<BridgePublishResult>) | undefined
  let lastTurnHandler: ((params: BridgeSessionLastTurnParams) => BridgePublishResult | Promise<BridgePublishResult>) | undefined
  let nestedCountsHandler: ((supervisorId?: string) => Record<string, number> | Promise<Record<string, number>>) | undefined
  let deliveryFailedHandler: ((params: BridgeInboundDeliveryFailedParams) => void | Promise<void>) | undefined

  function emitNotification(notification: BridgeNotification) {
    for (const listener of [...listeners]) {
      try { listener(notification) } catch { /* isolate */ }
    }
  }

  function closeWatch(watchId: string, reason: string, retryable = false) {
    const watch = watches.get(watchId)
    if (!watch) return
    watches.delete(watchId)
    emitNotification({
      jsonrpc: '2.0',
      method: 'run.closed',
      params: { watch_id: watchId, run_id: watch.runId, reason, retryable },
    } satisfies BridgeRunClosedNotification)
  }

  function currentWatch(runId: string): string {
    return [...watches.entries()].reverse().find(([, watch]) => watch.runId === runId)?.[0] ?? ''
  }

  const bridge: PiBridge = {
    async start(): Promise<BridgeInitResult> {
      state.started++
      return { protocol_version: 1, mode: state.mode, host: 'pi' }
    },
    async toolCall(tool, args = {}, callOptions) {
      state.toolCalls.push({ tool, args: args as Record<string, any>, ...(callOptions ? { options: callOptions } : {}) })
      const handler = toolHandlers.get(tool)
      if (handler) return handler(args as Record<string, any>, callOptions)
      return defaultToolResults(tool, args as Record<string, any>)
    },
    async sessionBind(params) {
      state.bindCalls.push(params)
      if (bindHandler) return bindHandler(params)
      const existing = bindings.get(params.session_id)
      if (existing && existing.native === (params.native_session_id ?? undefined)) {
        return { run_id: existing.runId, label: existing.label, supervisor_socket: existing.supervisorSocket }
      }
      const n = ++runCounter
      const runId = `${params.session_id}-run-${n}`
      const label = params.label ?? existing?.label ?? `${params.session_id}-test-${n}`
      const supervisorSocket = '/tmp/avenor.sock'
      bindings.set(params.session_id, {
        native: params.native_session_id ?? undefined,
        runId,
        label,
        supervisorSocket,
      })
      return { run_id: runId, label, supervisor_socket: supervisorSocket }
    },
    async sessionUnbind(sessionId) {
      state.unbindCalls.push(sessionId)
      bindings.delete(sessionId)
    },
    async sessionInbound(sessionId, active) {
      state.inboundCalls.push({ sessionId, active })
    },
    async sessionActivity(params) {
      state.activityCalls.push(params)
      const result = activityHandler ? await activityHandler(params) : { ok: true }
      return result ?? { ok: true }
    },
    async sessionHarnessName(params) {
      state.harnessNameCalls.push(params)
      const result = harnessNameHandler ? await harnessNameHandler(params) : { ok: true }
      return result ?? { ok: true }
    },
    async sessionLastTurn(params) {
      state.lastTurnCalls.push(params)
      const result = lastTurnHandler ? await lastTurnHandler(params) : { ok: true }
      return result ?? { ok: true }
    },
    async inboundDeliveryFailed(params) {
      state.deliveryFailedCalls.push(params)
      await deliveryFailedHandler?.(params)
      return { ok: true }
    },
    async nestedCounts(supervisorId) {
      state.nestedCountCalls.push(supervisorId)
      return nestedCountsHandler ? await nestedCountsHandler(supervisorId) : {}
    },
    async runWatch(params) {
      state.watchCalls.push(params)
      if (watchHandler) {
        const result = await watchHandler(params)
        const snapshot = result.snapshot ?? emptyBridgeSnapshot(params.run_id, { runtime_id: params.run_id })
        watches.set(result.watch_id, { runId: params.run_id, snapshot, watchers: new Set() })
        return { watch_id: result.watch_id, snapshot }
      }
      const watch_id = `watch-${++watchCounter}`
      const snapshot = emptyBridgeSnapshot(params.run_id, { runtime_id: params.run_id, session_id: 'child-session' })
      watches.set(watch_id, { runId: params.run_id, snapshot, watchers: new Set() })
      return { watch_id, snapshot }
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
      for (const id of [...watches.keys()]) closeWatch(id, 'bridge_disconnected')
      listeners.clear()
    },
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
    setLastTurn(handler: typeof lastTurnHandler) { lastTurnHandler = handler },
    setNestedCounts(handler: typeof nestedCountsHandler) { nestedCountsHandler = handler },
    setDeliveryFailed(handler: typeof deliveryFailedHandler) { deliveryFailedHandler = handler },
    emit(notification: BridgeNotification) { emitNotification(notification) },
    snapshot(params: { watchId?: string; runId?: string; snapshot: BridgeRunSnapshot }) {
      const runId = params.runId ?? params.snapshot.identity.run_id ?? 'run-1'
      const watch_id = params.watchId ?? currentWatch(runId)
      if (watch_id) {
        const watch = watches.get(watch_id)
        if (watch) watch.snapshot = params.snapshot
      }
      const n: BridgeRunSnapshotNotification = {
        jsonrpc: '2.0',
        method: 'run.snapshot',
        params: { watch_id, run_id: runId, snapshot: params.snapshot },
      }
      emitNotification(n)
    },
    closed(params: { watchId?: string; runId?: string; reason?: string; retryable?: boolean; finalSnapshot?: BridgeRunSnapshot }) {
      const runId = params.runId ?? params.finalSnapshot?.identity.run_id ?? 'run-1'
      const watch_id = params.watchId ?? currentWatch(runId)
      watches.delete(watch_id)
      const n: BridgeRunClosedNotification = {
        jsonrpc: '2.0',
        method: 'run.closed',
        params: {
          watch_id,
          run_id: runId,
          reason: params.reason ?? 'terminal',
          retryable: params.retryable ?? false,
          ...(params.finalSnapshot ? { final_snapshot: params.finalSnapshot } : {}),
        },
      }
      emitNotification(n)
    },
    inboundAsk(params: Partial<BridgeInboundAskNotification['params']> & { session_id?: string } = {}) {
      const n: BridgeInboundAskNotification = {
        jsonrpc: '2.0',
        method: 'inbound.ask',
        params: {
          session_id: params.session_id ?? 'pi',
          from_run_id: params.from_run_id ?? 'child-run',
          ...(params.sender ? { sender: params.sender } : {}),
          message_id: params.message_id ?? 'm-1',
          message: params.message ?? 'hello',
          expects_reply: params.expects_reply ?? false,
          answerable: params.answerable ?? true,
        },
      }
      emitNotification(n)
    },
    lifecycleNotice(params: Partial<BridgeLifecycleNoticeNotification['params']> = {}) {
      const n: BridgeLifecycleNoticeNotification = {
        jsonrpc: '2.0',
        method: 'lifecycle.notice',
        params: {
          session_id: params.session_id ?? 'pi',
          ...(params.message_id ? { message_id: params.message_id } : {}),
          notice: params.notice ?? { status: 'done', child_id: 'rt-1', body: 'Output: final answer' },
          raw_text: params.raw_text ?? '[avenor lifecycle: done] run "test run" (rt-1)\nOutput: final answer',
        },
      }
      emitNotification(n)
    },
    bridgeNotice(params: Partial<BridgeNoticeNotification['params']> = {}) {
      const n: BridgeNoticeNotification = {
        jsonrpc: '2.0',
        method: 'bridge.notice',
        params: {
          ...(params.session_id ? { session_id: params.session_id } : { session_id: 'pi' }),
          ...(params.text ? { text: params.text } : {}),
          scope: params.scope ?? 'central',
          code: params.code ?? 'publication_failed',
          message: params.message ?? 'notice',
          terminal: params.terminal ?? false,
        },
      }
      emitNotification(n)
    },
    nextWatchId() { return `watch-${++watchCounter}` },
  }
}
