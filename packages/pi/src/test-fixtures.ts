// Shared test fixtures for the pi extension test suites. Kept out of the
// *.test.ts files so every suite builds its harness from one set.
import { mock } from 'bun:test'
import type { InspectResult, RunPermissionSummary, RunSnapshotView, StatusResult } from '@dougbots/avenor-core'
import type { ExtensionDeps, ExtensionOptions } from './index.js'
import type { PiBridge } from './bridge.js'
import { createExtension } from './index.js'
import { fakeBridge, type ToolCallOptions } from './fake-bridge.js'
import { normalizeSnapshotView } from './watch.js'

/** Legacy tool/seam fields accepted by older suites; adapted onto the fake bridge. */
export interface LegacyTestDeps {
  spawnTool?: any
  statusTool?: any
  eventsTool?: any
  answerPermissionTool?: any
  messageTool?: any
  promptTool?: any
  inspectTool?: any
  resultTool?: any
  brokerReceiveTool?: any
  shutdownTool?: any
  killTool?: any
  runWorkflowTool?: any
  hostProviderFor?: any
  getSupervisorClient?: any
  observeRun?: any
  dial?: any
  attachOwner?: any
  Supervisor?: any
}

function mapSpawnArgs(args: Record<string, any>): Record<string, any> {
  const out: Record<string, any> = {}
  if (args.agent !== undefined) out.agent = args.agent
  if (args.prompt !== undefined) out.prompt = args.prompt
  if (args.prompt_file !== undefined) out.promptFile = args.prompt_file
  if (args.label !== undefined) out.label = args.label
  if (args.dir !== undefined) out.dir = args.dir
  if (args.timeout !== undefined) out.timeout = args.timeout
  if (args.model !== undefined) out.model = args.model
  if (args.thinking !== undefined) out.thinking = args.thinking
  if (args.agent_profile !== undefined) out.agentProfile = args.agent_profile
  if (args.backend !== undefined) out.backend = args.backend
  if (args.roster_file !== undefined) out.rosterFile = args.roster_file
  if (args.roster_entry !== undefined) out.rosterEntry = args.roster_entry
  if (args.server_url !== undefined) out.serverUrl = args.server_url
  if (args.persist_sessions !== undefined) out.persistSessions = args.persist_sessions
  if (args.messaging !== undefined) out.messaging = args.messaging
  if (args.delegation !== undefined) out.delegation = args.delegation
  if (args.supervisor_id !== undefined) out.supervisorId = args.supervisor_id
  if (args.parent_run_id !== undefined) out.parent_run_id = args.parent_run_id
  return out
}

function legacyArgsFor(tool: string, args: Record<string, any>, options?: ToolCallOptions): any {
  switch (tool) {
    case 'spawn': return mapSpawnArgs(args)
    case 'status':
      return {
        ...(args.run_id !== undefined ? { runId: args.run_id } : {}),
        ...(args.supervisor_id !== undefined ? { supervisorId: args.supervisor_id } : {}),
        ...(args.view !== undefined ? { view: args.view } : {}),
      }
    case 'result':
      return {
        runId: args.run_id,
        ...(args.supervisor_id !== undefined ? { supervisorId: args.supervisor_id } : {}),
        ...(args.wait !== undefined ? { wait: args.wait } : {}),
        ...(args.timeout !== undefined ? { timeout: args.timeout } : {}),
        ...(options?.signal ? { signal: options.signal } : {}),
      }
    case 'inspect':
      return {
        runId: args.run_id,
        ...(args.supervisor_id !== undefined ? { supervisorId: args.supervisor_id } : {}),
        ...(args.limit !== undefined ? { limit: args.limit } : {}),
        ...(args.after_seq !== undefined ? { after_seq: args.after_seq } : {}),
      }
    case 'events':
      return {
        runId: args.run_id,
        ...(args.types !== undefined ? { types: args.types } : {}),
        ...(args.limit !== undefined ? { limit: args.limit } : {}),
        ...(args.supervisor_id !== undefined ? { supervisorId: args.supervisor_id } : {}),
        ...(args.after_seq !== undefined ? { after_seq: args.after_seq } : {}),
      }
    case 'answer_permission':
      return {
        runId: args.run_id,
        optionId: args.option_id,
        ...(args.request_id !== undefined ? { requestId: args.request_id } : {}),
        ...(args.supervisor_id !== undefined ? { supervisorId: args.supervisor_id } : {}),
        ...(args.message !== undefined ? { message: args.message } : {}),
      }
    case 'prompt':
      return {
        runId: args.run_id,
        prompt: args.prompt,
        ...(args.mode !== undefined ? { mode: args.mode } : {}),
        ...(args.supervisor_id !== undefined ? { supervisorId: args.supervisor_id } : {}),
      }
    case 'shutdown':
      return {
        ...(args.supervisor_id !== undefined ? { supervisorId: args.supervisor_id } : {}),
        ...(args.force !== undefined ? { force: args.force } : {}),
      }
    case 'kill':
      return {
        runId: args.run_id,
        ...(args.supervisor_id !== undefined ? { supervisorId: args.supervisor_id } : {}),
      }
    case 'message':
      return args
    case 'workflow':
      return args
    default:
      return args
  }
}

function toMessageStructured(result: any): Record<string, unknown> {
  if (!result || typeof result !== 'object') return {}
  const aliases: Record<string, string> = {
    messageId: 'message_id', runId: 'run_id', pickedUp: 'picked_up',
    targetStatus: 'target_status', replyId: 'reply_id', sentinelFile: 'sentinel_file',
    onEvent: 'on_event',
  }
  const out: Record<string, unknown> = {}
  for (const [key, value] of Object.entries(result)) {
    if (value === undefined) continue
    out[aliases[key] ?? key] = value
  }
  return out
}

function defaultLegacyTools(): Record<string, (args: any) => any> {
  return {
    spawn: () => ({ run_id: 'run-1', label: 'demo', supervisor_id: '/tmp/sock', runtime_id: 'rt-1' }),
    status: () => ({ runs: [], count: 0 }),
    events: () => ({ events: [] }),
    answer_permission: () => ({ ok: true }),
    prompt: (args: any) => ({
      accepted: true,
      run_id: args.runId,
      runtime_id: args.runId === 'run-1' ? 'rt-1' : `rt-${args.runId}`,
      mode: args.mode ?? 'follow-up',
    }),
    message: () => ({
      action: 'resume',
      outcome: 'resumed',
      runId: 'run-2',
      label: 'follow-up',
      text: 'resumed "follow-up" as run "run-2"',
    }),
    inspect: () => makeInspectResult({ status: 'running' }),
    result: () => ({ run_id: 'run-1', label: 'demo', status: 'done', ready: true }),
    shutdown: () => ({ ok: true, cleaned_up: [] }),
    kill: () => ({ killed: true, run_id: 'run-1' }),
    workflow: () => ({ action: 'status', value: {} }),
  }
}

function legacyMockFor(deps: LegacyTestDeps, tool: string): any {
  switch (tool) {
    case 'spawn': return deps.spawnTool
    case 'status': return deps.statusTool
    case 'events': return deps.eventsTool
    case 'answer_permission': return deps.answerPermissionTool
    case 'prompt': return deps.promptTool
    case 'inspect': return deps.inspectTool
    case 'result': return deps.resultTool
    case 'shutdown': return deps.shutdownTool
    case 'kill': return deps.killTool
    case 'message': return deps.messageTool
    case 'workflow': return deps.runWorkflowTool
    default: return undefined
  }
}

/** Keep message delivery on Pi so context mocks cannot hide API misuse. */
export async function startExtensionHarness(options: {
  deps?: Partial<ExtensionDeps> & LegacyTestDeps
  extOptions?: ExtensionOptions
  ui?: Record<string, any>
  /** The harness's user-defined session name, as pi's session manager reports it. */
  sessionName?: () => string | undefined
  /** The session's working directory; defaults to /tmp. */
  cwd?: string
  /** Replaces the whole session-manager mock; without it the default reports `sessionName`. */
  sessionManager?: unknown
  /** Whether the session has a run in flight; defaults to idle. */
  isIdle?: () => boolean
  onEmit?: (channel: string, payload: unknown) => void
  sendUserMessage?: (text: string, options: { deliverAs: string }) => void
  sendMessage?: (message: Record<string, unknown>, options?: Record<string, unknown>) => void
  /** Fake bridge override for tests that drive the bridge directly. */
  fake?: ReturnType<typeof fakeBridge>
  /** Real or custom bridge override instead of the fake. */
  bridge?: PiBridge
} = {}) {
  const registeredTools: Record<string, any> = {}
  const registeredCommands: Record<string, any> = {}
  const eventHandlers: Record<string, any> = {}
  const setStatus = mock((..._args: any[]) => {})
  const setWidget = mock((..._args: any[]) => {})
  const notify = mock((..._args: any[]) => {})
  const sendUserMessage = mock<(text: string, options: { deliverAs: string }) => void>(
    options.sendUserMessage ?? (() => {}),
  )
  const sendMessage = mock<(message: Record<string, unknown>, options?: Record<string, unknown>) => void>(
    options.sendMessage ?? ((message: Record<string, unknown>) => {
      eventHandlers['message_end']?.({
        message: {
          role: 'custom',
          customType: message.customType,
          content: message.content,
          display: message.display,
          details: message.details,
        },
      })
    }),
  )
  const emitted: Array<[string, unknown]> = []
  const mockPi = {
    on: (event: string, handler: any) => {
      const previous = eventHandlers[event]
      eventHandlers[event] = (...args: any[]) => {
        previous?.(...args)
        return handler(...args)
      }
    },
    registerTool: (definition: { name: string }) => { registeredTools[definition.name] = definition },
    registerCommand: (name: string, definition: any) => { registeredCommands[name] = definition },
    registerMessageRenderer: () => {},
    sendUserMessage,
    sendMessage,
    events: {
      emit: mock((channel: string, payload: unknown) => {
        emitted.push([channel, payload])
        options.onEmit?.(channel, payload)
      }),
      on: mock(() => () => {}),
    },
  }

  const legacyDeps: LegacyTestDeps = options.deps ?? {}
  const extOptions = options.extOptions ?? {}
  const fake = options.fake ?? fakeBridge({
    mode: extOptions.mode === 'child' || (extOptions.subAgentEnv !== undefined && extOptions.subAgentEnv !== null)
      ? 'child'
      : 'host',
  })
  const bridge = options.bridge ?? fake.bridge
  if (!options.bridge) {
    const defaults = defaultLegacyTools()
    for (const tool of Object.keys(defaults)) {
      const legacy = legacyMockFor(legacyDeps, tool)
      const fallback = defaults[tool]!
      fake.setTool(tool, async (goArgs, callOptions) => {
        const legacyMock = legacy ?? fallback
        const args = legacyArgsFor(tool, goArgs, callOptions)
        const result = await (legacy ? legacyMock(args, ...(tool === 'message' ? [undefined, { signal: callOptions?.signal }] : [])) : fallback(args))
        if (result && typeof result === 'object' && 'is_error' in result && 'structured' in result) {
          return result as any
        }
        if (tool === 'message') {
          const structured = toMessageStructured(result)
          const text = typeof structured.text === 'string' ? structured.text : String((result as any)?.text ?? '')
          return { text, structured, is_error: false }
        }
        if (tool === 'workflow') {
          const value = result && typeof result === 'object' && 'value' in result ? result.value : result
          return { text: '', structured: value, is_error: false }
        }
        return { text: '', structured: result, is_error: false }
      })
    }

    // Legacy observeRun mocks drive a fake run.watch stream; without one the
    // bridge refuses watches so waits fall back to status polling.
    if (!legacyDeps.observeRun) {
      fake.setWatch(async () => { throw new Error('no observer') })
    } else {
      const observers = new Map<string, any>()
      fake.setWatch(async params => {
        const watchId = fake.nextWatchId()
        const observer = await legacyDeps.observeRun(
          { events: async function* () {}, close() {} },
          { runtime_id: params.run_id, replay: true },
        )
        if (!observer) throw new Error('no observer')
        observers.set(watchId, observer)
        const initial = normalizeSnapshotView(observer.snapshot())
        observer.subscribe?.((snapshot: unknown) => {
          fake.snapshot({ watchId, runId: params.run_id, snapshot: normalizeSnapshotView(snapshot) })
        })
        return { watch_id: watchId, snapshot: initial }
      })
      const originalUnwatch = fake.bridge.runUnwatch
      fake.bridge.runUnwatch = async watchId => {
        const observer = observers.get(watchId)
        observers.delete(watchId)
        await observer?.close?.().catch?.(() => {})
        return originalUnwatch(watchId)
      }
    }
  }

  await createExtension({ bridge }, {
    pollIntervalMs: 5,
    ...extOptions,
    bridge,
  })(mockPi as any)

  const ctx = {
    cwd: options.cwd ?? '/tmp',
    sessionManager: options.sessionManager ?? { getSessionName: options.sessionName ?? (() => undefined) },
    ui: { setStatus, setWidget, notify, ...(options.ui ?? {}) },
    isIdle: options.isIdle ?? (() => true),
  }
  await eventHandlers.session_start({}, ctx)
  return {
    ctx,
    emitted,
    eventHandlers,
    notify,
    registeredCommands,
    registeredTools,
    sendUserMessage,
    sendMessage,
    setStatus,
    setWidget,
    fake,
    state: fake.state,
  }
}

export function scaleMs(base: number): number {
  return process.env.CI ? base * 5 : base
}

const WAIT_BUDGET_MS = scaleMs(2_000)

export async function waitFor(predicate: () => boolean, timeoutMs: number = WAIT_BUDGET_MS, intervalMs = 5): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('timed out waiting for condition')
    await new Promise(resolve => setTimeout(resolve, intervalMs))
  }
}

export async function settleWithin<T>(promise: Promise<T>, message: string, timeoutMs = scaleMs(1_000)): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_resolve, reject) => {
        timer = setTimeout(() => reject(new Error(message)), timeoutMs)
        timer.unref?.()
      }),
    ])
  } finally {
    clearTimeout(timer)
  }
}

export function waitUntilAborted(init: RequestInit | undefined): Promise<Response> {
  return new Promise((_resolve, reject) => {
    const signal = init?.signal
    if (!signal) throw new Error('request must receive an abort signal')
    if (signal.aborted) return reject(signal.reason)
    signal.addEventListener('abort', () => reject(signal.reason), { once: true })
  })
}

export function statusPermission(
  permission: RunPermissionSummary | undefined,
): StatusResult['pending_permission'] | undefined {
  if (!permission) return undefined
  return {
    request_id: permission.request_id ?? '',
    description: permission.description ?? (permission as { question?: string }).question ?? (permission as { tool?: string }).tool ?? '',
    options: (permission.options ?? []).map(option => ({
      option_id: option.option_id,
      label: option.label,
      kind: option.kind,
      ...(option.requires_message ? { requires_message: true } : {}),
    })),
  }
}

export function snapshotFromEvents(
  events: readonly Record<string, any>[],
  limits?: Partial<RunSnapshotView['limits']>,
): RunSnapshotView {
  const snapshot: RunSnapshotView = {
    identity: {},
    limits: {
      transcript_entries: 64,
      text_chars: 4_000,
      tool_preview_chars: 1_000,
      tools: 24,
      permissions: 16,
      legacy_keys: 128,
      ...(limits ?? {}),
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
  const appendText = (kind: 'assistant' | 'thought' | 'user', event: string, text: string, seq?: number) => {
    if (kind === 'assistant') snapshot.assistant_text += text
    else if (kind === 'thought') snapshot.thought_text += text
    else snapshot.user_text += text
    const last = snapshot.transcript[snapshot.transcript.length - 1]
    if (last && last.kind === kind && last.event === event) {
      last.text = `${last.text ?? ''}${text}`
      if (seq !== undefined) last.seq = seq
    } else {
      snapshot.transcript.push({ kind, event, source_event: event, text, ...(seq !== undefined ? { seq } : {}) })
    }
  }
  for (const event of events) {
    const name = typeof event.event === 'string' ? event.event : typeof event.type === 'string' ? event.type : ''
    const seq = typeof event.seq === 'number' ? event.seq : undefined
    if (seq !== undefined) snapshot.latest_seq = Math.max(snapshot.latest_seq ?? 0, seq)
    snapshot.last_event = name
    if (name === 'session.start') {
      snapshot.identity = {
        ...snapshot.identity,
        runtime_id: event.runtime_id ?? snapshot.identity.runtime_id,
        session_id: event.session_id ?? snapshot.identity.session_id,
        run_id: event.run_id ?? snapshot.identity.run_id,
        run_label: event.run_label ?? snapshot.identity.run_label,
        backend: event.backend ?? snapshot.identity.backend,
        agent: event.agent ?? snapshot.identity.agent,
        model: event.model ?? snapshot.identity.model,
        dir: event.dir ?? snapshot.identity.dir,
        parent_id: event.parent_id ?? snapshot.identity.parent_id,
        event_path: event.event_path ?? snapshot.identity.event_path,
      }
      snapshot.phase = event.phase ?? snapshot.phase
      snapshot.phase_label = event.phase_label ?? snapshot.phase_label
    } else if (name === 'agent.message_chunk') {
      appendText('assistant', name, String(event.delta ?? event.text ?? ''), seq)
    } else if (name === 'agent.thought_chunk') {
      appendText('thought', name, String(event.delta ?? event.text ?? ''), seq)
    } else if (name === 'user.message_chunk') {
      appendText('user', name, String(event.delta ?? event.text ?? ''), seq)
    } else if (name === 'tool.call') {
      const tool = {
        id: event.id,
        key: event.id,
        title: event.title,
        kind: event.kind,
        status: event.status ?? 'running',
        preview: event.input ?? event.preview,
        live: true,
      }
      snapshot.tools.push(tool)
      snapshot.live_tools.push(tool)
      snapshot.transcript.push({
        kind: 'tool',
        event: name,
        source_event: name,
        title: event.title,
        status: event.status,
        text: event.input ?? event.preview,
        ...(seq !== undefined ? { seq } : {}),
      })
    } else if (name === 'tool.result' || name === 'tool.end') {
      const id = event.id
      const tool = snapshot.tools.find(entry => entry.id === id)
      if (tool) {
        tool.status = event.status ?? 'done'
        tool.live = false
      }
      snapshot.live_tools = snapshot.live_tools.filter(entry => entry.id !== id)
    } else if (name === 'permission.request') {
      const permission: RunPermissionSummary = {
        request_id: event.request_id ?? '',
        description: event.description ?? '',
        options: Array.isArray(event.options) ? event.options : [],
      }
      snapshot.permissions.push(permission)
      snapshot.pending_permission = permission
      snapshot.transcript.push({
        kind: 'permission',
        event: name,
        source_event: name,
        text: permission.description,
        request_id: permission.request_id,
        ...(seq !== undefined ? { seq } : {}),
      })
    } else if (name === 'permission.answered' || name === 'permission.resolved') {
      snapshot.pending_permission = undefined
    } else if (name === 'session.end') {
      snapshot.ended = true
      snapshot.final_output = event.final_output ?? snapshot.assistant_text
      snapshot.stop_reason = event.stop_reason ?? snapshot.stop_reason
    } else if (name === 'session.phase') {
      snapshot.phase = event.phase ?? snapshot.phase
      snapshot.phase_label = event.phase_label ?? snapshot.phase_label
    }
  }
  if (snapshot.limits.transcript_entries > 0 && snapshot.transcript.length > snapshot.limits.transcript_entries) {
    snapshot.transcript = snapshot.transcript.slice(-snapshot.limits.transcript_entries)
  }
  return snapshot
}

export function buildSnapshot(): RunSnapshotView {
  return snapshotFromEvents([
    { event: 'session.start', runtime_id: 'rt-1', run_id: 'run-1', run_label: 'demo', backend: 'pi', agent: 'horse', model: 'model-1', dir: '/tmp/demo' },
    { event: 'agent.message_chunk', runtime_id: 'rt-1', seq: 1, delta: 'hello ' },
    { event: 'agent.message_chunk', runtime_id: 'rt-1', seq: 2, delta: 'world' },
    { event: 'session.end', runtime_id: 'rt-1', seq: 3, final_output: 'hello world', stop_reason: 'end_turn' },
  ])
}

export function makeInspectResult(statusOverrides: Partial<StatusResult> = {}): InspectResult {
  const snapshot = buildSnapshot()
  const permission = statusOverrides.pending_permission ?? statusPermission(snapshot.pending_permission)
  const status: StatusResult = {
    run_id: statusOverrides.run_id ?? 'run-1',
    label: statusOverrides.label ?? 'demo',
    status: statusOverrides.status ?? 'done',
    runtime_id: statusOverrides.runtime_id ?? 'rt-1',
    phase: statusOverrides.phase ?? snapshot.phase,
    phase_label: statusOverrides.phase_label ?? snapshot.phase_label,
    ...(permission ? { pending_permission: permission } : {}),
    session_id: statusOverrides.session_id ?? 'ses-1',
    stop_reason: statusOverrides.stop_reason ?? snapshot.stop_reason,
    backend: statusOverrides.backend ?? 'pi',
    agent: statusOverrides.agent ?? 'horse',
    model: statusOverrides.model ?? 'model-1',
    dir: statusOverrides.dir ?? '/tmp/demo',
    usage: statusOverrides.usage ?? { total_tokens: 42 },
    latest_seq: statusOverrides.latest_seq ?? snapshot.latest_seq,
    final_output: statusOverrides.final_output ?? 'hello world',
  }

  return {
    run_id: status.run_id,
    label: status.label,
    status,
    snapshot,
    transcript: snapshot.transcript,
    tools: snapshot.tools,
    live_tools: snapshot.live_tools,
    permissions: snapshot.permissions,
    pending_permission: snapshot.pending_permission,
    final_output: status.final_output,
  }
}
