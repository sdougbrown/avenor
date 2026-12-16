// Shared test fixtures for the pi extension test suites. Kept out of the
// *.test.ts files so every suite builds its ExtensionDeps mock from one set.
import { mock } from 'bun:test'
import { getSupervisorClient, type InspectResult, type MessageProvider, type RunPermissionSummary, type RunSnapshot, type StatusResult, type WorkflowResult } from '@dougbots/avenor-core'
import { RunReducer } from '@dougbots/avenor-core'
import type { ExtensionDeps, ExtensionOptions } from './index.js'
import { createExtension } from './index.js'
import type { SubAgentEnv } from './subagent-broker.js'

/** Keep message delivery on Pi so context mocks cannot hide API misuse. */
const harnessSupervisorInstance = { supervisorId: 'sup', getClient: () => ({}) }

export async function startExtensionHarness(options: {
  deps?: Partial<ExtensionDeps>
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
  // The default simulates the pinned runtime: sendMessage is void, and a
  // delivered frame lands in the transcript, which the extension observes as
  // message_end. Tests stub failures by throwing synchronously — the runtime
  // itself never does, but the executor's throw is the delivery failure.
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
    // Pi supports several handlers per event; the composition keeps the
    // callable shape, so direct-call sites run every handler in load order.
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
  const baseDeps: ExtensionDeps = {
    spawnTool: mock(async () => ({ run_id: 'run-1', label: 'demo', supervisor_id: '/tmp/sock', runtime_id: 'rt-1' })),
    statusTool: mock(async () => ({ runs: [], count: 0 })),
    eventsTool: mock(async () => ({ events: [] })),
    answerPermissionTool: mock(async () => ({ ok: true })),
    promptTool: mock(async (args: { runId: string; prompt: string; mode?: 'steer' | 'follow-up' | 'interrupt' }) => ({
      accepted: true,
      run_id: args.runId,
      runtime_id: args.runId === 'run-1' ? 'rt-1' : `rt-${args.runId}`,
      mode: args.mode ?? 'follow-up' as const,
    })),
    messageTool: mock(async () => ({
      action: 'resume',
      outcome: 'resumed',
      runId: 'run-2',
      label: 'follow-up',
      text: 'resumed "follow-up" as run "run-2"',
    })),
    inspectTool: mock(async () => makeInspectResult({ status: 'running' })),
    resultTool: mock(async () => ({ run_id: 'run-1', label: 'demo', status: 'done', ready: true })),
    brokerReceiveTool: mock(async () => ({ asks: [] })),
    shutdownTool: mock(async () => ({ ok: true, cleaned_up: [] })),
    killTool: mock(async () => ({ killed: true, run_id: 'run-1' })),
    runWorkflowTool: mock(async (args: unknown) => ({ action: 'status', value: {} } as WorkflowResult)),
    hostProviderFor: mock(async () => makeMessageProvider()),
    getSupervisorClient: getSupervisorClient as any,
    observeRun: mock(() => null),
    dial: mock(async () => ({ close() {} })) as unknown as ExtensionDeps['dial'],
    attachOwner: mock(async () => ({ close() {} })) as unknown as ExtensionDeps['attachOwner'],
    // A started session shares an in-process supervisor unless a test says
    // otherwise. The instance object is stable: the last-turn report latch
    // keys an episode on the instance identity.
    Supervisor: class {
      static currentInstance() {
        return harnessSupervisorInstance
      }
    } as any,
  }
  await createExtension({ ...baseDeps, ...options.deps }, { pollIntervalMs: 5, subAgentEnv: null, ...options.extOptions })(mockPi as any)

  const ctx = {
    cwd: options.cwd ?? '/tmp',
    sessionManager: options.sessionManager ?? { getSessionName: options.sessionName ?? (() => undefined) },
    ui: { setStatus, setWidget, notify, ...(options.ui ?? {}) },
    // Pi 1.4 ExtensionContext always exposes idle state; idle delivery reads it.
    isIdle: options.isIdle ?? (() => true),
  }
  await eventHandlers.session_start({}, ctx)
  return { ctx, emitted, eventHandlers, notify, registeredCommands, registeredTools, sendUserMessage, sendMessage, setStatus, setWidget }
}

/** A bound provider fake; host-mode tools pass one to the core handlers. */
export function makeMessageProvider(overrides: Partial<MessageProvider> = {}): MessageProvider {
  const provider: MessageProvider = {
    caller: () => ({ kind: 'owner', runId: 'supervisor' }),
    surface: () => 'pi-host',
    role: () => 'host',
    resolve: async ref => ({ runId: ref, label: ref, match: 'unique' }),
    state: async () => ({ live: false, resumable: true, status: 'done' }),
    tell: async () => ({ outcome: 'sent', messageId: 'msg-1' }),
    ask: async () => ({ outcome: 'replied', messageId: 'msg-1', reply: 'OK' }),
    reply: async () => ({ outcome: 'replied', messageId: 'msg-1' }),
    withdraw: async () => ({ outcome: 'withdrawn', messageId: 'msg-1' }),
    resume: async () => ({
      outcome: 'resumed',
      runId: 'run-2',
      runtimeId: 'rt-2',
      label: 'follow-up',
      sentinelFile: '/runs/run-2/sentinel.done',
      onEvent: '/runs/run-2/events.log',
    }),
    rename: async () => ({ outcome: 'renamed', runId: 'rt-1', label: 'renamed', previousLabel: 'demo' }),
    updateWorkingOn: async () => { throw new Error('unexpected updateWorkingOn call') },
    last: async () => ({ outcome: 'sent', hasRecord: false }),
    peers: async () => ({ peers: [] }),
    ...overrides,
  }
  return provider
}

// Test budgets scale under CI: runner load can starve the async turn
// callbacks and poll timers these conditions wait on. A longer budget cannot
// turn a failing predicate green — the predicate still has to become true
// for the test to pass — so a masked flake costs a full CI round-trip while
// a longer budget only slows genuine failures. Wait budgets in this fixture
// derive from scaleMs; bun:test's default per-test cap rides along via the
// --timeout 30000 flag in mise.toml's js-test task (unscaled — it clears the
// largest scaled budget with headroom at either factor).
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

/** Fail fast on a blocking tool call that never returns: resolves the promise
 * or rejects with `message` after `timeoutMs`, so a missing interrupt surfaces
 * as a test failure instead of hanging the suite. The default budget scales
 * under CI — runner load can starve the async callbacks a settling promise
 * depends on, and the bound keeps the suite from hanging either way. */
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

/** Reject the way fetch does when its signal aborts, so abort paths are real. */
export function waitUntilAborted(init: RequestInit | undefined): Promise<Response> {
  return new Promise((_resolve, reject) => {
    const signal = init?.signal
    if (!signal) throw new Error('request must receive an abort signal')
    if (signal.aborted) return reject(signal.reason)
    signal.addEventListener('abort', () => reject(signal.reason), { once: true })
  })
}

/** The status tool normalises a pending permission to its required fields. */
export function statusPermission(
  permission: RunPermissionSummary | undefined,
): StatusResult['pending_permission'] | undefined {
  if (!permission) return undefined
  return {
    request_id: permission.request_id ?? '',
    description: permission.description ?? permission.question ?? permission.tool ?? '',
    options: permission.options.map(option => ({
      option_id: option.option_id,
      label: option.label,
      kind: option.kind,
      ...(option.requires_message ? { requires_message: true } : {}),
    })),
  }
}

export function buildSnapshot(): RunSnapshot {
  const reducer = new RunReducer()
  reducer.apply({ event: 'session.start', runtime_id: 'rt-1', run_id: 'run-1', run_label: 'demo', backend: 'pi', agent: 'horse', model: 'model-1', dir: '/tmp/demo' })
  reducer.apply({ event: 'agent.message_chunk', runtime_id: 'rt-1', seq: 1, delta: 'hello ' })
  reducer.apply({ event: 'agent.message_chunk', runtime_id: 'rt-1', seq: 2, delta: 'world' })
  reducer.apply({ event: 'session.end', runtime_id: 'rt-1', seq: 3, final_output: 'hello world', stop_reason: 'end_turn' })
  return reducer.snapshot()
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