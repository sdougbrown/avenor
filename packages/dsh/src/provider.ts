import { Supervisor, killTool, resultTool, spawnTool, type SpawnToolArgs } from '@dougbots/avenor-core'
import { toSubagentResult, type AvenorTerminal } from './stop-reason.js'
import {
  permissionNotice,
  toPendingPermission,
  type PendingPermission,
  type RawPendingPermission,
} from './permission.js'
import {
  NO_START_CAPABILITIES,
  type ContentBlock,
  type ParentAgent,
  type SubagentProvider,
  type SubagentRun,
  type SubagentStartRequest,
  type UserMessageLike,
} from './types.js'

/** Wiring the spike needs from a real broker. Kept behind a seam so the
 * provider's contract can be tested without a running `avenor`. */
export interface AvenorSeam {
  /**
   * Start one run. `onPending` fires for each permission request the run blocks
   * on, at most once per request id; the seam keeps waiting until the run is
   * terminal, so the caller sees every block and no duplicate notices.
   */
  spawn(
    request: {
      readonly prompt: string
      readonly cwd?: string
      readonly label?: string
      /** Bind the child to the calling session's conversation. */
      readonly messaging?: boolean
      /** The bound run id a messaging child addresses. */
      readonly parentRunId?: string
    },
    onPending: (runId: string, permission: PendingPermission) => void,
  ): Promise<AvenorHandle>
}

/**
 * What the plugin tracks outside one run: which agent started it (so an inbound
 * frame can reach that agent) and whether the receive loop is running.
 */
export interface DelegationTracker {
  /** Bind (or reuse) the calling session's conversation; returns its run id. */
  bind(sessionId: string, seed?: { dir?: string }): Promise<{ runId: string }>
  /** The parent's working directory, the best name seed when the tool omits cwd. */
  dirFor?(parent: ParentAgent): string | undefined
  remember(runId: string, parent: ParentAgent): void
  forget(runId: string): void
  ensureInbound(sessionId: string): void
  /** Stop the session's inbound poll; the next delegation restarts it. */
  stopInbound(sessionId: string): void
}

export interface AvenorHandle {
  readonly runId: string
  /** The broker's runtime id (`rt_N`); inbound frames name the sender this way. */
  readonly runtimeId?: string
  /** Resolves once the run is terminal — never while it waits for a decision. */
  readonly done: Promise<AvenorTerminal>
  cancel(): Promise<void>
}

/** How a delegated child picks its runtime. Without one of these Avenor runs
 * its default agent, which is rarely what the parent model is running. Pinned
 * to core's spawn args so a new selection knob cannot be dropped here. */
export type AvenorSelection = Pick<
  SpawnToolArgs,
  'agent' | 'model' | 'backend' | 'rosterFile' | 'rosterEntry'
>

/**
 * The broker calls the seam needs. Injected so the seam's own lifecycle rules
 * — one kill per run, none after settlement, one notice per permission — are
 * testable without a running `avenor`; the defaults are core's tools.
 */
export interface CoreTools {
  spawn(request: {
    readonly prompt: string
    readonly dir?: string
    readonly label?: string
    readonly messaging?: boolean
    readonly parent_run_id?: string
  } & AvenorSelection): Promise<{
    readonly run_id: string
    readonly runtime_id?: string
  }>
  result(request: {
    readonly runId: string
    readonly wait: boolean
    readonly signal?: AbortSignal
  }): Promise<{
    readonly status: string
    readonly ready: boolean
    readonly stop_reason?: string
    readonly output?: string
    readonly output_truncated?: boolean
    readonly timed_out?: boolean
    readonly pending_permission?: RawPendingPermission
  }>
  kill(request: { readonly runId: string }): Promise<unknown>
}

const coreTools: CoreTools = {
  // The supervisor owns the broker process; starting it belongs to the real
  // implementation, not to the seam's lifecycle rules.
  async spawn(request) {
    await Supervisor.get()
    return spawnTool(request)
  },
  result: (request) => resultTool(request),
  kill: (request) => killTool(request),
}

export interface CoreSeamOptions {
  readonly selection?: AvenorSelection
  readonly tools?: CoreTools
  readonly pollIntervalMs?: number
  readonly sleep?: (ms: number, signal?: AbortSignal) => Promise<void>
  /** Make the child addressable as `parentRunId` in the broker. */
  readonly messaging?: boolean
  /** The run id a messaging-enabled child addresses; the harness is `supervisor`. */
  readonly parentRunId?: string
}

/** Mirrors core's sleep: the abort listener is removed when the timer
 * resolves normally, so repeated polls never accumulate listeners. */
export const defaultSleep = (ms: number, signal?: AbortSignal): Promise<void> => {
  if (signal?.aborted) return Promise.reject(new Error('sleep cancelled'))
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer)
      reject(new Error('sleep cancelled'))
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort)
      resolve()
    }, ms)
    signal?.addEventListener('abort', onAbort, { once: true })
  })
}

function terminalOf(runId: string, result: {
  readonly status: string
  readonly ready: boolean
  readonly stop_reason?: string
  readonly output?: string
  readonly output_truncated?: boolean
  readonly timed_out?: boolean
}): AvenorTerminal {
  return {
    runId,
    status: result.status,
    ready: result.ready,
    ...(result.stop_reason === undefined ? {} : { stopReason: result.stop_reason }),
    ...(result.output === undefined ? {} : { output: result.output }),
    ...(result.output_truncated === undefined ? {} : { outputTruncated: result.output_truncated }),
    ...(result.timed_out === undefined ? {} : { timedOut: result.timed_out }),
  }
}

/** Join the prompt's text blocks. `start()` rejects prompts that carry
 * non-text blocks first, so this never has to decide what to drop. */
export function promptText(prompt: readonly ContentBlock[]): string {
  return prompt
    .filter((block): block is { type: 'text'; text: string } => block.type === 'text')
    .map((block) => block.text)
    .join('\n')
}

/** The real seam: core's tools against the singleton supervisor. */
export function createCoreSeam(options: CoreSeamOptions = {}): AvenorSeam {
  const tools = options.tools ?? coreTools
  const pollIntervalMs = options.pollIntervalMs ?? 1000
  const sleep = options.sleep ?? defaultSleep
  // Drop explicit `undefined` fields once so the spawn spread below forwards
  // only what was actually configured, regardless of what the caller passed.
  const selection = Object.fromEntries(
    Object.entries(options.selection ?? {}).filter(([, value]) => value !== undefined),
  ) as AvenorSelection

  return {
    async spawn(request, onPending) {
      const messaging = request.messaging ?? options.messaging === true
      const parentRunId = request.parentRunId ?? options.parentRunId
      const spawned = await tools.spawn({
        prompt: request.prompt,
        ...(request.cwd === undefined ? {} : { dir: request.cwd }),
        ...(request.label === undefined ? {} : { label: request.label }),
        ...selection,
        // A per-request binding wins: a messaging child must name its session's
        // bound run, not the seam's baked fallback.
        ...(messaging === true
          ? {
              messaging: true,
              ...(parentRunId === undefined ? {} : { parent_run_id: parentRunId }),
            }
          : {}),
      })

      const runId = spawned.run_id

      // `resultTool` returns early while a run is `waiting`, so a permission
      // request is a distinct outcome rather than a terminal error. Blocking
      // `result` never settles while the run waits, so the loop polls the
      // non-blocking form until the decision clears the request.
      let settled = false
      // Cancelling aborts this controller even when the kill below fails, so
      // the wait settles instead of polling a run that may already be gone.
      const cancelled = new AbortController()
      const done = (async (): Promise<AvenorTerminal> => {
        try {
          while (true) {
            const result = await tools.result({ runId, wait: true, signal: cancelled.signal })
            if (result.ready) {
              settled = true
              return terminalOf(runId, result)
            }
            const raw = result.pending_permission
            if (!raw) {
              // A waiting status without a permission payload (for example the
              // permission object was unrecognized upstream) is not terminal;
              // sleep and poll again like the inner loop does.
              await sleep(pollIntervalMs, cancelled.signal)
              continue
            }

            const pending = toPendingPermission(raw)
            onPending(runId, pending)

            // Wait for this request to be answered or replaced.
            let current = pending.requestId
            while (true) {
              await sleep(pollIntervalMs, cancelled.signal)
              const next = await tools.result({ runId, wait: false, signal: cancelled.signal })
              if (next.ready) {
                settled = true
                return terminalOf(runId, next)
              }
              const nextPending = next.pending_permission
              if (!nextPending) break
              if ((nextPending.request_id ?? '') === current) continue
              current = nextPending.request_id ?? ''
              break
            }
          }
        } catch (error) {
          if (cancelled.signal.aborted) {
            // The kill failed or the broker went away; there is no terminal
            // answer coming, so settle as killed rather than hang the parent.
            settled = true
            return { runId, status: 'killed', ready: true }
          }
          throw error
        }
      })()

      let killed = false
      return {
        runId,
        ...(spawned.runtime_id === undefined ? {} : { runtimeId: spawned.runtime_id }),
        done,
        async cancel() {
          if (killed || settled) return
          // The poll loop only marks settlement when it observes a terminal
          // result, so a cancel landing in the window after the run actually
          // finished but before the next poll would still kill it. Check
          // without waiting and skip the kill: killing a finished run appends
          // a spurious `cancelled` end after the real one. Race a bounded
          // wait so an unreachable broker cannot stall the kill; an errored
          // snapshot reads as not-ready and the kill attempt reports it.
          const snapshot = await Promise.race([
            tools.result({ runId, wait: false }).catch(() => null),
            sleep(pollIntervalMs).then(() => null),
          ])
          if (snapshot?.ready) {
            settled = true
            return
          }
          killed = true
          cancelled.abort()
          try {
            await tools.kill({ runId })
          } catch {
            // Already terminal, or the broker went away: the abort above has
            // already settled the wait, so there is nothing left to stop.
          }
        },
      }
    },
  }
}

/**
 * Tell the spawning agent it has a decision to make. A running parent gets the
 * notice mid-turn; an idle one is woken with a new turn, because an unanswered
 * request would otherwise stall the run until Avenor's own timeout.
 */
export function notifyParent(
  parent: ParentAgent,
  runId: string,
  permission: PendingPermission,
): void {
  const message = permissionMessage(runId, permission)
  if (parent.status === 'running') parent.inject(message)
  else parent.followup(message)
}

/** Mirrors `createUserMessage` from `@deepseek-ai/dsh-llm` without importing it. */
export function permissionMessage(runId: string, permission: PendingPermission): UserMessageLike {
  return {
    id: crypto.randomUUID(),
    role: 'user',
    content: [{ type: 'text', text: permissionNotice(runId, permission) }],
    source: { kind: 'user' },
  }
}


/**
 * The provider DSH's subagent service registers. It owns one external Avenor
 * run per start, wakes the parent on a permission request, and maps the run's
 * terminal state onto the subagent result.
 */
export function createAvenorProvider(
  seam: AvenorSeam,
  tracker?: DelegationTracker,
): SubagentProvider {
  // The inbound poll runs only while the session has a delegation live; this
  // count decides when the last one ended and the loop can stop.
  const liveDelegations = new Map<string, number>()
  return {
    name: 'avenor',
    capabilities: NO_START_CAPABILITIES,
    inheritsParentContext: false,

    async start(request: SubagentStartRequest): Promise<SubagentRun> {
      // DSH's delegation contract admits non-text blocks, but Avenor's spawn
      // seam only carries text: fail loudly instead of answering a different
      // question than the parent asked.
      const nonText = request.prompt.find((block) => block.type !== 'text')
      if (nonText !== undefined) {
        throw new Error(
          `avenor provider is text-only: prompt contains a "${nonText.type}" block the delegation would drop; send text only`,
        )
      }

      // A messaging child must name the session's bound run, not the
      // supervisor, or its messages would ride an inbox no session reads.
      const sessionId = request.parent.session?.id
      let binding: { runId: string } | undefined
      if (tracker !== undefined && sessionId !== undefined) {
        // The name seed prefers the parent's tracked directory: a delegation
        // may have been given a cwd away from the parent's repo, and the
        // conversation belongs to the parent. The delegation cwd is the
        // fallback when the tracker has no directory.
        const dir = tracker.dirFor?.(request.parent) ?? request.cwd
        binding = await tracker.bind(sessionId, dir === undefined ? undefined : { dir })
      }

      const handle = await seam.spawn(
        {
          prompt: promptText(request.prompt),
          ...(request.cwd === undefined ? {} : { cwd: request.cwd }),
          ...(request.label === undefined ? {} : { label: request.label }),
          ...(binding === undefined ? {} : { messaging: true, parentRunId: binding.runId }),
        },
        (runId, permission) => notifyParent(request.parent, runId, permission),
      )

      if (tracker !== undefined) {
        // The broker names the sender by runtime id and the public run id in
        // different fields, so both are registered.
        tracker.remember(handle.runId, request.parent)
        if (handle.runtimeId !== undefined) tracker.remember(handle.runtimeId, request.parent)
        if (sessionId !== undefined) {
          tracker.ensureInbound(sessionId)
          liveDelegations.set(sessionId, (liveDelegations.get(sessionId) ?? 0) + 1)
        }
      }
      // Both the result and dispose paths call this; once per handle.
      const forgottenHandles = new Set<string>()
      const forget = (): void => {
        if (forgottenHandles.has(handle.runId)) return
        forgottenHandles.add(handle.runId)
        tracker?.forget(handle.runId)
        if (handle.runtimeId !== undefined) tracker?.forget(handle.runtimeId)
        if (sessionId === undefined) return
        const live = (liveDelegations.get(sessionId) ?? 1) - 1
        if (live > 0) liveDelegations.set(sessionId, live)
        else {
          liveDelegations.delete(sessionId)
          tracker?.stopInbound(sessionId)
        }
      }

      const onAbort = (): void => {
        void handle.cancel()
      }
      // `addEventListener` never fires for an already-aborted signal, and the
      // abort can land while `spawn` above is still in flight, so re-check here
      // or the child keeps running until dispose.
      if (request.signal.aborted) onAbort()
      else request.signal.addEventListener('abort', onAbort, { once: true })

      return {
        id: handle.runId,
        result: handle.done
          .then((terminal) => toSubagentResult(terminal))
          .finally(() => {
            // A settled child — resolved or rejected — sends nothing more;
            // forget it before the manager disposes, so a late frame cannot
            // reach an agent that moved on. `finally` covers a rejected `done`
            // (e.g. a tools.result throw), where `.then` alone would leak the
            // delegation count and the parents registration.
            forget()
          }),
        dispose: async () => {
          request.signal.removeEventListener('abort', onAbort)
          await handle.cancel()
          forget()
        },
      }
    },
  }
}
