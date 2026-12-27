import {
  createBrokerChildBroker,
  createChildMessageProvider,
  createHostMessageProvider,
  defaultHostLabel,
  getSupervisorClient,
  gitToplevel,
  isGenerationMismatchError,
  messageTool,
  peersTool,
  postBroker,
  SUPERVISOR_RUN_ID,
  takenLabelsFromListing,
  type MessageProvider,
  type PendingAsk,
} from '@dougbots/avenor-core'
import { inboundFrameToAsk, inboundMessage } from './inbound.js'
import type { ParentAgent } from './types.js'

/** The control client the supervisor hands out; a superset of MessageClient. */
export type MessagingClient = Awaited<ReturnType<typeof getSupervisorClient>>['client']
type PendingAskMap = Map<string, PendingAsk>

// DSH delivers inbox frames only for tracked delegations. An arbitrary
// peer's reply must stay with the caller instead of going to that inbox.
function blockingAsk(args: unknown): unknown {
  if (args && typeof args === 'object' && 'action' in args && args.action === 'ask'
    && 'return_if_busy' in args && typeof args.return_if_busy === 'boolean') {
    const { return_if_busy: _, ...rest } = args
    return rest
  }
  return args
}

/** The broker identity a host surface answers as when it has no binding. */
export const HOST_RUN_ID = SUPERVISOR_RUN_ID

/** The two calls the message tools make, routed by the calling session. */
export interface MessagingSurface {
  message(args: unknown, sessionId?: string): Promise<unknown>
  peers(args: unknown, sessionId?: string): Promise<unknown>
}

/**
 * A broker-backed host built on first use. Activation never starts a
 * supervisor: a profile that installs the bundle but never messages pays
 * nothing.
 *
 * The same caching policy as the MCP surface (mcp.ts `messageProvider` /
 * `withProvider`): cache only successful builds, re-resolve the supervisor
 * client on every call so a restarted supervisor gets a fresh host, and on a
 * generation-mismatch error drop the cached host, rebuild (re-preflight), and
 * retry the call once.
 */
export function createLazyMessagingHost(
  getClient: () => Promise<{ client: MessagingClient; supervisorId: string }> = () =>
    getSupervisorClient(undefined),
  pendingAsks?: PendingAskMap,
  hooks?: { onBuild?: () => void; pollGeneration?: () => number },
): () => Promise<MessagingHost> {
  let binding: { client: MessagingClient; host: MessagingHost; raw: MessagingHost } | undefined

  async function buildHost(session: { client: MessagingClient; supervisorId: string }) {
    const raw = await createMessagingHost({ ...session, pendingAsks, pollGeneration: hooks?.pollGeneration })
    // Wrap the raw host so each dispatch carries the retry-once policy, and
    // cache the wrapper so callers get a stable host object per client.
    binding = { client: session.client, host: wrap(raw), raw }
    hooks?.onBuild?.()
    return binding
  }

  function wrap(raw: MessagingHost): MessagingHost {
    const withRetry = (op: 'message' | 'peers') => async (args: unknown) => {
      try {
        return await raw[op](args)
      } catch (error) {
        if (!isGenerationMismatchError(error)) throw error
        // The cached generation is stale (supervisor restarted): rebuild and
        // retry once. The retry goes through the freshly built raw host, so a
        // second mismatch propagates instead of looping.
        binding = undefined
        const rebuilt = await buildHost(await getClient())
        return rebuilt.raw[op](args)
      }
    }
    return {
      ...raw,
      message: withRetry('message'),
      peers: withRetry('peers'),
    }
  }

  return async () => {
    const session = await getClient()
    if (binding && binding.client === session.client) return binding.host
    return (await buildHost(session)).host
  }
}

export interface MessagingHost {
  /** The run id children address when they message the harness back. */
  readonly hostRunId: string
  message(args: unknown): Promise<unknown>
  peers(args: unknown): Promise<unknown>
}

export interface MessagingHostOptions {
  readonly client: MessagingClient
  readonly supervisorId: string
  /** The runtime's inbound ask map, so a delivered ask and its reply agree. */
  readonly pendingAsks?: PendingAskMap
  /** The poll generation a claim is scoped to; advances on host rebuilds. */
  readonly pollGeneration?: () => number
}

/**
 * Bind Avenor's message router to this harness's supervisor.
 *
 * The router is core's, so the six actions and their failure text exist once.
 * What is harness-specific is the surface: a host provider reads the peer
 * listing and the inbound ask map through the control client, and answers as
 * the `supervisor` run.
 */
export async function createMessagingHost(options: MessagingHostOptions): Promise<MessagingHost> {
  const { generation } = await options.client.messagePreflight()
  // Core's provider installs the ask-claim pair when a pending-ask map is
  // present: a reply releases its claim only if the ask was delivered. The
  // poll generation is the host's live counter, so a claim recorded before a
  // rebuild cannot satisfy a restore after it.
  const pendingAsks = options.pendingAsks ?? (new Map() as PendingAskMap)

  const provider = createHostMessageProvider({
    surface: 'dsh-host',
    supervisorId: options.supervisorId,
    generation,
    client: options.client,
    pendingAsks,
    pollGeneration: options.pollGeneration,
  })

  return {
    hostRunId: SUPERVISOR_RUN_ID,
    message: (args) => messageTool(blockingAsk(args), provider),
    peers: (args) => peersTool(args, provider),
  }
}

/**
 * One native conversation's inbox. A DeepSeek Harness session binds as host
 * `dsh`, so each session mints its own run and its children address that run
 * rather than sharing the supervisor's single inbox.
 */
export interface BoundConversation {
  readonly sessionId: string
  readonly runId: string
  readonly brokerUrl: string
  readonly token: string
}

export interface BrokerFramePayload {
  readonly id?: string
  readonly message?: string
  readonly expects_reply?: boolean
  readonly from_run_id?: string
  readonly from?: string
}

/** One frame from the broker's control feed; the fields this plugin reads. */
export interface BrokerFrame {
  /** Mirrors pi's parse gate: only an agent_message frame is a peer message. */
  readonly type?: string
  readonly id?: string
  readonly from_run_id?: string
  readonly sender?: string
  /** Some brokers JSON-encode the payload as a string on the wire. */
  readonly payload?: BrokerFramePayload | string
}

export interface BindSeed {
  /** The session's working directory, used to name its conversation. */
  readonly dir?: string
}

export interface MessagingRuntimeOptions {
  /** Overrides the lazily built broker-backed host for sessionless calls. */
  readonly host?: () => Promise<MessagingHost>
  /** Binds one session's conversation; defaults to the control client's message_bind. */
  readonly bind?: (sessionId: string, seed?: BindSeed) => Promise<BoundConversation>
  /**
   * Publishes the bound run's display name; defaults to the broker's
   * `/rename` route with the derived default label. Injectable so a test can
   * observe the label without a broker.
   */
  readonly publishName?: (bound: BoundConversation, dir: string) => Promise<string | undefined>
  /** Reads one bound conversation's feed; defaults to the broker's /poll-control. */
  readonly poll?: (bound: BoundConversation) => Promise<BrokerFrame[]>
  /** Builds the provider a bound session speaks through; injectable for tests. */
  readonly boundProvider?: (bound: BoundConversation) => MessageProvider
  /** The calling agent's working directory, used to name a conversation. */
  readonly dirFor?: (parent: ParentAgent) => string | undefined
  /** The runtime's inbound ask map; injectable so tests can observe it. */
  readonly pendingAsks?: PendingAskMap
  readonly pollIntervalMs?: number
  readonly onError?: (error: unknown) => void
}

export interface MessagingRuntime extends MessagingSurface {
  /** The lazily built broker-backed host a sessionless call falls back to. */
  host(): Promise<MessagingHost>
  /** Bind (or reuse) a session's conversation; the run id is the spawn parent. */
  bind(sessionId: string, seed?: BindSeed): Promise<BoundConversation>
  dirFor(parent: ParentAgent): string | undefined
  remember(runId: string, parent: ParentAgent): void
  forget(runId: string): void
  parentFor(runId: string): ParentAgent | undefined
  registerAsk(messageId: string, fromRunId: string): void
  ensureInbound(sessionId: string): void
  /** Stop the session's inbound poll; the next `ensureInbound` restarts it. */
  stopInbound(sessionId: string): void
  stop(): void
}

export function createMessagingRuntime(options: MessagingRuntimeOptions = {}): MessagingRuntime {
  const parents = new Map<string, ParentAgent>()
  const pendingAsks = options.pendingAsks ?? (new Map() as PendingAskMap)
  const bindings = new Map<string, Promise<BoundConversation>>()
  const named = new Set<string>()
  // The publish promise still in flight per session, so a second bind joins it
  // instead of starting a duplicate.
  const inflightPublish = new Map<string, Promise<void>>()
  const boundProviders = new Map<string, MessageProvider>()
  const loops = new Map<string, { stop(): void }>()
  const poll = options.poll ?? pollControl
  const pollIntervalMs = options.pollIntervalMs ?? 1000
  // Advances on every host build (including a rebuild after a supervisor
  // restart), so ask claims are scoped to the supervisor that issued them.
  let pollGeneration = 0
  const defaultHost = (asks: PendingAskMap) =>
    createLazyMessagingHost(() => getSupervisorClient(undefined), asks, {
      onBuild: () => {
        pollGeneration += 1
      },
      pollGeneration: () => pollGeneration,
    })
  let controlPromise: Promise<{ client: MessagingClient; supervisorId: string }> | undefined
  let hostPromise: Promise<MessagingHost> | undefined

  const control = () => {
    controlPromise ??= getSupervisorClient(undefined)
    return controlPromise
  }

  const runtime: MessagingRuntime = {
    host() {
      // The lazy host carries the cache-successes-only and retry-once policy
      // for calls that arrive without a session to bind.
      hostPromise ??= (options.host ?? defaultHost(pendingAsks))()
      const pending = hostPromise
      pending.catch(() => {
        if (hostPromise === pending) hostPromise = undefined
      })
      return pending
    },
    async message(args, sessionId) {
      if (sessionId === undefined) return (await runtime.host()).message(args)
      return messageTool(blockingAsk(args), await providerFor(sessionId))
    },
    async peers(args, sessionId) {
      if (sessionId === undefined) return (await runtime.host()).peers(args)
      return peersTool(args, await providerFor(sessionId))
    },
    bind(sessionId, seed) {
      let pending = bindings.get(sessionId)
      if (!pending) {
        const binder = options.bind ?? (async (id: string) => bindSession(await control(), id))
        pending = binder(sessionId, seed)
        bindings.set(sessionId, pending)
        // Cache successes only: a transient bind failure must not poison the
        // session's slot, so the next call re-binds.
        pending.catch(() => {
          if (bindings.get(sessionId) === pending) {
            bindings.delete(sessionId)
            boundProviders.delete(sessionId)
          }
        })
      }
      // Naming is not part of the memoized bind: the first bind can come from a
      // tool call with no directory, and the delegation that follows is the
      // call that knows where the session lives. Naming runs once, whenever a
      // seed finally supplies a directory.
      return pending.then(async (bound) => {
        if (!seed?.dir || named.has(sessionId)) return bound
        const dir = seed.dir
        // A second bind that lands while the first publish is still in flight
        // joins it instead of starting a duplicate.
        const existing = inflightPublish.get(sessionId)
        if (existing) await existing
        if (named.has(sessionId)) return bound
        const publish = options.publishName ?? publishBoundName
        // The derived label is informational: nothing on the spawn path reads
        // it, so publishing must never hold the bind's result. A slow or hung
        // git/broker delays only the name, not the delegation. The session is
        // marked named only on success, so a transient failure retries at the
        // next delegation instead of leaving the run-id label forever.
        const task = (async () => {
          try {
            await publish(bound, dir)
            named.add(sessionId)
          } catch {
            // The next delegation retries.
          }
        })()
        inflightPublish.set(sessionId, task)
        void task.finally(() => {
          if (inflightPublish.get(sessionId) === task) inflightPublish.delete(sessionId)
        })
        return bound
      })
    },
    dirFor(parent) {
      try {
        return options.dirFor?.(parent)
      } catch {
        return undefined
      }
    },
    remember(runId, parent) {
      parents.set(runId, parent)
    },
    forget(runId) {
      parents.delete(runId)
    },
    parentFor(runId) {
      return parents.get(runId)
    },
    registerAsk(messageId, fromRunId) {
      // Keep the first registration on an id conflict: a peer replaying
      // another peer's ask id must not redirect that ask's reply to itself.
      const existing = pendingAsks.get(messageId)
      if (existing && existing.from_run_id !== fromRunId) return
      pendingAsks.set(messageId, { from_run_id: fromRunId, message_id: messageId })
    },
    ensureInbound(sessionId) {
      if (loops.has(sessionId)) return
      loops.set(
        sessionId,
        startInboundLoop({ sessionId, runtime, poll, pollIntervalMs, onError: options.onError }),
      )
    },
    stopInbound(sessionId) {
      const loop = loops.get(sessionId)
      if (loop === undefined) return
      loop.stop()
      loops.delete(sessionId)
    },
    stop() {
      for (const loop of loops.values()) loop.stop()
      loops.clear()
    },
  }

  /**
   * A call with a session speaks as that conversation's own run. A reply's ask
   * edge lives on that run, so answering from the supervisor's identity is
   * refused as edge-absent; the child provider talks to the broker with the
   * bound credentials instead.
   */
  async function providerFor(sessionId: string): Promise<MessageProvider> {
    const bound = await runtime.bind(sessionId)
    let provider = boundProviders.get(sessionId)
    if (provider === undefined) {
      if (options.boundProvider) {
        provider = options.boundProvider(bound)
      } else {
        provider = createChildMessageProvider({
          surface: 'dsh-child',
          runId: bound.runId,
          broker: createBrokerChildBroker({
            brokerUrl: bound.brokerUrl,
            runId: bound.runId,
            token: bound.token,
          }),
          pendingAsks,
          pollGeneration: () => pollGeneration,
        })
      }
      boundProviders.set(sessionId, provider)
    }
    return provider
  }

  return runtime
}

async function bindSession(
  control: { client: MessagingClient },
  sessionId: string,
): Promise<BoundConversation> {
  const bound = await control.client.messageBind({ host: 'dsh', session_id: sessionId })
  return { sessionId, runId: bound.run_id, brokerUrl: bound.broker_url, token: bound.run_token }
}

/**
 * Name the bound run the way pi names its host run, so a child can address the
 * harness by label instead of being told a run id.
 *
 * The label pairs the host with the working directory's repo (or its basename)
 * and takes a run-id tail when there is nothing better to distinguish it, which
 * is the same rule the other surfaces use.
 */
export async function publishBoundName(
  bound: BoundConversation,
  dir: string,
  fetchImpl: typeof fetch = fetch,
): Promise<string | undefined> {
  const toplevel = await gitToplevel(dir).catch(() => '')
  const broker = createBrokerChildBroker(
    { brokerUrl: bound.brokerUrl, runId: bound.runId, token: bound.token },
    fetchImpl,
    { requestTimeoutMs: 5000 },
  )
  let listing: Awaited<ReturnType<typeof broker.peers>> | null = null
  try {
    // A listing with a peers_error carries detail, which the tail rule reads
    // as an unreadable listing; a transport failure reads the same way.
    listing = await broker.peers()
  } catch {
    listing = null
  }
  const taken = listing ? takenLabelsFromListing(listing, bound.runId) ?? null : null
  const label = defaultHostLabel({
    host: 'dsh',
    dir,
    toplevel,
    runId: bound.runId,
    taken,
  })
  if (label === '') return undefined
  // A rename that landed while the git and peers reads were in flight is a
  // person's choice: it outranks the derived default, so keep it and treat
  // the session as named. A label equal to the minted run id is not a name.
  const own = listing?.peers.find(peer => peer.run_id === bound.runId || peer.run_ids?.includes(bound.runId))
  if (own?.label && own.label !== bound.runId) return own.label
  try {
    // The derived label rides the /rename route marked as a default, so a
    // later rename of the conversation outranks it; /session_name stays for a
    // name a human chose.
    await broker.rename({ name: label, default: true })
    return label
  } catch {
    // A name that cannot be published leaves the run addressable by id; it is
    // not a reason to fail the bind.
    return undefined
  }
}

/** Read one conversation's feed: the queue its bound run consumes. */
export async function pollControl(bound: BoundConversation): Promise<BrokerFrame[]> {
  const frames = await postBroker(
    { brokerUrl: bound.brokerUrl, runId: bound.runId, token: bound.token },
    '/poll-control',
    {},
    fetch,
    AbortSignal.timeout(10_000),
  )
  return Array.isArray(frames) ? (frames as BrokerFrame[]) : []
}

/**
 * Deliver one inbound frame to the agent that started its sender.
 *
 * The broker reports the sender as a runtime id (`rt_N`) in `from_run_id` and
 * the public run id in `sender`; both are registered, because which one names a
 * delegation depends on where the spawn was made.
 */
export function deliverFrame(runtime: MessagingRuntime, frame: BrokerFrame): boolean {
  // The parse keeps the broker-stamped sender trusted over a sender-writable
  // payload field, and drops a frame whose sender or asker cannot be resolved.
  const ask = inboundFrameToAsk(frame)
  if (ask === undefined) return false

  const parent = runtime.parentFor(ask.from_run_id) ?? runtime.parentFor(frame.sender ?? '')
  if (parent === undefined) return false

  const message = inboundMessage(ask)
  if (parent.status === 'running') parent.inject(message)
  else parent.followup(message)

  if (ask.expects_reply) runtime.registerAsk(ask.message_id, ask.from_run_id)
  return true
}

export interface InboundLoopOptions {
  readonly sessionId: string
  readonly runtime: MessagingRuntime
  readonly poll: (bound: BoundConversation) => Promise<BrokerFrame[]>
  readonly pollIntervalMs: number
  readonly onError?: (error: unknown) => void
}

/**
 * Poll one conversation's feed until stopped. A failed poll reports and
 * continues: a broker that is briefly unreachable must not end delivery. The
 * same holds for a failed bind — the loop reports it and retries on the next
 * tick, so a bind that later succeeds recovers delivery.
 */
export function startInboundLoop(options: InboundLoopOptions): { stop(): void } {
  let stopped = false

  const pause = () => new Promise((resolve) => setTimeout(resolve, options.pollIntervalMs))

  const run = async (): Promise<void> => {
    // Mirrors pi's peer-poll gate: report the 1st and 3rd consecutive failure
    // of the loop, then stay quiet until a successful tick resets the counter,
    // so a persistent broker outage does not log one line per tick per session.
    let consecutiveFailures = 0
    const report = (error: unknown) => {
      consecutiveFailures += 1
      if (consecutiveFailures === 1 || consecutiveFailures === 3) options.onError?.(error)
    }

    while (!stopped) {
      let bound: BoundConversation
      try {
        bound = await options.runtime.bind(options.sessionId)
      } catch (error) {
        report(error)
        await pause()
        continue
      }
      // A stop that landed while the bind was suspended must not let the
      // in-flight cycle poll.
      if (stopped) return
      try {
        // Deliver the whole polled batch before honoring a stop: the frames
        // are already queued in this batch, and dropping the tail would lose
        // the settled child's final tell or ask.
        for (const frame of await options.poll(bound)) {
          deliverFrame(options.runtime, frame)
        }
        consecutiveFailures = 0
      } catch (error) {
        report(error)
      }
      // One pause per turn: a poll that returns empty must yield the event
      // loop, or delivery would spin and starve every timer in the host.
      await pause()
    }
  }

  void run()
  return {
    stop() {
      stopped = true
    },
  }
}
