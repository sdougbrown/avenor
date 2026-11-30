import {
  createHostMessageProvider,
  getSupervisorClient,
  installAskClaims,
  isGenerationMismatchError,
  messageTool,
  peersTool,
  SUPERVISOR_RUN_ID,
  type PendingAsk,
} from '@dougbots/avenor-core'

/** The control client the supervisor hands out; a superset of MessageClient. */
export type MessagingClient = Awaited<ReturnType<typeof getSupervisorClient>>['client']
type PendingAskMap = Map<string, PendingAsk>

/** The broker identity a host surface answers as. */
export const HOST_RUN_ID = SUPERVISOR_RUN_ID

export interface MessagingHost {
  /** The run id children address when they message the harness back. */
  readonly hostRunId: string
  message(args: unknown): Promise<unknown>
  peers(args: unknown): Promise<unknown>
}

export interface MessagingHostOptions {
  readonly client: MessagingClient
  readonly supervisorId: string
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
  const pendingAsks = new Map() as PendingAskMap
  const claims = new Map<string, { asker: string; generation: number }>()
  const pollGeneration = 0

  const provider = createHostMessageProvider({
    surface: 'dsh-host',
    supervisorId: options.supervisorId,
    generation,
    client: options.client,
    pollGeneration: () => pollGeneration,
  })
  // No inbound poll runs yet, so every ask claim is scoped to generation zero
  // and expires with the process. Wiring the receive loop is what fills
  // `pendingAsks`; the claim pair exists so a reply can release through it.
  installAskClaims(provider, claims, pendingAsks, () => pollGeneration)

  return {
    hostRunId: SUPERVISOR_RUN_ID,
    message: (args) => messageTool(args, provider),
    peers: (args) => peersTool(args, provider),
  }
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
): () => Promise<MessagingHost> {
  let binding: { client: MessagingClient; host: MessagingHost; raw: MessagingHost } | undefined

  async function buildHost(session: { client: MessagingClient; supervisorId: string }) {
    const raw = await createMessagingHost(session)
    // Wrap the raw host so each dispatch carries the retry-once policy, and
    // cache the wrapper so callers get a stable host object per client.
    binding = { client: session.client, host: wrap(raw), raw }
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
