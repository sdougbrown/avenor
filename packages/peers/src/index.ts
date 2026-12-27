import { randomUUID } from 'node:crypto'
import fs from 'node:fs'
import path from 'node:path'

import {
  gitRepoName,
  publishBrokerActivity,
  type BrokerActivity,
  isValidBrokerSessionId,
  matchPeerRows,
  postBroker,
  type MessageProvider,
  type PeerRecord,
  type ProviderResult,
  type SubAgentEnv,
  ToolError,
} from '@dougbots/avenor-core'

export type { SubAgentEnv }

export function createActivityPublisher(resolveRepo: (dir: string) => Promise<string> = gitRepoName) {
  const repos = new Map<string, Promise<string>>()
  return async (env: SubAgentEnv, activity: BrokerActivity, fetchImpl = fetch, signal?: AbortSignal) => {
    const { dir } = activity
    if (!activity.repo && dir) {
      let pending = repos.get(dir)
      if (!pending) {
        pending = resolveRepo(dir).catch(() => '')
        repos.set(dir, pending)
      }
      const resolved = await pending
      if (!resolved && repos.get(dir) === pending) repos.delete(dir)
      activity = { ...activity, repo: resolved }
    }
    await publishBrokerActivity(env, activity, fetchImpl, signal)
  }
}

export interface TopLevelClientConfig {
  broker_url: string
  node_token: string
  label?: string
}

export function clientConfigPath(env: NodeJS.ProcessEnv = process.env): string {
  if (env.AVENOR_CLIENT_CONFIG) return env.AVENOR_CLIENT_CONFIG
  const home = env.HOME || ''
  if (!home) return ''
  const base = env.XDG_CONFIG_HOME && env.XDG_CONFIG_HOME.startsWith('/')
    ? env.XDG_CONFIG_HOME
    : path.join(home, '.config')
  return path.join(base, 'avenor', 'client.json')
}

/** The node client config `avenor broker init` / `enroll` writes. */
export function readClientConfig(env: NodeJS.ProcessEnv = process.env): TopLevelClientConfig | null {
  const file = clientConfigPath(env)
  if (!file) return null
  try {
    const parsed = JSON.parse(fs.readFileSync(file, 'utf8')) as Record<string, unknown> | null
    if (!parsed || typeof parsed !== 'object') return null
    if (typeof parsed.broker_url !== 'string' || parsed.broker_url === '') return null
    if (typeof parsed.node_token !== 'string' || parsed.node_token === '') return null
    return {
      broker_url: parsed.broker_url,
      node_token: parsed.node_token,
      ...(typeof parsed.label === 'string' && parsed.label !== '' ? { label: parsed.label } : {}),
    }
  } catch {
    return null
  }
}

function loopbackHost(hostname: string): boolean {
  const host = hostname.toLowerCase()
  if (host === 'localhost') return true
  if (host === '::1' || host === '[::1]') return true
  const octets = host.split('.')
  return octets.length === 4 && octets.every(part => /^\d{1,3}$/.test(part) && Number(part) <= 255) && octets[0] === '127'
}

/** A top-level session keeps this pair in memory for its entire lifetime. */
export function createTopLevelPeerEnv(brokerUrl: string, nodeToken?: string, host = 'pi'): SubAgentEnv {
  const url = new URL(brokerUrl)
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.search || url.hash) {
    throw new Error(`the broker URL must be an HTTP(S) URL without credentials, query, or fragment: ${brokerUrl}`)
  }
  if (url.protocol === 'http:' && !loopbackHost(url.hostname)) {
    throw new Error(`a plaintext http broker URL may reach only this host: ${brokerUrl}`)
  }
  return {
    brokerUrl: url.href.replace(/\/$/, ''),
    runId: `${host}-${randomUUID()}`,
    token: randomUUID(),
    ...(nodeToken ? { nodeToken } : {}),
  }
}

export async function registerTopLevelPeer(
  env: SubAgentEnv,
  fetchImpl: typeof fetch = fetch,
  signal?: AbortSignal,
  identity?: { backend?: string; sessionId?: string },
): Promise<void> {
  const validIdentity = identity?.backend && identity.sessionId
    && isValidBrokerSessionId(identity.backend)
    && isValidBrokerSessionId(identity.sessionId)
  const result = await postBroker(
    env,
    '/register',
    {
      peer: true,
      ...(env.nodeToken ? { node_token: env.nodeToken } : {}),
      ...(validIdentity ? { backend: identity.backend, session_id: identity.sessionId } : {}),
    },
    fetchImpl,
    signal,
  ) as Record<string, unknown> | null
  if (result?.peer !== true || result?.run_id !== env.runId || result?.token !== env.token) {
    throw new Error('the broker did not confirm the chosen peer identity')
  }
}

/** Compose independent authorities without treating equal IDs as proof of equal identity. */
export function combinePeerProviders(localSource: MessageProvider | (() => MessageProvider | null), central: MessageProvider): MessageProvider {
  const local = () => typeof localSource === 'function' ? localSource() : localSource
  const providers = () => {
    const host = local()
    return host && host !== central ? [host, central] : [central]
  }
  const authorities = new WeakMap<MessageProvider, number>()
  let nextAuthority = 0
  function authority(provider: MessageProvider): number {
    let id = authorities.get(provider)
    if (id === undefined) { id = nextAuthority++; authorities.set(provider, id) }
    return id
  }
  const ROUTE_MEMORY = 1024
  const routes = new Map<string, { provider: MessageProvider; id: string; publicId?: string }>()
  const outgoing = new Map<string, MessageProvider | null>()
  function remember<K, V>(memory: Map<K, V>, key: K, value: V) {
    memory.set(key, value)
    if (memory.size > ROUTE_MEMORY) {
      const oldest = memory.keys().next()
      if (!oldest.done) memory.delete(oldest.value)
    }
  }
  const claims = new Map<string, MessageProvider>()
  const resumed = new WeakMap<ProviderResult, MessageProvider>()

  function route(key: string) {
    const found = routes.get(key)
    if (!found) throw new ToolError('unknown_target', 'the resolved peer route is no longer available')
    return found
  }

  async function rememberProvider(provider: MessageProvider, result: Promise<ProviderResult>) {
    const answer = await result
    if (answer.messageId) {
      const previous = outgoing.get(answer.messageId)
      remember(outgoing, answer.messageId, previous === undefined || previous === provider ? provider : null)
    }
    return answer
  }

  async function listing(snapshot: MessageProvider[], operation?: 'tell' | 'last' | 'resume') {
    const results = await Promise.all(snapshot.map(p => p.peers()))
    const hostIndex = snapshot.findIndex(provider => provider !== central)
    const host = hostIndex === -1 ? undefined : snapshot[hostIndex]
    const hostResult = hostIndex === -1 ? undefined : results[hostIndex]
    const centralResult = results[snapshot.indexOf(central)]
    const sameBroker = !!hostResult?.parentGeneration && hostResult.parentGeneration === centralResult.generation
    const parentKeys = sameBroker ? hostResult?.parentKeys ?? {} : {}
    const centralIds = new Set(centralResult.peers.map(peer => peer.run_id))
    const centralRunIds = new Set(centralResult.peers.flatMap(peer => peer.run_ids ?? []))
    const hidden = new Set<string>()
    const aliases = new Map<string, string>()
    for (const [runId, key] of Object.entries(parentKeys)) {
      if (centralResult.projected) {
        // Only the parent key ties a local row to a central conversation.
        // Resume still belongs to the supervisor that owns the runtime.
        if (operation !== 'resume' && centralRunIds.has(key)) hidden.add(runId)
      } else if (key !== runId) aliases.set(key, runId)
    }
    const isHostHidden = (peer: PeerRecord) => {
      const ids = peer.run_ids?.length ? peer.run_ids : [peer.run_id]
      return hidden.has(peer.run_id) || ids.some(id => hidden.has(id) || (parentKeys[id] === id && centralIds.has(id)))
    }
    const listed = results.flatMap((r, i) => r.peers
      .filter(peer => i === hostIndex
        ? !isHostHidden(peer)
        : !aliases.has(peer.run_id))
      .map(peer => ({ peer, provider: snapshot[i] })))
    return { results, listed, aliases, host, hidden }
  }

  return {
    ...central,
    surface: () => 'pi-host',
    role: () => 'host',
    onResumed: result => resumed.get(result)?.onResumed?.(result),
    registerResumed: result => resumed.get(result)?.registerResumed?.(result) ?? Promise.resolve(),
    caller: () => ({ kind: 'owner', runId: central.caller().runId }),
    async peers() {
      const { results, listed } = await listing(providers())
      return { peers: listed.map(entry => entry.peer), detail: results.map(r => r.detail).filter(Boolean).join('; ') || undefined }
    },
    async resolve(ref, operation = 'tell', node) {
      const snapshot = providers()
      const { results, listed, aliases, host, hidden } = await listing(snapshot, operation)
      if (results.some(r => r.detail)) throw new Error('the peer listing is incomplete: ' + results.map(r => r.detail).filter(Boolean).join('; '))
      const rows = listed.map(({ peer, provider }) => ({ ...peer, provider }))
      const own = host ? await host.resolve(ref, operation, node) : undefined
      const publicResolution = own?.match === 'unique' && own.publicRunId === ref && !hidden.has(own.runId) ? own : undefined
      if (publicResolution && host && !rows.some(row => row.provider === host && row.run_id === ref)) {
        rows.push({ run_id: ref, label: publicResolution.label, ...(node ? { node } : {}), provider: host })
      }
      const aliased = aliases.get(ref)
      const options = { node, callerRunId: central.caller().runId }
      const { resolution: matched, row: hit } = aliased !== undefined && host
        ? matchPeerRows(rows.filter(row => row.provider === host), aliased, operation, false, options)
        : matchPeerRows(rows, ref, operation, ref === options.callerRunId, options)
      if (matched.match !== 'unique' || !hit) return matched
      const resolved = hit.provider === host
        ? publicResolution && hit.run_id === ref ? publicResolution : await hit.provider.resolve(hit.run_id, operation, node)
        : matched
      if (resolved.match !== 'unique') throw new Error('the peer changed during resolution')
      const key = JSON.stringify([authority(hit.provider), resolved.runId, resolved.publicRunId])
      remember(routes, key, { provider: hit.provider, id: resolved.runId, publicId: resolved.publicRunId })
      return { ...resolved, routeKey: key, publicRunId: resolved.publicRunId ?? hit.run_id }
    },
    controlReply: (target, payload) => {
      const host = local()
      if (!host?.controlReply) throw new ToolError('not_permitted', 'no local supervisor accepts control replies')
      return host.controlReply(target, payload)
    },
    state: (key) => { const r = route(key); return r.provider.state(r.id, r.publicId) },
    tell: (key, message) => { const r = route(key); return r.provider.tell(r.id, message, r.publicId) },
    ask: (key, message, timeout, signal, _publicRunId, returnIfBusy) => {
      const r = route(key)
      return rememberProvider(r.provider, r.provider.ask(r.id, message, timeout, signal, r.publicId, returnIfBusy))
    },
    async last(key) {
      const r = route(key)
      const result = await r.provider.last(r.id, r.publicId)
      return { ...result, runtimeId: result.runtimeId ?? r.id }
    },
    async resume(req) {
      const r = route(req.target)
      const result = await r.provider.resume({ ...req, target: r.id })
      resumed.set(result, r.provider)
      return result
    },
    rename: req => {
      if (!req.sessionId || req.sessionId === central.caller().runId) return central.rename(req)
      const host = local()
      if (!host) throw new ToolError('not_permitted', 'no local supervisor owns that session')
      return host.rename(req)
    },
    updateWorkingOn: workingOn => central.updateWorkingOn(workingOn),
    withdraw: id => {
      const owner = outgoing.get(id)
      if (!owner) throw new ToolError('not_permitted', 'this session does not own that outbound message')
      return owner.withdraw(id)
    },
    claimAsk(id) {
      const found = providers().flatMap(provider => {
        const asker = provider.claimAsk?.(id)
        return asker === undefined ? [] : [{ provider, asker }]
      })
      if (found.length !== 1) {
        for (const hit of found) hit.provider.restoreAsk?.(id, hit.asker)
        if (found.length > 1) throw new ToolError('not_permitted', 'multiple identities own that inbound message')
        return undefined
      }
      claims.set(id, found[0].provider)
      return found[0].asker
    },
    restoreAsk(id, asker) { claims.get(id)?.restoreAsk?.(id, asker); claims.delete(id) },
    releaseAsk(id) { claims.get(id)?.releaseAsk?.(id); claims.delete(id) },
    reply(id, message, asker) {
      const owner = claims.get(id)
      if (!owner) {
        return central.reply(id, message, asker)
      }
      return owner.reply(id, message, asker)
    },
  }
}
