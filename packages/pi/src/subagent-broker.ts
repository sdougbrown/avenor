// Sub-agent broker mode.
//
// When the avenor pi provider launches a pi sub-process it injects broker
// credentials via AVENOR_BROKER_URL / AVENOR_RUN_ID / AVENOR_BROKER_TOKEN. In
// that mode the extension polls its own run for inbound asks. The shared
// HTTP adapter in core sends messages using the same credentials.

import { randomUUID } from 'node:crypto'
import fs from 'node:fs'
import path from 'node:path'

import {
  postBroker,
} from '@dougbots/avenor-core'
import type { SubAgentEnv } from '@dougbots/avenor-core'

// The shared inbound-frame parse and formatter live in core, so pi and dsh
// cannot drift. The type surfaces keep their pi-side names.
export { formatInboundAskBody, inboundAskDisplay, parseControlMessage } from '@dougbots/avenor-core'
export type { InboundAskBodyOptions, InboundAskDisplay } from '@dougbots/avenor-core'
export type { PeerAsk as InboundAsk } from '@dougbots/avenor-core'

// The shared HTTP broker adapter, its request helpers, and its error type.
export {
  BrokerHttpError,
  createBrokerChildBroker,
  isInvalidNameRefusal,
  postBroker,
  publishHarnessName,
  publishLastTurn,
} from '@dougbots/avenor-core'
export type { LastTurnRecord } from '@dougbots/avenor-core'
export type { SubAgentEnv } from '@dougbots/avenor-core'

export function readSubAgentEnv(env: NodeJS.ProcessEnv = process.env): SubAgentEnv | null {
  const brokerUrl = env.AVENOR_BROKER_URL ?? ''
  const runId = env.AVENOR_RUN_ID ?? ''
  const token = env.AVENOR_BROKER_TOKEN ?? ''
  if (brokerUrl && runId && token) return { brokerUrl, runId, token }
  return null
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

/** A top-level session keeps this pair in memory for its entire lifetime. */
export function createTopLevelPeerEnv(brokerUrl: string, nodeToken?: string): SubAgentEnv {
  const url = new URL(brokerUrl)
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.search || url.hash) {
    throw new Error(`the broker URL must be an HTTP(S) URL without credentials, query, or fragment: ${brokerUrl}`)
  }
  return {
    brokerUrl: url.href.replace(/\/$/, ''),
    runId: `pi-${randomUUID()}`,
    token: randomUUID(),
    ...(nodeToken ? { nodeToken } : {}),
  }
}

export async function registerTopLevelPeer(env: SubAgentEnv, fetchImpl: typeof fetch = fetch, signal?: AbortSignal): Promise<void> {
  const result = await postBroker(
    env,
    '/register',
    { peer: true, ...(env.nodeToken ? { node_token: env.nodeToken } : {}) },
    fetchImpl,
    signal,
  ) as Record<string, unknown> | null
  if (result?.peer !== true || result?.run_id !== env.runId || result?.token !== env.token) {
    throw new Error('the broker did not confirm the chosen peer identity')
  }
}


export const PEER_MESSAGE_CUSTOM_TYPE = 'avenor-peer-message'



