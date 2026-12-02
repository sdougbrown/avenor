// Sub-agent broker mode.
//
// When the avenor pi provider launches a pi sub-process it injects broker
// credentials via AVENOR_BROKER_URL / AVENOR_RUN_ID / AVENOR_BROKER_TOKEN. In
// that mode the extension polls its own run for inbound asks. The shared
// HTTP adapter in core sends messages using the same credentials.

import { randomUUID } from 'node:crypto'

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

/** A top-level session keeps this pair in memory for its entire lifetime. */
export function createTopLevelPeerEnv(brokerUrl: string): SubAgentEnv {
  const url = new URL(brokerUrl)
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.search || url.hash) {
    throw new Error(`the broker URL must be an HTTP(S) URL without credentials, query, or fragment: ${brokerUrl}`)
  }
  return { brokerUrl: url.href.replace(/\/$/, ''), runId: `pi-${randomUUID()}`, token: randomUUID() }
}

export async function registerTopLevelPeer(env: SubAgentEnv, fetchImpl: typeof fetch = fetch, signal?: AbortSignal): Promise<void> {
  const result = await postBroker(env, '/register', { peer: true }, fetchImpl, signal) as Record<string, unknown> | null
  if (result?.peer !== true || result?.run_id !== env.runId || result?.token !== env.token) {
    throw new Error('the broker did not confirm the chosen peer identity')
  }
}


export const PEER_MESSAGE_CUSTOM_TYPE = 'avenor-peer-message'



