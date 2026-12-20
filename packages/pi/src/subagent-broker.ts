// Sub-agent broker mode.
//
// When the avenor pi provider launches a pi sub-process it injects broker
// credentials via AVENOR_BROKER_URL / AVENOR_RUN_ID / AVENOR_BROKER_TOKEN. In
// that mode the extension polls its own run for inbound asks. The shared
// HTTP adapter in core sends messages using the same credentials.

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
  isValidBrokerSessionId,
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

export {
  clientConfigPath,
  createTopLevelPeerEnv,
  readClientConfig,
  registerTopLevelPeer,
  createActivityPublisher,
  type TopLevelClientConfig,
} from '@dougbots/avenor-peers'


export const PEER_MESSAGE_CUSTOM_TYPE = 'avenor-peer-message'



