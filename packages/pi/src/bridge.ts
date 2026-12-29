import type { BridgeClient } from '@dougbots/avenor-core'

/** The one stable session id Pi binds on the bridge. */
export const PI_SESSION_ID = 'pi'
export const PEER_MESSAGE_CUSTOM_TYPE = 'avenor-peer-message'

/**
 * The bridge methods Pi uses. Tests inject a fake implementing this shape.
 */
export type PiBridge = Pick<
  BridgeClient,
  | 'start'
  | 'toolCall'
  | 'sessionBind'
  | 'sessionUnbind'
  | 'sessionInbound'
  | 'sessionActivity'
  | 'sessionHarnessName'
  | 'sessionLastTurn'
  | 'inboundDeliveryFailed'
  | 'nestedCounts'
  | 'runWatch'
  | 'runUnwatch'
  | 'onNotification'
  | 'close'
>
