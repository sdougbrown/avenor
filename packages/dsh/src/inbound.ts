import {
  formatInboundAskBody,
  parseControlMessage,
} from '@dougbots/avenor-core'
import type { InboundAskBodyOptions, PeerAsk } from '@dougbots/avenor-core'
import type { BrokerFrame } from './messaging.js'
import type { UserMessageLike } from './types.js'

export type { PeerAsk } from '@dougbots/avenor-core'

/**
 * Normalize one `/poll-control` frame with the shared parse: only an
 * `agent_message` frame is a peer message (the feed also carries lifecycle
 * notices), a string payload is JSON-parsed first, and a frame without message
 * text or a resolvable sender is dropped rather than delivered as an empty or
 * unanswerable turn.
 */
export function inboundFrameToAsk(frame: BrokerFrame): PeerAsk | undefined {
  return parseControlMessage(frame) ?? undefined
}

/** Dsh's reply instruction for an ask, phrased for the dsh avenor_message tool. */
const replyInstruction = (messageId: string): string =>
  `\n\nTo answer, use avenor_message with action "reply", reply_to ${JSON.stringify(messageId)}, and your message.`

const bodyOptions: InboundAskBodyOptions = { heading: 'Message from peer', replyInstruction }

/**
 * Format one inbound frame as a user-role message, from the shared body
 * formatter: asks carry the reply instruction because the asker is blocked
 * until it is answered; tells carry their message id, since a tell opens no
 * reply edge and the header is the only place that id can appear.
 */
export function inboundMessage(ask: PeerAsk): UserMessageLike {
  return {
    id: crypto.randomUUID(),
    role: 'user',
    content: [
      {
        type: 'text',
        text: formatInboundAskBody(ask, bodyOptions),
      },
    ],
    source: { kind: 'user' },
  }
}
