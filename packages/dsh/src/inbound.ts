import { PEER_MESSAGE_NOTICE, sanitize } from '@dougbots/avenor-core'
import type { BrokerFrame, BrokerFramePayload } from './messaging.js'
import type { UserMessageLike } from './types.js'

/** One inbound peer frame, normalized away from the broker's wire shape. */
export interface PeerAsk {
  readonly fromRunId: string
  readonly messageId: string
  readonly message: string
  readonly expectsReply: boolean
}

/**
 * A peer writes the text below this notice, and the reader is a model that
 * would otherwise read a peer's words in the strongest position it has,
 * indistinguishable from the operator's own message.
 */

/**
 * Normalize one `/poll-control` frame, mirroring pi's `parseControlMessage`:
 * only an `agent_message` frame is a peer message (the feed also carries
 * lifecycle notices), a string payload is JSON-parsed first, and a frame
 * without message text or a resolvable sender is dropped rather than
 * delivered as an empty or unanswerable turn.
 */
export function inboundFrameToAsk(frame: BrokerFrame): PeerAsk | undefined {
  if (frame.type !== 'agent_message') return undefined
  let payload: BrokerFramePayload | undefined = typeof frame.payload === 'string'
    ? (() => {
        try {
          return JSON.parse(frame.payload as string) as BrokerFramePayload
        } catch {
          return undefined
        }
      })()
    : frame.payload
  const message = payload?.message
  if (typeof message !== 'string' || message === '') return undefined
  // The sender is the broker's stamp on the queued row, which the sender
  // cannot write; the payload's copy is only a fallback for a row queued
  // without one. Reading it first would let any peer announce itself as
  // another run.
  const fromRunId = frame.from_run_id ?? String(payload?.from_run_id ?? payload?.from ?? '')
  // An ask with no asker could never be answered; drop it.
  if (fromRunId === '') return undefined
  return {
    fromRunId,
    messageId: payload?.id ?? frame.id ?? '',
    message,
    expectsReply: payload?.expects_reply === true,
  }
}

/**
 * Format one inbound frame as a user-role message. Asks carry the reply
 * instruction because the asker is blocked until it is answered; tells carry
 * their message id, since a tell opens no reply edge and the header is the only
 * place that id can appear.
 */
export function inboundMessage(ask: PeerAsk): UserMessageLike {
  const sender = ask.fromRunId ? ` from \`${ask.fromRunId}\`` : ''
  const idSuffix =
    !ask.expectsReply && ask.messageId !== ''
      ? ` (message id \`${sanitize(ask.messageId)}\`)`
      : ''
  const replyInstruction = ask.expectsReply
    ? `\n\nTo answer, use avenor_message with action "reply", reply_to ${JSON.stringify(ask.messageId)}, and your message.`
    : ''

  return {
    id: crypto.randomUUID(),
    role: 'user',
    content: [
      {
        type: 'text',
        text: `**📨 Message from peer**${sender}${idSuffix}\n\n${PEER_MESSAGE_NOTICE}\n\n${ask.message}${replyInstruction}`,
      },
    ],
    source: { kind: 'user' },
  }
}
