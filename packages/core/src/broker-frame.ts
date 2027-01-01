// The one parser and formatter for inbound broker frames, shared by every TS
// surface. The parse rule and the header segments live here so pi and dsh
// compose one implementation instead of two copies that can drift.

import { PEER_MESSAGE_NOTICE } from './messaging-text.js'
import { sanitize } from './text.js'

/** One inbound peer ask, normalized away from the broker's wire shape. */
export interface PeerAsk {
  readonly from_run_id: string
  readonly message_id: string
  readonly message: string
  /** Mirrors the payload's expects_reply: true only for an ask, which is the sole decider for the reply instruction. */
  readonly expects_reply: boolean
}

/** Parse a broker control message that is an agent_message into a PeerAsk. */
export function parseControlMessage(msg: object): PeerAsk | null {
  const m = msg as Record<string, unknown>
  if (m.type !== 'agent_message') return null
  let payload = m.payload
  if (typeof payload === 'string') {
    try {
      payload = JSON.parse(payload)
    } catch {
      return null
    }
  }
  const p = payload as Record<string, unknown> | undefined
  if (!p || typeof p.message !== 'string' || !p.message) return null
  // A message id is what an answer correlates against, so only an ask needs one:
  // the broker refuses an expects_reply send without it. A tell opens no edge.
  // The broker refuses a send whose payload and envelope ids disagree, so a row
  // carrying both agrees. A row queued with the id on the envelope only still
  // names the id a reply correlates against.
  const payloadId = String(p.id ?? '')
  const messageId = payloadId !== ''
    ? payloadId
    : typeof m.id === 'string' ? m.id : ''
  // The sender is the broker's stamp on the queued row, which the sender cannot
  // write. The payload's copy is only a fallback for a row queued without one:
  // reading it first would let any peer announce itself as another run, which
  // the frame above the body would then repeat as fact.
  const stamped = typeof m.from_run_id === 'string' && m.from_run_id !== '' ? m.from_run_id : undefined
  const fromRunId = stamped ?? String(p.from_run_id ?? p.from ?? '')
  // An ask with no asker could never be answered; drop it instead of
  // surfacing a reply target that routes to an empty run id.
  if (!fromRunId) return null
  const expects_reply = p.expects_reply === true
  return { from_run_id: fromRunId, message_id: messageId, message: p.message, expects_reply }
}

export interface InboundAskBodyOptions {
  /** The ask reader's surface: each mode has a different reader, so each names
   * its own. A tell is always a peer's message, so it renders the peer heading
   * regardless of the surface that received it. */
  /** The heading is a plain string: each surface supplies its own label, and
   * core does not catalogue per-surface copy. */
  heading: string
  /** The reply instruction appended when the frame is an ask; the id is
   * pre-quoted. Absent, the default is the avenor_message call syntax. */
  replyInstruction?: (messageId: string) => string
}

/**
 * Format an inbound peer message as a steer body. Every surface shares the
 * formatter, so the heading, the provenance notice and the reply instruction
 * cannot drift between the surfaces that surface one.
 *
 * The notice is not decoration: a peer writes the text below it, and the reader
 * is a model that will otherwise read a peer's words in the strongest position it
 * has, indistinguishable from the operator's own message. No role is rendered:
 * nothing on the wire is stamped with one, so printing it would print the
 * sender's own claim about its authority.
 */
export function formatInboundAskBody(ask: PeerAsk, options: InboundAskBodyOptions): string {
  const { from, idSegment } = inboundAskSegments(ask)
  const body =
    `**📨 ${options.heading}**${from}${idSegment}\n\n` +
    `${PEER_MESSAGE_NOTICE}\n\n` +
    `${ask.message}`
  if (!ask.expects_reply) return body
  const replyInstruction = options.replyInstruction
    ? options.replyInstruction(ask.message_id)
    : `\n\nTo answer, use avenor_message({ action: "reply", reply_to: ${JSON.stringify(ask.message_id)}, message: "..." }).`
  return body + replyInstruction
}

/** The header segments every inbound frame shares: the sender segment, and the
 * tell-only id segment — a tell opens no edge, so its header is the only place
 * the id a reply names can appear, while an ask already carries its id in the
 * reply instruction. The model-facing body and the display header both build
 * from these, so the two halves cannot drift. */
function inboundAskSegments(ask: PeerAsk): { from: string; idSegment: string } {
  return {
    from: ask.from_run_id ? ` from \`${sanitize(ask.from_run_id)}\`` : '',
    idSegment: !ask.expects_reply && ask.message_id !== ''
      ? ` (message id \`${sanitize(ask.message_id)}\`)` : '',
  }
}

/** The display half of an inbound peer frame: what the session log shows for a
 * message whose model-facing content keeps the provenance notice and the reply
 * instruction. Built from the same segments as the body so the two halves
 * cannot drift. */
export interface InboundAskDisplay {
  /** The plain-text header line: heading, sender, and (for a tell) its id. */
  header: string
  /** The sender's own message, exactly as the model reads it. */
  body: string
}

export function inboundAskDisplay(ask: PeerAsk, options: InboundAskBodyOptions): InboundAskDisplay {
  const { from, idSegment } = inboundAskSegments(ask)
  return { header: `📨 ${options.heading}${from}${idSegment}`, body: ask.message }
}

const MAX_BROKER_SESSION_ID_BYTES = 200
const DISALLOWED_SESSION_ID_RUNES = /[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/u

/** Mirrors internal/messaging.ValidSessionID: 1-200 UTF-8 bytes, single path component, no disallowed runes. */
export function isValidBrokerSessionId(id: string): boolean {
  if (id === '' || id === '.' || id === '..' || /[/\\]/.test(id)) return false
  if (Buffer.byteLength(id, 'utf8') > MAX_BROKER_SESSION_ID_BYTES) return false
  if (typeof id.isWellFormed === 'function' && !id.isWellFormed()) return false
  return !DISALLOWED_SESSION_ID_RUNES.test(id)
}
