// Pure wire helpers for the avenor broker's messaging contract
// (docs/messaging.md): the message-id minter, the /send envelope, the queued
// agent_message payload, the reply extraction and the ask failure sentences.
// The shapes mirror packages/core/src/messaging-text.ts (newMsgID,
// extractReplyMessage, renderAskFailure, quote),
// packages/core/src/broker-http.ts (buildAgentMessage) and
// packages/pi/src/subagent-broker.ts (parseControlMessage),
// so a mod, a pi child and a Go child all put the same bytes on the wire. The
// parsed row's `expectsReply` field mirrors pi's `InboundAsk.expects_reply`,
// and it alone decides whether a frame invites a reply.
// A hooks module imports its own files and "claude-code", nothing else, so the
// ask, reply and tell templates and their escaping are copied from the schemas
// rather than imported; change schemas/message.outcome.json and
// messaging-text.ts first. Nothing here touches the engine call object.

export const MAX_WAIT_MS = 600000

/**
 * The acceptance window a minted message id encodes: two wait windows, so an
 * ask keeps its edge for one more window after the asker's own wait ends.
 */
export const MESSAGE_HORIZON_MS = 2 * MAX_WAIT_MS

/** The id shape mintMessageID produces; ask records use it as a file name. */
export const MESSAGE_ID = /^av1\.[0-9a-z]+\.[0-9a-f]{32}$/

const NON_PRINTABLE = /[\p{Cf}\p{Zl}\p{Zp}]/u

function safeParse(text) {
  try {
    return JSON.parse(text)
  } catch (err) {
    return null
  }
}

/**
 * Random bytes as lowercase hex: the suffix of a self-minted run id, and the
 * randomness mintMessageID appends to its encoded deadline.
 */
export function randomHex(nBytes) {
  const bytes = new Uint8Array(nBytes)
  globalThis.crypto.getRandomValues(bytes)
  let out = ""
  for (const byte of bytes) {
    out += byte.toString(16).padStart(2, "0")
  }
  return out
}

/**
 * A versioned message id whose encoded acceptance deadline spans the acceptance
 * horizon, exactly like messaging.NewMsgID / newMsgID.
 */
export function mintMessageID(now) {
  return "av1." + Math.trunc(now + MESSAGE_HORIZON_MS).toString(36) + "." + randomHex(16)
}

/** Reduce a caller-supplied ask timeout to what the broker accepts. */
export function normalizeAskTimeoutMs(ms) {
  const value = typeof ms === "number" && Number.isFinite(ms) ? Math.trunc(ms) : 0
  return value > 0 && value <= MAX_WAIT_MS ? value : MAX_WAIT_MS
}

/**
 * The /send body for one agent_message — the TS child child-broker's
 * buildAgentMessage shape: fire-and-forget when no expectsReply and no
 * replyTo, an ask when expectsReply, a reply when replyTo names the ask.
 */
export function buildAgentMessage(fields) {
  const payload = {
    id: fields.messageId,
    from: fields.fromRunId,
    from_run_id: fields.fromRunId,
    to_run_id: fields.toRunId,
    message: fields.message,
    role: fields.role,
  }
  if (fields.expectsReply) {
    payload.expects_reply = true
  }
  if (fields.replyTo) {
    payload.reply_to = fields.replyTo
  }
  // Credentials (run_id/token) are spread around this body by the poster,
  // mirroring the TS child's postBroker, which never lets a caller override them.
  return {
    from_run_id: fields.fromRunId,
    to_run_id: fields.toRunId,
    type: "agent_message",
    message_id: fields.messageId,
    payload: payload,
    generation: fields.generation || undefined,
  }
}

/**
 * A queued control row parsed to the peer-message facts. `message_id` is the
 * payload's id when it carries one, else the broker's envelope id, and empty
 * only when neither does; `expectsReply` mirrors the payload's expects_reply,
 * and it alone decides whether the frame invites a reply, because only an ask
 * has an edge this surface answers on. Null when the row is not a readable
 * peer message: control rows (continue, cancel, …) are not.
 */
export function parseControlMessage(msg) {
  const entry = msg === null || typeof msg !== "object" ? {} : msg
  const isAgentMessage = entry.type === "agent_message"
  if (!isAgentMessage) return null
  let payload = entry.payload
  if (typeof payload === "string") {
    payload = safeParse(payload)
  }
  const body = payload === null || typeof payload !== "object" ? {} : payload
  // The broker stamps the sender on the queued row, and a sender cannot write
  // that. The payload's copies are only a fallback for a row queued without one
  // (the self-queue push-control path), because a payload's `from` is whatever
  // the sender chose: reading it first let a peer name itself in the frame.
  const fromRunId = typeof entry.from_run_id === "string" && entry.from_run_id !== "" ? entry.from_run_id
    : typeof body.from_run_id === "string" ? body.from_run_id
    : typeof body.from === "string" ? body.from : ""
  const message = typeof body.message === "string" ? body.message : ""
  // The broker refuses a send whose payload and envelope ids disagree, so a row
  // carrying both agrees. A row queued with the id on the envelope only (the Pi
  // host tell) still names the id a reply correlates against.
  const messageId = typeof body.id === "string" && body.id !== "" ? body.id
    : typeof entry.id === "string" ? entry.id : ""
  if (fromRunId === "" || message === "") return null
  // The display name is the broker's stamp, then the stamped run id. A payload's
  // `from` never names the sender: /send does not validate it, so it is the
  // sender's own claim, and the frame is the one line a reader trusts.
  const sender = typeof entry.sender === "string" && entry.sender !== ""
    ? entry.sender
    : fromRunId
  const expectsReply = body.expects_reply === true
  return { fromRunId, sender, messageId, message, expectsReply }
}

/**
 * The text an inbound peer frame carries. The sender is the broker's own
 * display name for the run (server-stamped), never a field of the message
 * text. No role is rendered: nothing on the wire is stamped with one, so
 * printing it would print the sender's own claim about its authority.
 *
 * Only an ask opens an edge this layer answers on: a SendMessage to the peer
 * rides that edge. A tell has no edge, so its frame carries no reply
 * instruction, and the peer's run id and message id stay in the header for a
 * reader that chooses to send a new message.
 */
export function frameInboundAsk(ask) {
  const sender = ask.sender !== "" ? ask.sender : ask.fromRunId
  let frame = "**📨 Message from avenor peer `" + sender + "`** (broker run `" + ask.fromRunId + "`"
  // The id is peer-controlled: the header escapes it the way a quoted fact is
  // escaped, while the parsed id keeps the bytes a reply correlates against.
  frame += ask.messageId === "" ? "" : ", message id `" + escapeNonPrintable(ask.messageId) + "`"
  frame += ")\n\n"
  frame += ask.message
  if (ask.expectsReply === true) {
    frame += "\n\nReply with SendMessage to `avenor:" + ask.fromRunId + "` to answer this peer."
  }
  return frame
}

/** The reply text out of a /wait_reply result row, as the TS host reads it. */
export function extractReplyMessage(result) {
  const entry = result === null || typeof result !== "object" ? {} : result
  if (entry.timeout === true) return "(timeout: no reply received)"
  if (entry.cancelled === true) return "(cancelled)"
  const payload = typeof entry.payload === "string" ? safeParse(entry.payload) : entry.payload
  const body = payload === null || typeof payload !== "object" ? {} : payload
  const message = typeof body.message === "string" ? body.message : ""
  return message !== "" ? message : JSON.stringify(entry)
}

/**
 * Escape a value the way messaging-text.ts `escapeNonPrintable` does, so a
 * label or run id a peer controls cannot carry a bidi override or a zero-width
 * character into tool text. Byte-identical to internal/messaging.Quote.
 */
export function escapeNonPrintable(value) {
  let out = ""
  for (const character of value) {
    const code = character.codePointAt(0)
    if (character === '"') {
      out += '\\"'
      continue
    }
    if (character === "\\") {
      out += "\\\\"
      continue
    }
    if (character === "\b") {
      out += "\\b"
      continue
    }
    if (character === "\f") {
      out += "\\f"
      continue
    }
    if (character === "\n") {
      out += "\\n"
      continue
    }
    if (character === "\r") {
      out += "\\r"
      continue
    }
    if (character === "\t") {
      out += "\\t"
      continue
    }
    const unprintable = code < 0x20 || code === 0x7f || (code >= 0x80 && code <= 0x9f) ||
      NON_PRINTABLE.test(character)
    if (unprintable) {
      out += code > 0xffff
        ? "\\u" + (0xd800 + ((code - 0x10000) >> 10)).toString(16).padStart(4, "0") +
          "\\u" + (0xdc00 + ((code - 0x10000) & 0x3ff)).toString(16).padStart(4, "0")
        : "\\u" + code.toString(16).padStart(4, "0")
      continue
    }
    out += character
  }
  return out
}

/** A value as one quoted template fact, as messaging-text.ts `quote`. */
export function quote(value) {
  return '"' + escapeNonPrintable(typeof value === "string" ? value : String(value)) + '"'
}

/**
 * The ask column of schemas/message.outcome.json, verbatim. Templates carry no
 * literal quotes: the facts arrive pre-quoted, exactly as
 * internal/messaging.Repair takes them.
 */
const ASK_TEMPLATES = {
  sent: 'ask {message_id} delivered to {target}; the target is busy. The reply will arrive as a message. To withdraw, use avenor_message action="withdraw" message_id={message_id}',
  "timed-out": 'no reply to {message_id} from {target} before the timeout; the ask stays open for a later answer, and avenor_message action="withdraw" message_id={message_id} drops it',
  "not-sent": "ask {message_id} was not sent to {target}; nothing is pending",
  "possibly-pending": 'ask {message_id} to {target} may still be pending; if no reply arrives, withdraw it with avenor_message action="withdraw" message_id={message_id}',
  "lost": "ask {message_id} to {target} is lost and cannot be withdrawn; nothing is pending",
  "edge-absent": "no ask {message_id} is pending on {target}; nothing is pending",
}

function substitute(template, facts) {
  return template.replace(/\{([a-z_]+)\}/g, (whole, key) =>
    Object.prototype.hasOwnProperty.call(facts, key) ? facts[key] : whole)
}

/**
 * The shared ask failure sentence, as messaging-text.ts `renderAskFailure`
 * renders it, so a Claude peer reads the same sentence and the same withdraw
 * guidance every other surface gives instead of raw wire text. An outcome with
 * no ask template renders the possibly-pending sentence, the contract's own
 * fallback for an unclassified failure.
 */
export function renderAskFailure(messageId, target, outcome) {
  const known = Object.prototype.hasOwnProperty.call(ASK_TEMPLATES, outcome)
  const template = known ? ASK_TEMPLATES[outcome] : ASK_TEMPLATES["possibly-pending"]
  return substitute(template, { message_id: quote(messageId), target: quote(target) })
}

/**
 * The reply column of schemas/message.outcome.json, verbatim: the two outcomes
 * this layer's reply path can produce. Any other outcome belongs to the MCP
 * surface's own route, which renders it from the generated table.
 */
const REPLY_TEMPLATES = {
  replied: "reply to {message_id} delivered",
  "not-sent": "reply to {message_id} was not sent; nothing is pending",
}

/** The shared reply sentence for an outcome the hook produced itself. */
export function renderReplyText(messageId, outcome) {
  const known = Object.prototype.hasOwnProperty.call(REPLY_TEMPLATES, outcome)
  const template = known ? REPLY_TEMPLATES[outcome] : REPLY_TEMPLATES["not-sent"]
  return substitute(template, { message_id: quote(messageId) })
}

/**
 * The tell column of schemas/message.outcome.json for the outcomes this hook
 * produces: a new tell never becomes `withdrawn`, so that row is omitted. A
 * send refusal the broker did not classify is rendered as possibly-pending,
 * the contract's conservative reading, so a message is never reported as
 * provably unsent without the broker saying so.
 */
const TELL_TEMPLATES = {
  sent: "message {message_id} delivered to {target}",
  "not-sent": "message {message_id} not sent to {target}; nothing is pending",
  "auth-rejected": "message {message_id} to {target} was rejected (not authorized); nothing is pending",
  "possibly-pending": 'message {message_id} to {target} may still be pending; if no reply arrives, withdraw it with avenor_message action="withdraw" message_id={message_id}',
}

/** The shared tell sentence for an outcome the hook produced itself. */
export function renderTellText(messageId, target, outcome) {
  const known = Object.prototype.hasOwnProperty.call(TELL_TEMPLATES, outcome)
  const template = known ? TELL_TEMPLATES[outcome] : TELL_TEMPLATES["possibly-pending"]
  return substitute(template, { message_id: quote(messageId), target: quote(target) })
}

/**
 * A refused /send body carries the outcome the broker documented for it. Only
 * a tell-renderable outcome is kept; anything else (an unenveloped transport
 * failure, an edge outcome a tell cannot have) reads as possibly-pending, so
 * the model never re-sends a message whose delivery was not proven absent.
 */
export function tellFailureOutcome(body) {
  const entry = body === null || typeof body !== "object" ? {} : body
  const declared = typeof entry.outcome === "string" ? entry.outcome : ""
  const tellOutcomes = ["auth-rejected", "not-sent", "possibly-pending"]
  return tellOutcomes.indexOf(declared) === -1 ? "possibly-pending" : declared
}

/**
 * Classify a failed /wait_reply from what the broker said, never from the
 * error's prose: the row's `outcome` field is authoritative, the 504 body's
 * `timeout: true` flag marks the bounded wait expiring, and the status is the
 * fallback when the body cannot be read at all. Only those two signals make an
 * ask timed-out, so an unrelated failure is never reported as one.
 */
export function askFailureOutcome(status, body) {
  const entry = body === null || typeof body !== "object" ? {} : body
  const declared = typeof entry.outcome === "string" ? entry.outcome : ""
  const terminal = declared === "timed-out" || declared === "lost" || declared === "edge-absent"
  if (terminal) return declared
  if (entry.timeout === true || status === 504) return "timed-out"
  return "possibly-pending"
}