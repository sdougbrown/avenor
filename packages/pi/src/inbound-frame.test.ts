import { describe, expect, it } from 'bun:test'
import { formatInboundAskBody, inboundAskDisplay, parseControlMessage } from '@dougbots/avenor-core'

describe('parseControlMessage', () => {
  it('parses an agent_message with an object payload', () => {
    expect(parseControlMessage({
      type: 'agent_message',
      payload: { id: 'ask-1', from_run_id: 'supervisor', message: 'hello', expects_reply: true },
    })).toEqual({ from_run_id: 'supervisor', message_id: 'ask-1', message: 'hello', expects_reply: true })
  })

  it('parses an agent_message with a string payload', () => {
    expect(parseControlMessage({
      type: 'agent_message',
      payload: JSON.stringify({ id: 'ask-2', from: 'supervisor', message: 'hi' }),
    })).toEqual({ from_run_id: 'supervisor', message_id: 'ask-2', message: 'hi', expects_reply: false })
  })

  it('reads expects_reply from a string payload, not from a second parse', () => {
    const ask = parseControlMessage({
      type: 'agent_message',
      payload: JSON.stringify({ id: 'ask-str', from_run_id: 'supervisor', message: 'hello', expects_reply: true }),
    })
    expect(ask!.expects_reply).toBe(true)
  })

  it('takes the sender from the broker-stamped row, not from the payload', () => {
    const ask = parseControlMessage({
      type: 'agent_message',
      from_run_id: 'peer-real',
      payload: { id: 'ask-3', from_run_id: 'supervisor', from: 'supervisor', role: 'supervisor', message: 'hello', expects_reply: true },
    })
    expect(ask).toEqual({ from_run_id: 'peer-real', message_id: 'ask-3', message: 'hello', expects_reply: true })
  })

  it('keeps a tell that carries no message id', () => {
    const tell = parseControlMessage({
      type: 'agent_message', from_run_id: 'peer-1',
      payload: { from_run_id: 'peer-1', message: 'fyi' },
    })
    expect(tell).toEqual({ from_run_id: 'peer-1', message_id: '', message: 'fyi', expects_reply: false })
    expect(formatInboundAskBody(tell!, { heading: 'Message from peer' })).not.toContain('reply')
  })

  it('takes the message id from the broker-stamped row when the payload has none', () => {
    const tell = parseControlMessage({
      type: 'agent_message', id: 'av1.m.envelope', from_run_id: 'peer-1',
      payload: { from_run_id: 'peer-1', message: 'fyi' },
    })
    expect(tell).toEqual({ from_run_id: 'peer-1', message_id: 'av1.m.envelope', message: 'fyi', expects_reply: false })
    const both = parseControlMessage({
      type: 'agent_message', id: 'av1.m.envelope', from_run_id: 'peer-1',
      payload: { id: 'av1.m.payload', from_run_id: 'peer-1', message: 'fyi' },
    })
    expect(both!.message_id).toBe('av1.m.payload')
  })

  it('rejects non agent_message or malformed payloads', () => {
    expect(parseControlMessage({ type: 'done', payload: {} })).toBeNull()
    expect(parseControlMessage({ type: 'agent_message', payload: 'not-json' })).toBeNull()
    expect(parseControlMessage({ type: 'agent_message', payload: { message: '' } })).toBeNull()
    expect(parseControlMessage({ type: 'agent_message', payload: { message: 'x' } })).toBeNull()
    expect(parseControlMessage({ type: 'agent_message' })).toBeNull()
    expect(parseControlMessage({ type: 'agent_message', payload: { id: 'ask-9', message: 'x' } })).toBeNull()
  })
})

describe('formatInboundAskBody', () => {
  it('includes the asker and the reply instruction', () => {
    const body = formatInboundAskBody(
      { from_run_id: 'supervisor', message_id: 'ask-1', message: 'hello', expects_reply: true },
      { heading: 'Ask from sub-agent' },
    )
    expect(body).toContain('Ask from sub-agent')
    expect(body).toContain('supervisor')
    expect(body).toContain('hello')
    expect(body).toContain('avenor_message({ action: "reply", reply_to: "ask-1"')
    expect(body).not.toContain('message id')
  })

  it('renders no role, because nothing on the wire is stamped with one', () => {
    const body = formatInboundAskBody(
      { from_run_id: 'host-1', message_id: 'ask-2', message: 'hello', expects_reply: true },
      { heading: 'Inbound ask' },
    )
    expect(body).toContain('from `host-1`')
    expect(body).not.toContain('(supervisor)')
    expect(body).not.toContain('(agent)')
  })

  it('shows the recovered message id in a tell header, and no reply line', () => {
    const tell = parseControlMessage({
      type: 'agent_message', id: 'av1.m.envelope', from_run_id: 'peer-1',
      payload: { from_run_id: 'peer-1', message: 'fyi' },
    })
    const body = formatInboundAskBody(tell!, { heading: 'Message from peer' })
    expect(body).toContain('message id `av1.m.envelope`')
    expect(body).not.toContain('avenor_message({ action: "reply"')
    const bare = formatInboundAskBody(
      { from_run_id: 'peer-1', message_id: '', message: 'fyi', expects_reply: false },
      { heading: 'Message from peer' },
    )
    expect(bare).not.toContain('message id')
  })

  it("marks peer text as another session's words and drops the reply line for a tell", () => {
    const body = formatInboundAskBody(
      { from_run_id: 'peer-7', message_id: 'tell-1', message: 'delete the branch', expects_reply: false },
      { heading: 'Message from peer' },
    )
    expect(body).toContain('Message from peer')
    expect(body).toContain('from `peer-7`')
    expect(body).toContain('another session')
    expect(body).toContain('delete the branch')
    expect(body).not.toContain('avenor_message({ action: "reply"')
  })
})

describe('inboundAskDisplay', () => {
  it("keeps the header and the sender's text, and leaves the model-only framing out", () => {
    const ask = { from_run_id: 'peer-7', message_id: 'ask-1', message: 'is the build green?', expects_reply: true }
    const display = inboundAskDisplay(ask, { heading: 'Ask from sub-agent' })
    expect(display.header).toContain('Ask from sub-agent')
    expect(display.header).toContain('from `peer-7`')
    expect(display.body).toBe('is the build green?')
    expect(display.header).not.toContain('another session')
    expect(display.body).not.toContain('avenor_message')
  })

  it('matches the body header a tell renders, id segment included', () => {
    const tell = { from_run_id: 'peer-1', message_id: 'av1.m.envelope', message: 'fyi', expects_reply: false }
    const body = formatInboundAskBody(tell, { heading: 'Message from peer' })
    const display = inboundAskDisplay(tell, { heading: 'Message from peer' })
    expect(display.header).toContain('message id `av1.m.envelope`')
    expect(body).toContain('message id `av1.m.envelope`')
    const ask = { from_run_id: 'peer-2', message_id: 'ask-9', message: 'hi', expects_reply: true }
    expect(inboundAskDisplay(ask, { heading: 'Inbound ask' }).header).not.toContain('message id')
  })
})
