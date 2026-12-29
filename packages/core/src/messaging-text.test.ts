import { describe, expect, it } from 'bun:test'

import stopReasons from '../../../internal/events/testdata/stop_reasons.json'
import {
  MAX_FINAL_OUTPUT_RUNES,
  boundFinalOutput,
  extractTurnText,
  normalizeTurnStopReason,
} from './messaging-text.js'
import { substitute } from './text.js'

describe('substitute', () => {
  it('fills known facts and leaves an unknown placeholder intact', () => {
    expect(substitute('{a} and {b}', { a: 'one' })).toBe('one and {b}')
    expect(substitute('{a}', {})).toBe('{a}')
    expect(substitute(undefined)).toBe('')
  })
})

describe('extractTurnText', () => {
  it('reads the last assistant message text and its camelCase stop reason', () => {
    expect(extractTurnText([
      { role: 'user', content: 'hi' },
      { role: 'assistant', content: [{ type: 'text', text: 'the answer' }], stopReason: 'stop' },
    ])).toEqual({ text: 'the answer', stopReason: 'stop' })
  })

  it('accepts the snake_case stop reason and every text shape pi emits', () => {
    expect(extractTurnText([{ content: 'plain', stop_reason: 'length' }])).toEqual({
      text: 'plain',
      stopReason: 'length',
    })
    expect(extractTurnText([{ message: { content: [{ text: 'nested' }] } }]).text).toBe('nested')
  })

  it('reports no text for a turn that produced none', () => {
    expect(extractTurnText([{ role: 'assistant', content: [], stopReason: 'error' }])).toEqual({
      text: '',
      stopReason: 'error',
    })
    expect(extractTurnText([])).toEqual({ text: '', stopReason: '' })
  })
})

describe('normalizeTurnStopReason', () => {
  it('maps exactly the pi turn endings Go normalises', () => {
    for (const [raw, canonical] of Object.entries(stopReasons)) {
      expect(normalizeTurnStopReason(raw)).toBe(canonical)
    }
  })

  it('passes through every spelling Go passes through, so host and child agree', () => {
    // events.NormalizeStopReason leaves these alone
    // (TestTranslateAgentEndMapsPiStopReasons pins the same words), so a Pi
    // host that rewrote them would disagree with the same turn seen as a child.
    for (const raw of ['end-turn', 'tool-calls', 'tool_calls', 'toolUse', 'end_turn']) {
      expect(normalizeTurnStopReason(raw)).toBe(raw)
    }
  })
})

describe('boundFinalOutput', () => {
  it('keeps a short turn and bounds a long one at the recorder limit', () => {
    expect(boundFinalOutput('hello')).toBe('hello')
    const long = 'é'.repeat(MAX_FINAL_OUTPUT_RUNES + 10)
    const bounded = boundFinalOutput(long)
    expect(Array.from(bounded)).toHaveLength(MAX_FINAL_OUTPUT_RUNES)
    expect(bounded).toBe('é'.repeat(MAX_FINAL_OUTPUT_RUNES))
  })
})

describe('shared bounds', () => {
  it('pins the final output rune bound', () => {
    // internal/events.MaxFinalOutputRunes carries the same literal; the two
    // must change together.
    expect(MAX_FINAL_OUTPUT_RUNES).toBe(4096)
  })
})
