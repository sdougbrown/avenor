import { describe, it, expect } from 'bun:test'
import { answerToolDefinition, ANSWER_TOOL_NAME } from './answer-tool.js'

describe('avenor_answer_permission', () => {
  it('declares the snake_case contract: run_id and option_id required', () => {
    const tool = answerToolDefinition({ answer: async () => ({ ok: true }) })
    expect(tool.name).toBe(ANSWER_TOOL_NAME)
    expect(tool.parameters.type).toBe('object')
    expect(tool.parameters.required).toEqual(['run_id', 'option_id'])
    expect(tool.parameters.properties).toHaveProperty('run_id')
    expect(tool.parameters.properties).toHaveProperty('option_id')
    expect(tool.parameters.properties).toHaveProperty('supervisor_id')
    expect(tool.parameters.properties).not.toHaveProperty('runId')
    expect(tool.parameters.properties).not.toHaveProperty('optionId')
    expect(tool.description).toContain('permission')
  })

  it('forwards snake_case ids to the answer dependency', async () => {
    const seen: Array<{
      runId: string
      optionId: string
      supervisorId?: string
      requestId?: string
      message?: string
    }> = []
    const tool = answerToolDefinition({
      answer: async (request) => {
        seen.push(request)
        return { ok: true }
      },
    })

    const result = await tool.execute({ run_id: 'run-1', option_id: 'allow_once' })
    expect(seen).toEqual([{ runId: 'run-1', optionId: 'allow_once' }])
    expect(result).toEqual({ ok: true })
    expect(tool.output.render({}, { ok: true })[0]).toMatchObject({ type: 'text' })
  })

  it('forwards supervisor_id to the answer dependency', async () => {
    const seen: Array<{ runId: string; optionId: string; supervisorId?: string }> = []
    const tool = answerToolDefinition({
      answer: async (request) => {
        seen.push(request)
        return { ok: true }
      },
    })

    await tool.execute({ run_id: 'run-1', option_id: 'deny', supervisor_id: 'av-1' })
    expect(seen).toEqual([{ runId: 'run-1', optionId: 'deny', supervisorId: 'av-1' }])
  })

  it('forwards an optional write-in message to the answer dependency', async () => {
    const seen: Array<{ runId: string; optionId: string; message?: string }> = []
    const tool = answerToolDefinition({
      answer: async (request) => {
        seen.push(request)
        return { ok: true }
      },
    })

    const result = await tool.execute({
      run_id: 'run-1',
      option_id: 'allow_once',
      message: 'use bash not rm',
    })
    expect(seen).toEqual([{ runId: 'run-1', optionId: 'allow_once', message: 'use bash not rm' }])
    expect(result).toEqual({ ok: true })
  })

  it('forwards an optional request_id to the answer dependency', async () => {
    const seen: Array<{ runId: string; optionId: string; requestId?: string }> = []
    const tool = answerToolDefinition({
      answer: async (request) => {
        seen.push(request)
        return { ok: true }
      },
    })

    await tool.execute({ run_id: 'run-1', option_id: 'allow_once', request_id: 'req-1' })
    expect(seen).toEqual([{ runId: 'run-1', optionId: 'allow_once', requestId: 'req-1' }])
  })

  it('rejects the old camelCase shape now that the contract is snake_case', async () => {
    const tool = answerToolDefinition({ answer: async () => ({ ok: true }) })
    await expect(tool.execute({ runId: 'run-1', optionId: 'allow_once' })).rejects.toThrow('run_id')
    await expect(tool.execute({ run_id: 'run-1', optionId: 'allow_once' })).rejects.toThrow('option_id')
  })

  it('rejects an empty-string supervisor_id like the control tools do', async () => {
    const tool = answerToolDefinition({ answer: async () => ({ ok: true }) })
    await expect(
      tool.execute({ run_id: 'run-1', option_id: 'deny', supervisor_id: '' }),
    ).rejects.toThrow('supervisor_id must be a non-empty string')
  })

  it('rejects a non-string message', async () => {
    const tool = answerToolDefinition({ answer: async () => ({ ok: true }) })
    await expect(tool.execute({ run_id: 'run-1', option_id: 'deny', message: 5 })).rejects.toThrow(
      'message',
    )
  })

  it('rejects a call without the ids it needs', async () => {
    const tool = answerToolDefinition({ answer: async () => ({ ok: true }) })
    await expect(tool.execute({ run_id: 'run-1' })).rejects.toThrow('option_id')
    await expect(tool.execute({ option_id: 'deny' })).rejects.toThrow('run_id')
    await expect(tool.execute(null)).rejects.toThrow('object')
  })
})
