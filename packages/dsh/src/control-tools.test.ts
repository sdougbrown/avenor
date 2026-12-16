import { describe, it, expect } from 'bun:test'
import {
  KILL_TOOL_NAME,
  PROMPT_TOOL_NAME,
  RESULT_TOOL_NAME,
  STATUS_TOOL_NAME,
  controlToolDefinitions,
  statusViews,
  type ControlTools,
} from './control-tools.js'
import { messageToolDefinition, peersToolDefinition } from './message-tools.js'
import { toolOutputSchema } from './answer-tool.js'
import { PROMPT_MODES, type StatusView } from '@dougbots/avenor-core'

function fakeControl() {
  const calls: Array<{ tool: string; args: unknown }> = []
  const control: ControlTools = {
    async status(request) {
      calls.push({ tool: 'status', args: request })
      return { runs: [], count: 0 }
    },
    async result(request) {
      calls.push({ tool: 'result', args: request })
      return { run_id: request.runId, status: 'done', ready: true, output: 'ok' }
    },
    async kill(request) {
      calls.push({ tool: 'kill', args: request })
      return { killed: true, run_id: request.runId }
    },
    async prompt(request) {
      calls.push({ tool: 'prompt', args: request })
      return { accepted: true, run_id: request.runId, runtime_id: 'rt-1', mode: request.mode ?? 'follow-up' }
    },
  }
  return { control, calls }
}

const byName = (name: string) => {
  const tool = controlToolDefinitions(fakeControl().control).find((entry) => entry.name === name)
  if (!tool) throw new Error(`missing tool ${name}`)
  return tool
}

describe('control tools', () => {
  it('publishes status, result, and kill with object output schemas', () => {
    const tools = controlToolDefinitions(fakeControl().control)
    expect(tools.map((tool) => tool.name)).toEqual([STATUS_TOOL_NAME, RESULT_TOOL_NAME, KILL_TOOL_NAME, PROMPT_TOOL_NAME])
    for (const tool of tools) {
      expect((tool.output.schema as { type?: string }).type).toBe('object')
    }
  })

  it('shares the one hoisted output schema with the message and peers tools', () => {
    const surface = messageToolDefinition(({}) as Parameters<typeof messageToolDefinition>[0])
    const peers = peersToolDefinition(({}) as Parameters<typeof peersToolDefinition>[0])
    for (const tool of [...controlToolDefinitions(fakeControl().control), surface, peers]) {
      expect(tool.output.schema).toBe(toolOutputSchema)
    }
  })

  it('publishes the snake_case contract: run_id and supervisor_id on every tool', () => {
    for (const name of [STATUS_TOOL_NAME, RESULT_TOOL_NAME, KILL_TOOL_NAME, PROMPT_TOOL_NAME]) {
      const properties = (byName(name).parameters as { properties: Record<string, unknown> }).properties
      expect(properties).toHaveProperty('run_id')
      expect(properties).toHaveProperty('supervisor_id')
      expect(properties).not.toHaveProperty('runId')
    }
  })

  it('lists every run when status has no run id', async () => {
    const { control, calls } = fakeControl()
    const tool = controlToolDefinitions(control).find((entry) => entry.name === STATUS_TOOL_NAME)!
    const result = await tool.execute({})
    expect(calls).toEqual([{ tool: 'status', args: {} }])
    expect(tool.output.render({}, result)[0]).toMatchObject({ type: 'text' })
  })

  it('drops undefined fields so the output stays lossless JSON', async () => {
    const control: ControlTools = {
      async status() {
        return { run_id: 'run-1', status: 'done', stop_reason: undefined, output: 'ok' }
      },
      async result() {
        return { run_id: 'run-1', ready: true, output: 'ok', diagnostic: undefined }
      },
      async kill() {
        return { killed: true }
      },
      async prompt() {
        return { accepted: true }
      },
    }
    const tools = controlToolDefinitions(control)
    const result = (await tools
      .find((tool) => tool.name === RESULT_TOOL_NAME)!
      .execute({ run_id: 'run-1' })) as Record<string, unknown>
    expect('diagnostic' in result).toBe(false)
    expect(() => JSON.stringify(result)).not.toThrow()
  })

  it('pins the status view enum to core\'s StatusView union', () => {
    // Assignability fails to compile if a view value drifts from core's union.
    const pinned: readonly StatusView[] = statusViews
    const tool = byName(STATUS_TOOL_NAME)
    const parameters = tool.parameters as unknown as { properties: { view: { enum: string[] } } }
    expect(parameters.properties.view.enum).toEqual([...statusViews])
    expect(pinned.length).toBeGreaterThan(0)
  })

  it('passes every core status view through to the control call', async () => {
    const { control, calls } = fakeControl()
    const tool = controlToolDefinitions(control).find((entry) => entry.name === STATUS_TOOL_NAME)!
    for (const view of statusViews) {
      await tool.execute({ run_id: 'run-1', view })
    }
    expect(calls).toEqual(statusViews.map((view) => ({ tool: 'status', args: { runId: 'run-1', view } })))
  })

  it('rejects an unknown status view', async () => {
    const tool = byName(STATUS_TOOL_NAME)
    await expect(tool.execute({ view: 'verbose' })).rejects.toThrow('view must be lifecycle or full')
  })

  it('pins the prompt mode enum to core and normalizes empty mode', async () => {
    const { control, calls } = fakeControl()
    const tool = controlToolDefinitions(control).find((entry) => entry.name === PROMPT_TOOL_NAME)!
    const parameters = tool.parameters as unknown as { properties: { mode: { enum: string[] } } }
    expect(parameters.properties.mode.enum).toEqual([...PROMPT_MODES])
    await tool.execute({ run_id: 'run-1', prompt: 'continue', mode: '' })
    expect(calls).toEqual([{
      tool: 'prompt',
      args: { runId: 'run-1', prompt: 'continue', mode: 'follow-up' },
    }])
    await expect(tool.execute({ run_id: 'run-1', prompt: 'continue', mode: 'bogus' }))
      .rejects.toThrow('invalid prompt mode')
  })

  it('reads a finished run without waiting by default', async () => {
    const { control, calls } = fakeControl()
    const tool = controlToolDefinitions(control).find((entry) => entry.name === RESULT_TOOL_NAME)!
    await tool.execute({ run_id: 'run-1' })
    expect(calls).toEqual([{ tool: 'result', args: { runId: 'run-1', wait: false } }])
  })

  it('defaults a waiting result to the bounded timeout', async () => {
    const { control, calls } = fakeControl()
    const tool = controlToolDefinitions(control).find((entry) => entry.name === RESULT_TOOL_NAME)!
    await tool.execute({ run_id: 'run-1', wait: true })
    expect(calls).toEqual([{ tool: 'result', args: { runId: 'run-1', wait: true, timeout: '120s' } }])
  })

  it('gives a non-waiting result no timeout', async () => {
    const { control, calls } = fakeControl()
    const tool = controlToolDefinitions(control).find((entry) => entry.name === RESULT_TOOL_NAME)!
    await tool.execute({ run_id: 'run-1', wait: false })
    expect(calls).toEqual([{ tool: 'result', args: { runId: 'run-1', wait: false } }])
  })

  it('honours an explicit wait and timeout', async () => {
    const { control, calls } = fakeControl()
    const tool = controlToolDefinitions(control).find((entry) => entry.name === RESULT_TOOL_NAME)!
    await tool.execute({ run_id: 'run-1', wait: true, timeout: '90s' })
    expect(calls).toEqual([{ tool: 'result', args: { runId: 'run-1', wait: true, timeout: '90s' } }])
  })

  it('requires a run id to kill, and forwards it', async () => {
    const { control, calls } = fakeControl()
    const tool = controlToolDefinitions(control).find((entry) => entry.name === KILL_TOOL_NAME)!
    await expect(tool.execute({})).rejects.toThrow('run_id is required')
    await tool.execute({ run_id: 'run-1' })
    expect(calls).toEqual([{ tool: 'kill', args: { runId: 'run-1' } }])
  })

  it('exposes supervisorId on the typed request interfaces so mocks can read it without a cast', async () => {
    const calls: Array<{ tool: string; supervisorId: string | undefined }> = []
    const typedControl: ControlTools = {
      async status(request) {
        calls.push({ tool: 'status', supervisorId: request.supervisorId })
        return { runs: [], count: 0 }
      },
      async result(request) {
        calls.push({ tool: 'result', supervisorId: request.supervisorId })
        return { run_id: request.runId, status: 'done', ready: true, output: 'ok' }
      },
      async kill(request) {
        calls.push({ tool: 'kill', supervisorId: request.supervisorId })
        return { killed: true, run_id: request.runId }
      },
      async prompt(request) {
        calls.push({ tool: 'prompt', supervisorId: request.supervisorId })
        return { accepted: true, run_id: request.runId, runtime_id: 'rt-1', mode: request.mode ?? 'follow-up' }
      },
    }
    const tools = controlToolDefinitions(typedControl)
    await tools.find((tool) => tool.name === STATUS_TOOL_NAME)!.execute({ run_id: 'run-1', supervisor_id: '/tmp/sock-a' })
    await tools.find((tool) => tool.name === RESULT_TOOL_NAME)!.execute({ run_id: 'run-1', supervisor_id: '/tmp/sock-b' })
    await tools.find((tool) => tool.name === KILL_TOOL_NAME)!.execute({ run_id: 'run-1', supervisor_id: '/tmp/sock-c' })
    await tools.find((tool) => tool.name === PROMPT_TOOL_NAME)!.execute({ run_id: 'run-1', prompt: 'continue', mode: 'steer', supervisor_id: '/tmp/sock-d' })
    expect(calls).toEqual([
      { tool: 'status', supervisorId: '/tmp/sock-a' },
      { tool: 'result', supervisorId: '/tmp/sock-b' },
      { tool: 'kill', supervisorId: '/tmp/sock-c' },
      { tool: 'prompt', supervisorId: '/tmp/sock-d' },
    ])
  })

  it('forwards supervisor_id to the core control call on every verb', async () => {
    const { control, calls } = fakeControl()
    const tools = controlToolDefinitions(control)
    await tools.find((tool) => tool.name === STATUS_TOOL_NAME)!.execute({ run_id: 'run-1', view: 'lifecycle', supervisor_id: '/tmp/sock' })
    await tools.find((tool) => tool.name === RESULT_TOOL_NAME)!.execute({ run_id: 'run-1', supervisor_id: '/tmp/sock' })
    await tools.find((tool) => tool.name === KILL_TOOL_NAME)!.execute({ run_id: 'run-1', supervisor_id: '/tmp/sock' })
    await tools.find((tool) => tool.name === PROMPT_TOOL_NAME)!.execute({ run_id: 'run-1', prompt: 'continue', mode: 'interrupt', supervisor_id: '/tmp/sock' })
    expect(calls).toEqual([
      { tool: 'status', args: { runId: 'run-1', view: 'lifecycle', supervisorId: '/tmp/sock' } },
      { tool: 'result', args: { runId: 'run-1', wait: false, supervisorId: '/tmp/sock' } },
      { tool: 'kill', args: { runId: 'run-1', supervisorId: '/tmp/sock' } },
      { tool: 'prompt', args: { runId: 'run-1', prompt: 'continue', mode: 'interrupt', supervisorId: '/tmp/sock' } },
    ])
  })
})
