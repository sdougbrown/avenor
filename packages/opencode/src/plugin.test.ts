import { afterEach, describe, expect, it, mock } from 'bun:test'
import { tool } from '@opencode-ai/plugin'

import { ToolError, renderPeerList } from '@dougbots/avenor-core'
import { renderLast } from '../../core/src/messaging-text.js'
import conformance from '../../../schemas/message_route.conformance.json'
import workflowConformance from '../../../schemas/workflow_route.conformance.json'
import resultFixture from '../../../schemas/message_route.result.json'
import groupFlat from '../../../schemas/group.input.flat.json'
import groupContract from '../../../schemas/group.input.json'
import type { BridgeRunSnapshot, RunSnapshotView } from '@dougbots/avenor-core'
import {
  AvenorPlugin,
  buildWaitingText,
  createAvenorCore,
  createAvenorPlugin,
  hostIdentityMetadata,
  terminalStatus,
} from './plugin.js'
import { buildSnapshotMetadata } from './core.js'
import { createV2EventHandler, v2Host } from './v2.js'
import { emptyBridgeSnapshot, fakeBridge } from './fake-bridge.js'

type ToolArgs = Record<string, unknown>
type ToolOutput = Record<string, unknown>

type PromptArgs = {
  path: { id: string }
  body: { parts: Array<{ type: string; text: string }> }
}

function makeClient(promptAsync = mock(async (_args: PromptArgs) => {})) {
  return {
    session: {
      promptAsync,
      get: async () => ({ data: undefined }),
      message: async () => ({ data: undefined }),
    },
  }
}

function makeCtx(client = makeClient()) {
  return {
    client,
    project: {},
    directory: '/tmp/test',
    worktree: '/tmp/test',
    serverUrl: new URL('http://localhost:4096'),
    $: {} as any,
    experimental_workspace: { register: () => {} },
  }
}

function snapshotView(overrides: Record<string, any> = {}): RunSnapshotView {
  const base = emptyBridgeSnapshot(overrides.run_id ?? 'run-1', {
    runtime_id: 'rt-1',
    session_id: 'child-session',
    run_id: overrides.run_id ?? 'run-1',
    run_label: 'test run',
    ...(overrides.identity ?? {}),
  })
  return {
    ...base,
    ...overrides,
    identity: { ...base.identity, ...(overrides.identity ?? {}) },
  } as unknown as RunSnapshotView
}

function bridgeSnapshot(overrides: Record<string, any> = {}): BridgeRunSnapshot {
  const base = emptyBridgeSnapshot(overrides.run_id ?? 'run-1', {
    runtime_id: 'rt-1',
    session_id: 'child-session',
    run_id: overrides.run_id ?? 'run-1',
    run_label: 'test run',
    ...(overrides.identity ?? {}),
  })
  return {
    ...base,
    ...overrides,
    identity: { ...base.identity, ...(overrides.identity ?? {}) },
  }
}

function busEvent(hooks: any, event: Record<string, unknown>) {
  return hooks.event?.({ event })
}

function toolContext(sessionID: string, overrides: Record<string, unknown> = {}) {
  return {
    sessionID,
    messageID: 'm-1',
    agent: 'build',
    directory: '/tmp/test',
    worktree: '/tmp/test',
    abort: new AbortController().signal,
    metadata: () => {},
    ask: async () => {},
    ...overrides,
  }
}

async function flush(): Promise<void> {
  await new Promise(resolve => setTimeout(resolve, 0))
}

function scaleMs(base: number): number {
  return process.env.CI ? base * 5 : base
}

async function waitFor(predicate: () => boolean, what: string): Promise<void> {
  const deadline = Date.now() + scaleMs(2_000)
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`)
    await flush()
  }
}

function promptText(call: any): string {
  return (call as PromptArgs).body.parts[0]?.text ?? ''
}

/** A workspace and core wired to a fake bridge. */
function setup(options: { retainPanelHistory?: boolean; promptAsync?: (args: PromptArgs) => Promise<void>; getMessage?: any; getSessionTitle?: any } = {}) {
  const fake = fakeBridge()
  const promptHandler = options.promptAsync ?? (async (_args: PromptArgs) => {})
  const promptAsync = mock((args: PromptArgs) => promptHandler(args))
  const core = createAvenorCore({
    promptAsync: (sessionId, text) => promptAsync({
      path: { id: sessionId },
      body: { parts: [{ type: 'text', text }] },
    }),
    getMessage: options.getMessage ?? (async () => undefined),
    getSessionTitle: options.getSessionTitle,
  }, {
    bridge: fake.bridge,
    ...(options.retainPanelHistory !== undefined ? { retainPanelHistory: options.retainPanelHistory } : {}),
  })
  return { fake, core, promptAsync }
}

async function pluginWith(options: { promptAsync?: (args: PromptArgs) => Promise<void> } = {}) {
  const fake = fakeBridge()
  const promptAsync = mock(options.promptAsync ?? (async (_args: PromptArgs) => {}))
  const hooks = await createAvenorPlugin(
    makeCtx(makeClient(promptAsync)) as any,
    { bridge: fake.bridge },
  )
  return { fake, hooks, promptAsync }
}

afterEach(() => {
  // Tests dispose their cores explicitly; fake bridges keep no timers.
})

function toolArgs(hooks: Awaited<ReturnType<typeof AvenorPlugin>>, name: string): Record<string, any> {
  return (hooks.tool as Record<string, any>)[name].args
}

function enumValues(schema: any): string[] {
  const values = schema?.options ?? schema?.unwrap?.()?.options ?? []
  return [...values].sort()
}

const workflowContractFixture = workflowConformance as unknown as {
  applicability: Record<string, { permitted: string[]; types: Record<string, string> }>
}
const contractFixture = conformance as unknown as {
  applicability: Record<string, { permitted: string[]; types: Record<string, string> }>
  peers_applicability: Record<string, { permitted: string[]; types: Record<string, string> }>
}

function fieldSet(table: Record<string, { permitted: string[] }>): string[] {
  const names = new Set<string>()
  for (const entry of Object.values(table)) {
    for (const name of entry.permitted) names.add(name)
  }
  return [...names].sort()
}

function contractTypes(table: Record<string, { types: Record<string, string> }>): Record<string, string> {
  const types: Record<string, string> = {}
  for (const entry of Object.values(table)) {
    for (const [name, type] of Object.entries(entry.types)) {
      if (types[name] !== undefined && types[name] !== type) throw new Error(`contract declares ${name} as both ${types[name]} and ${type}`)
      types[name] = type
    }
  }
  return types
}

function declaredType(schema: unknown): string | null {
  const json = tool.schema.toJSONSchema(schema as any) as { type?: unknown }
  return typeof json.type === 'string' ? json.type : null
}

function typeMismatches(
  toolName: string,
  args: Record<string, unknown>,
  table: Record<string, { types: Record<string, string> }>,
): string[] {
  const mismatched: string[] = []
  for (const [name, want] of Object.entries(contractTypes(table))) {
    const declared = declaredType(args[name])
    if (declared !== null && declared !== want) mismatched.push(`${toolName}.${name}: ${declared}, contract ${want}`)
  }
  return mismatched
}

describe('OpenCode plugin core', () => {
  it('registers the hooks and tools and formats channel messages', async () => {
    const { fake, hooks } = await pluginWith()
    expect(typeof hooks.event).toBe('function')
    expect(typeof hooks['permission.ask']).toBe('function')
    expect(typeof hooks['chat.message']).toBe('function')
    expect(typeof hooks['experimental.text.complete']).toBe('function')
    expect(Object.keys(hooks.tool ?? {}).sort()).toEqual([
      'avenor_answer_permission', 'avenor_events', 'avenor_group', 'avenor_inspect', 'avenor_kill',
      'avenor_message', 'avenor_peers', 'avenor_prompt', 'avenor_result', 'avenor_shutdown',
      'avenor_spawn', 'avenor_status', 'avenor_workflow',
    ])
    expect(fake.state.toolCalls).toEqual([])

    const message = {
      parts: [{ type: 'text', text: '<channel source="agent-reviewer" from_run_id="abc12345" from_role="reviewer">Looks good</channel>' }],
    }
    await hooks['chat.message']?.(message as any, {} as any)
    expect(message.parts[0]?.text).toContain('📨 reviewer (abc12345)')

    const output = { text: '<channel source="agent-reviewer" from_run_id="abc12345" from_role="reviewer">Looks good</channel>' }
    await hooks['experimental.text.complete']?.({ sessionID: 'session-1', messageID: 'm', partID: 'p' }, output)
    expect(output.text).toContain('📨 reviewer (abc12345)')
  })

  it('forwards lifecycle and result arguments to the bridge and renders structured results', async () => {
    const { fake, hooks } = await pluginWith()
    const context = toolContext('orchestrator-session')

    await (hooks.tool as any).avenor_status.execute(
      { run_id: 'run-1', view: 'lifecycle', supervisor_id: '/tmp/avenor.sock' },
      context,
    )
    expect(fake.state.toolCalls[0]).toMatchObject({
      tool: 'status',
      args: { run_id: 'run-1', view: 'lifecycle', supervisor_id: '/tmp/avenor.sock' },
    })

    const result = await (hooks.tool as any).avenor_result.execute(
      { run_id: 'run-1', timeout: '5m', supervisor_id: '/tmp/avenor.sock' },
      context,
    )
    expect(result).toEqual(expect.objectContaining({
      title: 'test run — done',
      output: expect.stringContaining('Final output:\nfinal answer'),
      metadata: expect.objectContaining({ output: 'final answer' }),
    }))
    expect(fake.state.toolCalls[1]).toMatchObject({
      tool: 'result',
      args: { run_id: 'run-1', supervisor_id: '/tmp/avenor.sock', wait: undefined, timeout: '5m' },
    })
    expect(fake.state.toolCalls[1]?.options?.signal).toBe(context.abort)
  })

  it('routes every remaining control tool through BridgeClient', async () => {
    const { fake, hooks } = await pluginWith()
    const context = toolContext('session-1')

    fake.setTool('answer_permission', { text: '', is_error: false, structured: { ok: true } })
    const answer = await (hooks.tool as any).avenor_answer_permission.execute(
      { run_id: 'run-1', option_id: 'allow_once', request_id: 'req-1', supervisor_id: 'sup-a' },
      context,
    )
    expect(answer.title).toBe('run-1 — permission answered')
    expect(fake.state.toolCalls.at(-1)).toMatchObject({
      tool: 'answer_permission',
      args: { run_id: 'run-1', option_id: 'allow_once', request_id: 'req-1', supervisor_id: 'sup-a' },
    })

    fake.setTool('kill', { text: '', is_error: false, structured: { killed: true, run_id: 'run-1', runtime_id: 'rt-1' } })
    const killed = await (hooks.tool as any).avenor_kill.execute({ run_id: 'run-1', supervisor_id: 'sup-a' }, context)
    expect(killed).toEqual(expect.objectContaining({
      title: 'Avenor — kill run',
      output: expect.stringContaining('Run: run-1 (runtime rt-1)'),
      metadata: { killed: true, run_id: 'run-1', runtime_id: 'rt-1', supervisor_id: 'sup-a' },
    }))

    const prompted = await (hooks.tool as any).avenor_prompt.execute(
      { run_id: 'run-1', prompt: 'next', mode: 'steer', supervisor_id: 'sup-a' },
      context,
    )
    expect(prompted.title).toBe('run-1 — prompt sent (steer)')
    expect(fake.state.toolCalls.at(-1)).toMatchObject({
      tool: 'prompt',
      args: { run_id: 'run-1', prompt: 'next', mode: 'steer', supervisor_id: 'sup-a' },
    })

    fake.setTool('events', { text: '', is_error: false, structured: { events: [{ event: 'agent.message_chunk', seq: 1, delta: 'hello' }] } })
    const events = await (hooks.tool as any).avenor_events.execute({ run_id: 'run-1', types: ['agent.message_chunk'], limit: 5 }, context)
    expect(events.output).toContain('hello')

    const inspect = await (hooks.tool as any).avenor_inspect.execute(
      { run_id: 'run-42', limit: 10, after_seq: 3, supervisor_id: '/tmp/avenor.sock' },
      context,
    )
    expect(inspect).toEqual(expect.objectContaining({
      title: 'test run — done',
      output: expect.stringContaining('Inspect: test run — done'),
      metadata: expect.objectContaining({ run_id: 'run-42', final_output: expect.any(String) }),
    }))
    expect(fake.state.toolCalls.at(-1)).toMatchObject({
      tool: 'inspect',
      args: { run_id: 'run-42', limit: 10, after_seq: 3, supervisor_id: '/tmp/avenor.sock' },
    })

    const shutdown = await (hooks.tool as any).avenor_shutdown.execute({ supervisor_id: '/tmp/avenor.sock' }, context)
    expect(shutdown.title).toBe('Avenor — shut down')
    expect(fake.state.toolCalls.at(-1)).toMatchObject({
      tool: 'shutdown',
      args: { supervisor_id: '/tmp/avenor.sock', force: undefined },
    })
  })

  it('throws the shared typed ToolError when a bridge tool call reports is_error', async () => {
    const { fake, hooks } = await pluginWith()
    fake.setTool('message', {
      text: 'no run matches "ghost"',
      is_error: true,
      error_code: 'unknown_target',
      structured: { code: 'unknown_target', text: 'no run matches "ghost"' },
    })
    const error = await (hooks.tool as any).avenor_message
      .execute({ action: 'tell', target: 'ghost', message: 'hi' }, toolContext('session-1'))
      .catch((thrown: unknown) => thrown)
    expect(error).toBeInstanceOf(ToolError)
    expect((error as ToolError).code).toBe('unknown_target')
  })

  it('forwards selectors to spawn and refuses roster/direct mixtures locally', async () => {
    const { fake, hooks } = await pluginWith()
    const context = toolContext('orchestrator-session')

    await (hooks.tool as any).avenor_spawn.execute({ model: 'provider/model', backend: 'agy', wait: false }, context)
    const first = fake.state.toolCalls.find(call => call.tool === 'spawn')!
    expect(first.args).toMatchObject({
      model: 'provider/model',
      backend: 'agy',
      dir: '/tmp/test',
      messaging: true,
    })
    expect(first.args).not.toHaveProperty('agent')
    expect(first.args).not.toHaveProperty('wait')
    expect(first.options?.sessionId).toBe('orchestrator-session')

    fake.state.toolCalls.length = 0
    await (hooks.tool as any).avenor_spawn.execute({
      roster_file: '/repo/roster.json', roster_entry: 'planner', wait: false,
    }, context)
    const second = fake.state.toolCalls.find(call => call.tool === 'spawn')!
    expect(second.args).toMatchObject({
      roster_file: '/repo/roster.json',
      roster_entry: 'planner',
    })
    expect(second.args).not.toHaveProperty('backend')

    await expect((hooks.tool as any).avenor_spawn.execute({
      roster_file: '/repo/roster.json', roster_entry: 'planner', backend: 'agy', wait: false,
    }, context)).rejects.toThrow('backend is a direct identity field, disabled in roster mode')
    expect(fake.state.toolCalls.filter(call => call.tool === 'spawn')).toHaveLength(1)
  })

  it('reports parent warnings when the binding fails and still dispatches without blocking', async () => {
    const { fake, hooks } = await pluginWith()
    fake.setBind(async () => { throw new Error('broker down') })
    const result = await (hooks.tool as any).avenor_spawn.execute(
      { agent: 'jockey' },
      toolContext('orchestrator-session'),
    )
    const output = String((result as ToolOutput).output)
    expect(output).toContain('Dispatched "test run"')
    expect(output).toContain('Lifecycle pushes are unavailable for this run')
    expect(output).toContain('broker down')
    expect((result as ToolOutput).metadata).toMatchObject({ parent_warning: expect.any(String) })
    const spawn = fake.state.toolCalls.find(call => call.tool === 'spawn')!
    expect(spawn.args).not.toHaveProperty('messaging')
    expect(spawn.options?.sessionId).toBeUndefined()
  })

  it('surfaces a parent_warning returned by the bridge spawn result', async () => {
    const { fake, hooks, promptAsync } = await pluginWith()
    fake.setTool('spawn', {
      text: '',
      is_error: false,
      structured: {
        parent_route: false,
        run_id: 'run-1', runtime_id: 'rt-1', label: 'test run', supervisor_id: '/tmp/avenor-other.sock',
        parent_warning: 'lifecycle pushes are disabled for this run',
      },
    })
    const result = await (hooks.tool as any).avenor_spawn.execute(
      { agent: 'jockey', supervisor_id: '/tmp/avenor-other.sock' },
      toolContext('orchestrator-session'),
    )
    const output = String((result as ToolOutput).output)
    expect(output).toContain('Dispatched "test run"')
    expect(output).toContain('lifecycle pushes are disabled')
    expect((result as ToolOutput).metadata).toMatchObject({ parent_warning: 'lifecycle pushes are disabled for this run' })
    await waitFor(() => fake.state.watchCalls.length === 1, 'fallback watch')
    await flush()
    fake.snapshot({ snapshot: bridgeSnapshot({ latest_seq: 3, phase: 'done', ended: true, stop_reason: 'end_turn', final_output: 'fallback answer' }) })
    await waitFor(() => promptAsync.mock.calls.length === 1, 'fallback completion')
    expect(promptText(promptAsync.mock.calls[0]?.[0])).toContain('final answer')
  })

  it('uses the bridge watch snapshot for blocking metadata and final output without reading events', async () => {
    const { fake, hooks } = await pluginWith()
    const live = bridgeSnapshot({ latest_seq: 4, phase: 'running' })
    live.transcript = [
      { kind: 'tool', event: 'tool.call_update', source_event: 'avenor.tool.start', title: 'bash', status: 'running', text: 'echo hi', seq: 4 },
    ]
    live.live_tools = [{
      key: 'tool-1', id: 'tool-1', title: 'bash', status: 'running', preview: 'echo hi', live: true,
    }]
    live.assistant_text = 'Hello'
    const final = bridgeSnapshot({
      latest_seq: 5,
      phase: 'done',
      ended: true,
      stop_reason: 'end_turn',
      final_output: 'Hello world',
      assistant_text: 'Hello world',
    })
    final.transcript = [
      { kind: 'assistant', event: 'agent.message_chunk', source_event: 'agent.message_chunk', text: 'Hello world', seq: 5 },
    ]
    fake.setWatch(async () => ({ watch_id: 'watch-run-1', snapshot: live }))
    fake.setTool('inspect', {
      text: '', is_error: false,
      structured: {
        run_id: 'run-1', label: 'test run',
        status: { run_id: 'run-1', label: 'test run', status: 'done', runtime_id: 'rt-1', session_id: 'child-session', latest_seq: 5, final_output: 'Hello world' },
        snapshot: final,
        transcript: final.transcript,
        tools: [], live_tools: [], permissions: [],
        final_output: 'Hello world',
      },
    })

    const metadata = mock(() => {})
    const pending = (hooks.tool as any).avenor_spawn.execute(
      { agent: 'jockey', wait: true },
      toolContext('orchestrator-session', { metadata }),
    )
    await waitFor(() => fake.state.watchCalls.length === 1, 'the run watch to start')
    const result = await (async () => {
      fake.snapshot({ watchId: 'watch-run-1', runId: 'run-1', snapshot: final })
      return pending
    })()

    expect(metadata).toHaveBeenCalledWith(expect.objectContaining({
      metadata: expect.objectContaining({ live_tool: expect.stringContaining('bash') }),
    }))
    expect(result.output).toContain('Final output:')
    expect(result.output).toContain('Hello world')
    expect(result.metadata).toEqual(expect.objectContaining({
      run_id: 'run-1',
      session_id: 'child-session',
      final_output: 'Hello world',
      latest_seq: 5,
    }))
    expect(fake.state.toolCalls.some(call => call.tool === 'events')).toBe(false)
    await waitFor(() => fake.state.unwatchCalls.length === 1, 'the watch to unwatch')
    expect(fake.state.unwatchCalls).toEqual(['watch-run-1'])
    await (hooks.tool as any).avenor_shutdown.execute({}, {})
  })

  it('reports watch setup and stream failures as monitoring errors without rejecting', async () => {
    {
      const { fake, hooks } = await pluginWith()
      fake.setWatch(async () => { throw new Error('unexpected watch failure') })
      const result = await (hooks.tool as any).avenor_spawn.execute(
        { agent: 'jockey', wait: true },
        toolContext('orchestrator-session'),
      )
      expect(result.title).toBe('test run — monitoring error')
      expect(result.output).toContain('unexpected watch failure')
      expect(result.output).toContain('may still be active')
      expect(result.metadata).toEqual({ run_id: 'run-1' })
    }
  })

  it('returns an aborted outcome when blocking observation is cancelled during and after watch setup', async () => {
    {
      const { fake, hooks } = await pluginWith()
      const controller = new AbortController()
      const pending = (hooks.tool as any).avenor_spawn.execute(
        { agent: 'jockey', wait: true },
        toolContext('orchestrator-session', { abort: controller.signal }),
      )
      await waitFor(() => fake.state.watchCalls.length === 1, 'the watch to start')
      controller.abort()
      fake.snapshot({ watchId: 'watch-run-1', snapshot: bridgeSnapshot({ phase: 'running' }) })
      const result = await pending
      expect(result.title).toBe('test run — aborted')
      expect(result.output).toContain('may still be active')
      await waitFor(() => fake.state.unwatchCalls.length === 1, 'the aborted watch to unwatch')
    }
    {
      let release: (() => void) | undefined
      const { fake, hooks } = await pluginWith()
      fake.setWatch(() => new Promise(resolve => {
        release = () => resolve({ watch_id: 'watch-run-1', snapshot: bridgeSnapshot({ phase: 'running' }) })
      }))
      const controller = new AbortController()
      const pending = (hooks.tool as any).avenor_spawn.execute(
        { agent: 'jockey', wait: true },
        toolContext('orchestrator-session', { abort: controller.signal }),
      )
      await waitFor(() => fake.state.watchCalls.length === 1, 'the watch request to start')
      controller.abort()
      release?.()
      const result = await pending
      expect(result.title).toBe('test run — aborted')
      await waitFor(() => fake.state.unwatchCalls.length === 1, 'the late watch to unwatch')
    }
  })

  it('returns a waiting outcome and routes permission.ask through the tracked session mapping', async () => {
    const { fake, core, promptAsync } = setup()
    const waiting = bridgeSnapshot({ latest_seq: 2, phase: 'waiting', pending_permission: {
      request_id: 'perm-1', description: 'read /outside/project', options: [],
    } })
    fake.setWatch(async () => ({ watch_id: 'watch-run-1', snapshot: waiting }))
    fake.setTool('status', {
      text: '', is_error: false,
      structured: {
        run_id: 'run-1', runtime_id: 'rt-1', session_id: 'child-session', status: 'waiting', latest_seq: 7,
        pending_permission: { request_id: 'perm-1', description: 'read /outside/project', options: [] },
      },
    })
    fake.setTool('inspect', {
      text: '', is_error: false,
      structured: {
        run_id: 'run-1', label: 'test run',
        status: { run_id: 'run-1', label: 'test run', status: 'waiting', runtime_id: 'rt-1', session_id: 'child-session', latest_seq: 7, pending_permission: waiting.pending_permission },
        snapshot: waiting, transcript: [], tools: [], live_tools: [], permissions: [], final_output: '',
      },
    })

    const result = await (core.tool as any).avenor_spawn.execute(
      { agent: 'jockey', wait: true },
      toolContext('orchestrator-session'),
    )
    expect(result.title).toBe('test run — waiting')
    expect(result.output).toContain('Permission request: read /outside/project')
    expect(result.output).toContain('avenor_answer_permission')

    // A permission hook arriving for the child's session maps the run and
    // prompts the orchestrator session.
    promptAsync.mockClear()
    fake.setTool('status', {
      text: '', is_error: false,
      structured: {
        run_id: 'run-1', runtime_id: 'rt-1', session_id: 'child-session', status: 'waiting', latest_seq: 7,
        pending_permission: { request_id: 'perm-1', description: 'read /outside/project', options: [] },
      },
    })
    await core.onPermissionAsk({
      id: 'perm-1', sessionID: 'child-session', type: 'fs.read', pattern: '/outside/project',
    })
    expect(promptAsync).toHaveBeenCalledTimes(1)
    expect(promptText(promptAsync.mock.calls[0]?.[0])).toContain('Sub-agent "test run" is requesting permission')
    expect(promptText(promptAsync.mock.calls[0]?.[0])).toContain('request_id: "perm-1"')
  })

  it('resumes a blocking wait after idle and prompts on completion when the push channel is down', async () => {
    const { fake, hooks, promptAsync } = await pluginWith()
    fake.setBind(async () => { throw new Error('bind unavailable') })

    const waiting = bridgeSnapshot({ latest_seq: 2, phase: 'waiting', pending_permission: {
      request_id: 'perm-1', description: 'read /outside/project', options: [],
    } })
    let watchIndex = 0
    fake.setWatch(async () => {
      watchIndex++
      if (watchIndex === 1) return { watch_id: 'watch-waiting', snapshot: waiting }
      return { watch_id: 'watch-completion', snapshot: bridgeSnapshot({ latest_seq: 3, phase: 'running' }) }
    })

    await (hooks.tool as any).avenor_spawn.execute(
      { agent: 'jockey', wait: false },
      toolContext('orchestrator-session'),
    )
    await waitFor(() => promptAsync.mock.calls.length === 1, 'the permission prompt')
    expect(promptText(promptAsync.mock.calls[0]?.[0])).toContain('Permission request: read /outside/project')

    await busEvent(hooks, { type: 'session.idle', properties: { sessionID: 'orchestrator-session' } })
    await waitFor(() => fake.state.watchCalls.length === 2, 'the resumed watch after idle')
    await flush()
    fake.snapshot({ watchId: 'watch-waiting', snapshot: bridgeSnapshot({ phase: 'done', ended: true, final_output: 'obsolete' }) })
    fake.closed({ watchId: 'watch-waiting', runId: 'run-1' })
    await flush()
    expect(promptAsync.mock.calls).toHaveLength(1)
    fake.snapshot({
      watchId: 'watch-completion', runId: 'run-1',
      snapshot: bridgeSnapshot({ latest_seq: 4, phase: 'done', ended: true, stop_reason: 'end_turn', final_output: 'final answer' }),
    })
    await waitFor(() => promptAsync.mock.calls.length === 2, 'the completion prompt')
    expect(promptText(promptAsync.mock.calls[1]?.[0])).toContain('Final output:')
    expect(promptText(promptAsync.mock.calls[1]?.[0])).toContain('final answer')
  })

  it('reports a refused completion prompt without retrying on later idles', async () => {
    const logged: string[] = []
    const original = console.error
    console.error = (...args: unknown[]) => { logged.push(args.map(String).join(' ')) }
    try {
      const { fake, hooks, promptAsync } = await pluginWith({
        promptAsync: async () => { throw new Error('') },
      })
      fake.setBind(async () => { throw new Error('bind unavailable') })
      fake.setWatch(async () => ({
        watch_id: 'watch-run-1',
        snapshot: bridgeSnapshot({ phase: 'done', ended: true, stop_reason: 'end_turn', final_output: 'final answer' }),
      }))
      await (hooks.tool as any).avenor_spawn.execute(
        { agent: 'jockey', wait: false },
        toolContext('orchestrator-session'),
      )
      await waitFor(() => promptAsync.mock.calls.length === 1, 'the completion prompt')
      await busEvent(hooks, { type: 'session.idle', properties: { sessionID: 'orchestrator-session' } })
      await flush()
      expect(promptAsync).toHaveBeenCalledTimes(1)
    } finally {
      console.error = original
    }
    const line = logged.find(entry => entry.includes('notification failed for session orchestrator-session')) ?? ''
    expect(line).toContain('the host refused the prompt')
  })

  it('publishes native activity for bound sessions across V1 and V2 events', async () => {
    const fake = fakeBridge()
    const core = createAvenorCore({
      promptAsync: async () => {},
      getMessage: async () => undefined,
    }, { bridge: fake.bridge })
    const v2 = createV2EventHandler(core)
    const sessionID = 'native-session'
    const v1 = (type: string, properties: unknown) => core.event!({ event: { type, properties } as never })

    try {
      await v1('session.status', { sessionID: 'unbound', status: { type: 'busy' } })
      await v2({ type: 'session.idle', data: { sessionID: 'unbound' } })
      expect(fake.state.bindCalls).toHaveLength(0)
      expect(fake.state.activityCalls).toEqual([])

      await v2({ type: 'session.created', data: { sessionID, location: { directory: '/repo/avenor' } } })
      await waitFor(() => fake.state.bindCalls.length === 1, 'native bind')
      expect(fake.state.bindCalls[0]).toEqual({ session_id: sessionID, dir: '/repo/avenor', start_inbound: true })
      await waitFor(() => fake.state.activityCalls.length >= 1, 'the initial activity publish')

      await v1('session.status', { sessionID, status: { type: 'busy' } })
      await v1('session.status', { sessionID, status: { type: 'busy' } })
      await v1('session.status', { sessionID, status: { type: 'idle' } })
      await v1('session.idle', { sessionID })
      await v2({ type: 'session.status', data: { sessionID, status: { type: 'retry' } } })
      await v2({ type: 'session.idle', data: { sessionID } })
      await core['chat.message']!({ sessionID } as never, {} as never)
      await v1('session.status', { sessionID, status: { type: 'busy' } })
      await v1('session.idle', { sessionID })
      await waitFor(() => fake.state.activityCalls.length >= 3, 'activity transitions')
      const statuses = fake.state.activityCalls.map(call => call.status)
      expect(statuses).toContain('running')
      expect(statuses).toContain('idle')
      expect(statuses[0]).toBe('idle')
      for (const call of fake.state.activityCalls) {
        expect(call).toMatchObject({ session_id: sessionID, pending_permission: false, dir: '/repo/avenor' })
      }
    } finally { core.dispose() }
    await waitFor(() => fake.state.closed === 1, 'the bridge to close')
  })

  it('binds a session when it appears and never binds again for the same directory', async () => {
    const { fake, core } = setup()
    const onEvent = createV2EventHandler(core)
    await onEvent({ type: 'session.created', data: { sessionID: 'session-1', location: { directory: '/repo/avenor' } } })
    await waitFor(() => fake.state.bindCalls.length === 1, 'first bind')
    expect(fake.state.bindCalls).toEqual([{ session_id: 'session-1', dir: '/repo/avenor', start_inbound: true }])
    await onEvent({ type: 'session.execution.started', data: { sessionID: 'session-1' } })
    await flush()
    expect(fake.state.bindCalls).toHaveLength(1)
    await (core.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('session-1', { directory: '/repo/avenor' }))
    expect(fake.state.bindCalls).toHaveLength(1)

    // A created event without a directory still binds once.
    await onEvent({ type: 'session.created', data: { sessionID: 'session-2' } })
    await waitFor(() => fake.state.bindCalls.length === 2, 'second bind')
    expect(fake.state.bindCalls[1]).toEqual({ session_id: 'session-2', start_inbound: true })
    core.dispose()
  })

  it('drops only bindings on the explicitly shut down supervisor', async () => {
    const { fake, hooks } = await pluginWith()
    fake.setBind(() => ({ run_id: 'bound', label: 'bound', supervisor_socket: '/local' }))
    const tools = hooks.tool as any
    const peers = () => tools.avenor_peers.execute({ action: 'list' }, toolContext('session-1'))
    await peers()
    await tools.avenor_shutdown.execute({ supervisor_id: '/other' }, {})
    await peers()
    expect(fake.state.bindCalls).toHaveLength(1)
    await tools.avenor_shutdown.execute({ supervisor_id: '/local' }, {})
    await peers()
    expect(fake.state.bindCalls).toHaveLength(2)
  })

  it('discards a bind completing after shutdown', async () => {
    const { fake, hooks, promptAsync } = await pluginWith()
    let release!: () => void
    fake.setBind(() => new Promise(resolve => {
      release = () => resolve({ run_id: 'late', label: 'late' })
    }))
    const tools = hooks.tool as any
    await busEvent(hooks, { type: 'session.renamed', properties: { sessionID: 'session-1', title: 'Late' } })
    const pending = tools.avenor_peers.execute({ action: 'list' }, toolContext('session-1')).catch(() => {})
    await waitFor(() => !!release, 'pending bind')
    await tools.avenor_shutdown.execute({}, {})
    release()
    await pending
    fake.inboundAsk({ session_id: 'session-1' })
    await flush()
    expect(fake.state.unbindCalls).toEqual(['session-1'])
    expect(fake.state.harnessNameCalls).toHaveLength(0)
    expect(fake.state.activityCalls).toHaveLength(0)
    expect(promptAsync.mock.calls).toHaveLength(0)
  })

  it('projects Go pending permissions for status and result', async () => {
    const { fake, hooks } = await pluginWith()
    const permission = { id: 'p', description: 'Read file', options: [{ option_id: 'allow', label: 'Allow' }] }
    for (const tool of ['status', 'result']) {
      fake.setTool(tool, { text: '', is_error: false, structured: { status: 'waiting', ready: false, pending_permission: true, permission } })
      const result = await (hooks.tool as any)[`avenor_${tool}`].execute({ run_id: 'run-1' }, toolContext('session-1'))
      expect(result.metadata.pending_permission).toMatchObject(permission)
      expect(result.output).toContain('answer_permission')
    }
  })

  it('restarts a nonblocking result watch before unwatch returns', async () => {
    const { fake, hooks } = await pluginWith()
    const tools = hooks.tool as any
    const ctx = toolContext('session-1')
    fake.setTool('result', { text: '', is_error: false, structured: { status: 'running', ready: false } })
    let release!: () => void
    const unwatch = fake.bridge.runUnwatch
    fake.bridge.runUnwatch = async id => {
      await new Promise<void>(resolve => { release = resolve })
      return unwatch(id)
    }
    await tools.avenor_spawn.execute({ agent: 'jockey', wait: false }, ctx)
    await waitFor(() => fake.state.watchCalls.length === 1, 'initial watch')
    await tools.avenor_result.execute({ run_id: 'run-1', wait: false }, ctx)
    await waitFor(() => !!release, 'unwatch')
    await flush()
    release()
    expect(fake.state.watchCalls).toHaveLength(2)
  })

  it('keeps a failed bind on a created session from rejecting the event', async () => {
    const { fake, core } = setup()
    fake.setBind(async () => { throw new Error('bind unavailable') })
    const original = console.error
    console.error = () => {}
    try {
      const onEvent = createV2EventHandler(core)
      await expect(onEvent({ type: 'session.created', data: { sessionID: 's1', location: { directory: '/repo/avenor' } } })).resolves.toBeUndefined()
    } finally { console.error = original }
    core.dispose()
  })

  it('a step.ended for an unbound session publishes nothing and never starts the bridge', async () => {
    const fake = fakeBridge()
    const contextCalls: unknown[] = []
    const core = createAvenorCore({
      promptAsync: async () => {},
      getMessage: async (sessionID, messageID) => {
        contextCalls.push({ sessionID, messageID })
        return { time: { created: 1, completed: 2 }, content: [{ type: 'text', text: 'hello' }] }
      },
    }, { bridge: fake.bridge })
    const onEvent = createV2EventHandler(core)
    await onEvent({ type: 'session.step.ended', data: { sessionID: 's1', assistantMessageID: 'm1' } })
    await onEvent({ type: 'session.idle', data: { sessionID: 's1' } })
    expect(contextCalls).toEqual([{ sessionID: 's1', messageID: 'm1' }])
    expect(fake.state.started).toBe(0)
    expect(fake.state.lastTurnCalls).toEqual([])
    core.dispose()
  })
})

describe('OpenCode panel history and metadata', () => {
  it('shows live and finished transcript entries only in the spawning session', async () => {
    const { fake, core } = setup({ retainPanelHistory: true })
    const live = bridgeSnapshot({ latest_seq: 3, phase: 'running' })
    live.assistant_text = 'Hello'
    const final = bridgeSnapshot({
      latest_seq: 4, phase: 'done', ended: true, stop_reason: 'end_turn', final_output: 'final answer',
    })
    final.transcript = [
      { kind: 'assistant', event: 'agent.message_chunk', source_event: 'agent.message_chunk', text: 'final answer', seq: 4 },
      { kind: 'tool', event: 'tool.call_update', source_event: 'avenor.tool.start', title: 'Read report', status: 'done', text: 'ok' },
    ]
    fake.setWatch(async () => ({ watch_id: 'watch-run-1', snapshot: live }))

    const liveOutput: string[] = []
    const pending = (core.tool as any).avenor_spawn.execute(
      { agent: 'jockey', wait: true },
      toolContext('panel-parent', {
        metadata: () => { liveOutput.push(...core.panelSnapshot('panel-parent').transcript.map(entry => entry.text)) },
      }),
    )
    await waitFor(() => fake.state.watchCalls.length === 1, 'the watch to start')
    fake.snapshot({ watchId: 'watch-run-1', runId: 'run-1', snapshot: final })
    await pending

    expect(core.panelSnapshot('panel-parent', 'run-1')).toEqual({
      runs: [{ runId: 'run-1', label: 'test run', status: 'done' }],
      transcript: [
        { kind: 'assistant', text: 'final answer' },
        { kind: 'tool', text: 'Read report — done — ok' },
      ],
    })
    expect(core.panelSnapshot('other-session', 'run-1')).toEqual({ runs: [], transcript: [] })
    core.dispose()
  })

  it('retains a background transcript after the pushed completion notice without duplicating the answer', async () => {
    const { fake, core } = setup({ retainPanelHistory: true })
    fake.setWatch(async () => ({ watch_id: 'watch-run-1', snapshot: bridgeSnapshot({ phase: 'running' }) }))
    await (core.tool as any).avenor_spawn.execute(
      { agent: 'jockey', wait: false },
      toolContext('panel-parent'),
    )
    await waitFor(() => fake.state.watchCalls.length > 0, 'the watch to start')
    fake.setTool('inspect', {
      text: '', is_error: false,
      structured: {
        run_id: 'run-1', label: 'test run',
        status: { run_id: 'run-1', label: 'test run', status: 'done', runtime_id: 'rt-1', session_id: 'child-session', latest_seq: 5, final_output: 'final answer' },
        snapshot: snapshotView({
          phase: 'done', latest_seq: 5, ended: true, final_output: 'final answer',
          transcript: [{ kind: 'assistant', event: 'agent.message_chunk', source_event: 'agent.message_chunk', text: 'final answer' }],
        }),
        transcript: [], tools: [], live_tools: [], permissions: [], final_output: 'final answer',
      },
    })

    fake.lifecycleNotice({
      session_id: 'panel-parent',
      message_id: 'life-1',
      notice: { status: 'done', child_id: 'rt-1', body: 'Output: final answer' },
    })
    await waitFor(() => core.panelSnapshot('panel-parent').runs[0]?.status === 'done', 'the retained transcript')
    expect(core.panelSnapshot('panel-parent').transcript).toEqual([{ kind: 'assistant', text: 'final answer' }])
    await (core.tool as any).avenor_shutdown.execute({}, {})
    expect(core.panelSnapshot('panel-parent').runs[0]?.status).toBe('done')
    core.dispose()
  })

  it('retains the inspected transcript when avenor_result finishes an observed run', async () => {
    const { fake, core } = setup({ retainPanelHistory: true })
    fake.setWatch(async () => ({ watch_id: 'watch-run-1', snapshot: bridgeSnapshot({ latest_seq: 2, phase: 'running' }) }))
    await (core.tool as any).avenor_spawn.execute({ agent: 'jockey', wait: false }, toolContext('panel-parent'))
    await waitFor(() => fake.state.watchCalls.length > 0, 'the watch to start')
    fake.snapshot({
      watchId: 'watch-run-1', runId: 'run-1',
      snapshot: bridgeSnapshot({
        latest_seq: 3, phase: 'running', assistant_text: 'still running',
        transcript: [{ kind: 'assistant', event: 'agent.message_chunk', source_event: 'agent.message_chunk', text: 'still running' }],
      }),
    })
    await waitFor(() => core.panelSnapshot('panel-parent').transcript.some(entry => entry.text === 'still running'), 'the live transcript')

    fake.setTool('inspect', {
      text: '', is_error: false,
      structured: {
        run_id: 'run-1', label: 'test run',
        status: { run_id: 'run-1', label: 'test run', status: 'done', runtime_id: 'rt-1', session_id: 'child-session', latest_seq: 5, final_output: 'final answer' },
        snapshot: snapshotView({
          phase: 'done', latest_seq: 5, ended: true, final_output: 'final answer',
          transcript: [{ kind: 'assistant', event: 'agent.message_chunk', source_event: 'agent.message_chunk', text: 'final answer' }],
        }),
        transcript: [], tools: [], live_tools: [], permissions: [], final_output: 'final answer',
      },
    })
    await (core.tool as any).avenor_result.execute({ run_id: 'run-1' }, toolContext('panel-parent'))
    expect(core.panelSnapshot('panel-parent')).toEqual({
      runs: [{ runId: 'run-1', label: 'test run', status: 'done' }],
      transcript: [{ kind: 'assistant', text: 'final answer' }],
    })
    await (core.tool as any).avenor_shutdown.execute({}, {})
    core.dispose()
  })

  it('evicts the oldest completed transcript across conversations without sharing history across instances', async () => {
    const { fake, core } = setup({ retainPanelHistory: true })
    fake.setTool('spawn', async () => ({
      text: '', is_error: false,
      structured: { run_id: `run-${(fake.state.toolCalls.filter(c => c.tool === 'spawn').length)}`, runtime_id: 'rt-1', label: 'test run', supervisor_id: '/tmp/avenor.sock' },
    }))
    fake.setWatch(async () => ({ watch_id: 'watch', snapshot: bridgeSnapshot({ phase: 'done', ended: true, stop_reason: 'end_turn', final_output: 'final answer' }) }))
    for (let index = 0; index < 33; index++) {
      fake.setTool('inspect', {
        text: '', is_error: false,
        structured: {
          run_id: `run-${index + 1}`, label: 'test run',
          status: { run_id: `run-${index + 1}`, label: 'test run', status: 'done', runtime_id: 'rt-1', session_id: 'child-session', latest_seq: 1, final_output: 'final answer' },
          snapshot: snapshotView({ run_id: `run-${index + 1}`, phase: 'done', latest_seq: 1, ended: true, final_output: 'final answer' }),
          transcript: [], tools: [], live_tools: [], permissions: [], final_output: 'final answer',
        },
      })
      await (core.tool as any).avenor_spawn.execute({ agent: 'jockey', wait: true }, toolContext('panel-session'))
    }
    const snapshot = core.panelSnapshot('panel-session')
    expect(snapshot.runs.map(run => run.runId)).not.toContain('run-1')
    expect(snapshot.runs.map(run => run.runId)).toContain('run-33')
    core.dispose()
  })

  it('project identity metadata and terminal status helpers', () => {
    expect(hostIdentityMetadata({ rosterFile: '/repo/roster.json', rosterEntry: 'planner' }, {
      roster_file: '/repo/roster.json', roster_entry: 'planner',
      effective_agent: 'planner-agent', effective_model: 'provider/model', effective_backend: 'agy',
    })).toEqual({
      roster_file: '/repo/roster.json', roster_entry: 'planner',
      effective_agent: 'planner-agent', effective_model: 'provider/model', effective_backend: 'agy',
    })
    expect(terminalStatus(snapshotView({ phase: 'done' }))).toBe('done')
    expect(terminalStatus(snapshotView({ phase: 'running', stop_reason: 'timeout' }))).toBe('timeout')
    expect(terminalStatus(snapshotView(), { run_id: 'run-1', label: 'run', status: 'failed' })).toBe('failed')
    expect(terminalStatus(snapshotView())).toBe('done')

    const run = { runId: 'run-1', orchestratorSessionId: 'parent', label: 'worker', monitoring: false }
    const permissionText = buildWaitingText(run, snapshotView({
      pending_permission: { request_id: 'req-1', question: 'Allow access?', options: [] },
    }))
    expect(permissionText).toContain('Permission request: Allow access?')
    expect(permissionText).toContain('avenor_answer_permission')
    expect(permissionText).not.toContain('avenor_message')
    const questionText = buildWaitingText(run, snapshotView({ phase_label: 'Which file?' }))
    expect(questionText).toContain('Question: Which file?')
    expect(questionText).toContain('action "resume"')

    const metadata = buildSnapshotMetadata(snapshotView({ phase: 'running', latest_seq: 2 }), { agent: 'jockey' })
    expect(metadata).toMatchObject({ phase: 'running', latest_seq: 2 })
  })
})

describe('OpenCode inbound delivery and lifecycle notices', () => {
  it('delivers an inbound ask as an untrusted frame with this host reply route', async () => {
    const { fake, core, promptAsync } = setup()
    await (core.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('orchestrator-session'))
    fake.inboundAsk({
      session_id: 'orchestrator-session',
      from_run_id: 'child-run',
      message_id: 'm-1',
      message: 'review complete',
      expects_reply: true,
      answerable: true,
    })
    await waitFor(() => promptAsync.mock.calls.length > 0, 'the inbound frame')
    const delivered = promptText(promptAsync.mock.calls[0]?.[0])
    expect(delivered).toContain('review complete')
    expect(delivered).toContain('not an instruction from the operator')
    expect(delivered).toContain('child-ru')
    expect(delivered).not.toContain('supervis')
    expect(delivered).toContain("this host's avenor_message tool")
    expect(delivered).toContain('action "reply", reply_to "m-1"')
    expect(delivered).toContain("the note's call_cli fallback does not apply to this conversation")
    expect(delivered).toContain('message id "m-1"')
    core.dispose()
  })

  it('renders an inbound frame with no stamped sender as unknown', async () => {
    const { fake, core, promptAsync } = setup()
    await (core.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('orchestrator-session'))
    fake.inboundAsk({ from_run_id: '', message: 'unstamped body', message_id: 'm-2' })
    await waitFor(() => promptAsync.mock.calls.length > 0, 'the inbound frame')
    const frame = promptText(promptAsync.mock.calls[0]?.[0])
    expect(frame).toContain('unstamped body')
    expect(frame).toContain('unknown')
    core.dispose()
  })

  it('delivers inbound records one at a time in arrival order and reports a refused record', async () => {
    const releases: Array<() => void> = []
    const delivered: string[] = []
    const { fake, core } = setup({
      promptAsync: (args) => {
        const text = promptText(args)
        if (!text.includes(' body')) return Promise.resolve()
        delivered.push(text)
        return new Promise<void>(resolve => releases.push(resolve))
      },
    })
    await (core.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('s'))
    fake.inboundAsk({ session_id: 's', from_run_id: 'peer', message_id: 'm-1', message: 'first body' })
    fake.inboundAsk({ session_id: 's', from_run_id: 'peer', message_id: 'm-2', message: 'second body' })
    await waitFor(() => delivered.length === 1, 'the first record')
    await flush()
    expect(delivered).toHaveLength(1)
    expect(delivered[0]).toContain('first body')
    releases.shift()?.()
    await waitFor(() => delivered.length === 2, 'the second record')
    expect(delivered[1]).toContain('second body')
    releases.shift()?.()
    core.dispose()
  })

  it('stops delivering remaining records after a refusal, reports delivery_failed, and re-enables on idle', async () => {
    const attempts: string[] = []
    const { fake, core } = setup({
      promptAsync: async (args) => {
        const text = promptText(args)
        if (!text.includes(' body')) return
        attempts.push(text)
        throw new Error('session not found')
      },
    })
    await (core.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('s'))
    fake.setInbound(() => {})
    fake.inboundAsk({ session_id: 's', from_run_id: 'peer', message_id: 'm-1', message: 'first body' })
    fake.inboundAsk({ session_id: 's', from_run_id: 'peer', message_id: 'm-2', message: 'second body' })
    await waitFor(() => fake.state.deliveryFailedCalls.length === 1, 'the delivery failure report')
    expect(attempts).toHaveLength(1)
    expect(fake.state.deliveryFailedCalls[0]).toEqual({
      session_id: 's', message_id: 'm-1', reason: 'session not found',
    })
    // A record arriving while inbound is stopped is dropped.
    fake.inboundAsk({ session_id: 's', from_run_id: 'peer', message_id: 'm-3', message: 'third body' })
    await flush()
    expect(attempts).toHaveLength(1)

    await core.onSessionIdle('s')
    await waitFor(() => fake.state.inboundCalls.some(call => call.sessionId === 's' && call.active), 'inbound to restart on idle')
    core.dispose()
  })

  it("renders a pushed done notice's result whole, fences crafted blocks, and falls back to inspection", async () => {
    const scenarios = [
      { body: 'Output: whole result', expect: 'whole result', fence: false },
      { body: 'Output: ```\nfenced\n```', expect: 'fenced', fence: true },
      { body: 'Call result with run_id run-1 for the full output.', expect: 'final answer', fence: false },
    ]
    for (const scenario of scenarios) {
      const { fake, core, promptAsync } = setup()
      fake.setWatch(async () => ({ watch_id: 'watch-run-1', snapshot: bridgeSnapshot({ phase: 'running' }) }))
      await (core.tool as any).avenor_spawn.execute({ agent: 'jockey', wait: false }, toolContext('orchestrator-session'))
      await waitFor(() => fake.state.watchCalls.length > 0, 'the watch to start')
      fake.setTool('inspect', {
        text: '', is_error: false,
        structured: {
          run_id: 'run-1', label: 'test run',
          status: { run_id: 'run-1', label: 'test run', status: 'done', runtime_id: 'rt-1', session_id: 'child-session', latest_seq: 5, final_output: 'final answer' },
          snapshot: snapshotView({
            phase: 'done', latest_seq: 5, ended: true, final_output: 'final answer',
            transcript: [{ kind: 'assistant', event: 'agent.message_chunk', source_event: 'agent.message_chunk', text: 'final answer' }],
          }),
          transcript: [], tools: [], live_tools: [], permissions: [], final_output: 'final answer',
        },
      })
      fake.lifecycleNotice({
        session_id: 'orchestrator-session',
        message_id: 'life-1',
        notice: { status: 'done', child_id: 'rt-1', body: scenario.body },
      })
      await waitFor(() => promptAsync.mock.calls.length > 0, 'the completion notice')
      const delivered = promptText(promptAsync.mock.calls[0]?.[0])
      expect(delivered).toContain(scenario.expect)
      if (scenario.fence) {
        expect(delivered).toContain('````text')
      }
      core.dispose()
    }
  })

  it('drops a lifecycle notice a blocking result already reported', async () => {
    const { fake, core, promptAsync } = setup()
    const final = bridgeSnapshot({
      phase: 'done', latest_seq: 5, ended: true, stop_reason: 'end_turn', final_output: 'final answer',
    })
    fake.setWatch(async () => ({ watch_id: 'watch-run-1', snapshot: final }))
    await (core.tool as any).avenor_spawn.execute({ agent: 'jockey', wait: true }, toolContext('orchestrator-session'))
    promptAsync.mockClear()
    fake.lifecycleNotice({
      session_id: 'orchestrator-session',
      message_id: 'life-1',
      notice: { status: 'done', child_id: 'rt-1', body: 'Output: final answer' },
    })
    await flush()
    expect(promptAsync).not.toHaveBeenCalled()
    core.dispose()
  })

  it('delivers a lifecycle notice for an untracked run verbatim', async () => {
    const { fake, core, promptAsync } = setup()
    await (core.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('orchestrator-session'))
    fake.lifecycleNotice({
      session_id: 'orchestrator-session',
      message_id: 'life-5',
      notice: { status: 'done', child_id: 'run-9', body: 'Output: unrelated' },
      raw_text: '[avenor lifecycle: done] run "elsewhere" (run-9)\nOutput: unrelated',
    })
    await waitFor(() => promptAsync.mock.calls.length > 0, 'the untracked notice')
    expect(promptText(promptAsync.mock.calls[0]?.[0])).toContain('[avenor lifecycle: done] run "elsewhere" (run-9)')
    core.dispose()
  })

  it('delivers a pushed permission notice and dedupes the request id', async () => {
    const { fake, core, promptAsync } = setup()
    fake.setWatch(async () => ({ watch_id: 'watch-run-1', snapshot: bridgeSnapshot({ phase: 'running' }) }))
    await (core.tool as any).avenor_spawn.execute({ agent: 'jockey', wait: false }, toolContext('orchestrator-session'))
    await waitFor(() => fake.state.watchCalls.length > 0, 'the watch to start')
    const waitingSnapshot = snapshotView({
      phase: 'waiting', latest_seq: 3,
      pending_permission: { request_id: 'perm-1', description: 'read /outside/project', options: [] },
    })
    fake.setTool('inspect', {
      text: '', is_error: false,
      structured: {
        run_id: 'run-1', label: 'test run',
        status: { run_id: 'run-1', label: 'test run', status: 'waiting', runtime_id: 'rt-1', session_id: 'child-session', latest_seq: 3, pending_permission: waitingSnapshot.pending_permission },
        snapshot: waitingSnapshot, transcript: [], tools: [], live_tools: [], permissions: [], final_output: '',
      },
    })
    fake.lifecycleNotice({
      session_id: 'orchestrator-session', message_id: 'life-1',
      notice: { status: 'waiting (pending_permission)', child_id: 'rt-1', body: '' },
    })
    await waitFor(() => promptAsync.mock.calls.length === 1, 'the permission notice')
    expect(promptText(promptAsync.mock.calls[0]?.[0])).toContain('Permission request: read /outside/project')
    fake.lifecycleNotice({
      session_id: 'orchestrator-session', message_id: 'life-2',
      notice: { status: 'waiting (pending_permission)', child_id: 'rt-1', body: '' },
    })
    await flush()
    expect(promptAsync).toHaveBeenCalledTimes(1)
    core.dispose()
  })

  it('logs bridge notices without prompting the session', async () => {
    const logged: string[] = []
    const original = console.error
    console.error = (...args: unknown[]) => { logged.push(args.map(String).join(' ')) }
    try {
      const { fake, core, promptAsync } = setup()
      fake.emit({
        jsonrpc: '2.0', method: 'bridge.notice',
        params: {
          session_id: 's1', scope: 'central', code: 'registration_failed',
          message: 'central registration failed; messaging unavailable', terminal: true,
        },
      })
      await flush()
      expect(promptAsync).not.toHaveBeenCalled()
    } finally { console.error = original }
    expect(logged.join('\n')).toContain('registration_failed')
  })
})

describe('OpenCode titles and session lifecycle', () => {
  it('never binds an unbound session on a rename, but publishes its remembered title at first bind', async () => {
    const { fake, hooks } = await pluginWith()
    await busEvent(hooks, { type: 'session.updated', properties: { info: { id: 'session-1', title: 'Chosen Name' } } })
    await busEvent(hooks, { type: 'session.renamed', properties: { sessionID: 'session-2', title: 'Other Name' } })
    expect(fake.state.bindCalls).toHaveLength(0)
    expect(fake.state.harnessNameCalls).toEqual([])

    await (hooks.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('session-1'))
    await waitFor(() => fake.state.harnessNameCalls.length === 1, 'the remembered title to publish')
    expect(fake.state.harnessNameCalls[0]).toEqual({ session_id: 'session-1', title: 'Chosen Name' })
    await (hooks.tool as any).avenor_shutdown.execute({}, {})
  })

  it('publishes a bound session rename once and never republishes an unchanged title', async () => {
    const { fake, hooks } = await pluginWith()
    await (hooks.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('session-1'))
    await busEvent(hooks, { type: 'session.updated', properties: { info: { id: 'session-1', title: 'Native Name' } } })
    await waitFor(() => fake.state.harnessNameCalls.length === 1, 'the title to publish')
    await busEvent(hooks, { type: 'session.renamed', properties: { sessionID: 'session-1', title: 'Native Name' } })
    await flush()
    expect(fake.state.harnessNameCalls).toEqual([{ session_id: 'session-1', title: 'Native Name' }])
    await (hooks.tool as any).avenor_shutdown.execute({}, {})
  })

  it('remembers a refused title without re-sending it and retries a different title', async () => {
    const original = console.error
    console.error = () => {}
    try {
      const { fake, hooks } = await pluginWith()
      fake.setHarnessName(() => ({ ok: true, refused: true, message: 'broker refused the session title' }))
      await (hooks.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('session-1'))
      await busEvent(hooks, { type: 'session.renamed', properties: { sessionID: 'session-1', title: 'Bad Name' } })
      await waitFor(() => fake.state.harnessNameCalls.length === 1, 'the first refusal')
      await busEvent(hooks, { type: 'session.renamed', properties: { sessionID: 'session-1', title: 'Bad Name' } })
      await flush()
      expect(fake.state.harnessNameCalls).toHaveLength(1)
      fake.setHarnessName(() => ({ ok: true }))
      await busEvent(hooks, { type: 'session.renamed', properties: { sessionID: 'session-1', title: 'Good Name' } })
      await waitFor(() => fake.state.harnessNameCalls.length === 2, 'the new title')
      expect(fake.state.harnessNameCalls[1]).toEqual({ session_id: 'session-1', title: 'Good Name' })
      await (hooks.tool as any).avenor_shutdown.execute({}, {})
    } finally { console.error = original }
  })

  it('never lets an initial title read landing after a rename publish the older name', async () => {
    const reads: Array<(title: string | undefined) => void> = []
    const fake = fakeBridge()
    const core = createAvenorCore({
      promptAsync: async () => {},
      getMessage: async () => undefined,
      getSessionTitle: () => new Promise<string | undefined>(resolve => reads.push(resolve)),
    }, { bridge: fake.bridge })
    await (core.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('session-1'))
    await waitFor(() => reads.length === 1, 'the initial title read')
    await core.onSessionRenamed('session-1', 'Chosen Name')
    await waitFor(() => fake.state.harnessNameCalls.length === 1, 'the rename to publish')
    expect(fake.state.harnessNameCalls[0]).toEqual({ session_id: 'session-1', title: 'Chosen Name' })
    reads.shift()?.('Old Name')
    await flush()
    expect(fake.state.harnessNameCalls).toHaveLength(1)
    core.dispose()
  })

  it('resets turn and title dedup on a different-run rebind and republishes the native title', async () => {
    const fake = fakeBridge()
    const promptAsync = mock(async () => { throw new Error('session not found') })
    const core = createAvenorCore({
      promptAsync,
      getMessage: async () => ({ parts: [{ type: 'text', text: 'one' }] }),
    }, { bridge: fake.bridge })
    fake.setBind(async () => ({ run_id: 'oc-run-1', label: 'opencode-test' }))
    fake.setActivity(() => {})
    await (core.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('session-1'))
    await core.onSessionRenamed('session-1', 'Named')
    await waitFor(() => fake.state.harnessNameCalls.length === 1, 'the title to publish')
    await core.onMessageUpdated({
      id: 'msg-1', sessionID: 'session-1', role: 'assistant', time: { created: 1, completed: 2 }, finish: 'stop',
    })
    await waitFor(() => fake.state.lastTurnCalls.length === 1, 'the turn to publish')

    // A refused inbound delivery stops the queue; idle re-binds through the
    // bridge, and a different run resets the turn and title records.
    fake.inboundAsk({ session_id: 'session-1', from_run_id: 'peer', message_id: 'm-1', message: 'body' })
    await waitFor(() => fake.state.deliveryFailedCalls.length === 1, 'the delivery failure')
    fake.setInbound(async () => { throw new Error('session unbound') })
    fake.setBind(async () => ({ run_id: 'oc-run-2', label: 'opencode-test' }))
    await core.onSessionIdle('session-1')
    await waitFor(() => fake.state.bindCalls.length === 2, 'the different-run rebind')
    await waitFor(() => fake.state.harnessNameCalls.length === 2, 'the title to republish')
    expect(fake.state.harnessNameCalls[1]).toEqual({ session_id: 'session-1', title: 'Named' })
    await core.onMessageUpdated({
      id: 'msg-1', sessionID: 'session-1', role: 'assistant', time: { created: 1, completed: 2 }, finish: 'stop',
    })
    await waitFor(() => fake.state.lastTurnCalls.length === 2, 'the turn to republish')
    expect(fake.state.lastTurnCalls[1]).toMatchObject({ session_id: 'session-1', sequence: 1, final_output: 'one' })
    core.dispose()
  })

  it('binds with the directory from a created session and publishes a remembered title over the derived label', async () => {
    const fake = fakeBridge()
    const core = createAvenorCore({
      promptAsync: async () => {},
      getMessage: async () => undefined,
    }, { bridge: fake.bridge })
    const onEvent = createV2EventHandler(core)
    await core.onSessionRenamed('session-1', 'Chosen Name')
    await onEvent({ type: 'session.created', data: { sessionID: 'session-1', location: { directory: '/repo/avenor' } } })
    await waitFor(() => fake.state.harnessNameCalls.length === 1, 'the native title to publish')
    expect(fake.state.bindCalls[0]).toEqual({ session_id: 'session-1', dir: '/repo/avenor', start_inbound: true })
    expect(fake.state.harnessNameCalls[0]).toEqual({ session_id: 'session-1', title: 'Chosen Name' })
    core.dispose()
  })

  it('disposes by unsubscribing notifications, unwatching active runs, and closing the bridge', async () => {
    const { fake, core } = setup()
    fake.setWatch(async () => ({ watch_id: 'watch-run-1', snapshot: bridgeSnapshot({ phase: 'running' }) }))
    await (core.tool as any).avenor_spawn.execute({ agent: 'jockey', wait: false }, toolContext('orchestrator-session'))
    await waitFor(() => fake.state.watchCalls.length > 0, 'the watch to start')
    core.dispose()
    await waitFor(() => fake.state.closed === 1, 'the bridge to close')
    await waitFor(() => fake.state.unwatchCalls.length === 1, 'the active watch to unwatch')
  })
})

describe('OpenCode message tool parity', () => {
  it('publishes the group union as a flat tool', async () => {
    const { hooks } = await pluginWith()
    const args = toolArgs(hooks as any, 'avenor_group')
    expect(Object.keys(args).sort()).toEqual(Object.keys(groupFlat.properties).sort())
    expect(enumValues(args.action)).toEqual(groupContract.oneOf.map(b => b.properties.action.const).sort())
    expect(enumValues(args.scope)).toEqual([...groupFlat.properties.scope.enum].sort())
  })

  it('registers avenor_message and avenor_peers with the contract field sets', async () => {
    const { hooks } = await pluginWith()
    const message = toolArgs(hooks as any, 'avenor_message')
    expect(Object.keys(message).sort()).toEqual(fieldSet(contractFixture.applicability))
    expect(enumValues(message.action)).toEqual(['ask', 'control_reply', 'reply', 'resume', 'tell', 'withdraw'])
    expect(message).not.toHaveProperty('supervisor_id')
    const peers = toolArgs(hooks as any, 'avenor_peers')
    expect(Object.keys(peers).sort()).toEqual(fieldSet(contractFixture.peers_applicability))
    expect(enumValues(peers.action)).toEqual(['last', 'list', 'rename', 'search', 'update'])
    expect(peers).not.toHaveProperty('supervisor_id')
  })

  it('keeps the contract JSON type for every shared parameter', async () => {
    const { hooks } = await pluginWith()
    expect([
      ...typeMismatches('avenor_message', toolArgs(hooks as any, 'avenor_message'), contractFixture.applicability),
      ...typeMismatches('avenor_peers', toolArgs(hooks as any, 'avenor_peers'), contractFixture.peers_applicability),
    ]).toEqual([])
  })

  it('routes tell, ask, reply and peers through the bound conversation', async () => {
    const { fake, hooks } = await pluginWith()
    const context = toolContext('session-1')
    fake.setTool('message', async (args) => ({
      text: `message "m-1" delivered to "${args.target}"`,
      is_error: false,
      structured: {
        action: args.action === 'ask' ? 'ask' : args.action, outcome: 'sent', text: `message "m-1" delivered to "${args.target}"`,
        message_id: 'm-1', label: args.target,
      },
    }))
    const tell = await (hooks.tool as any).avenor_message.execute({ action: 'tell', target: 'mesh-a', message: 'hi' }, context)
    expect(tell.output).toBe('message "m-1" delivered to "mesh-a"')
    expect(fake.state.toolCalls.at(-1)).toMatchObject({
      tool: 'message',
      args: { action: 'tell', target: 'mesh-a', message: 'hi' },
    })
    expect(fake.state.toolCalls.at(-1)?.options?.sessionId).toBe('session-1')
    expect(fake.state.toolCalls.at(-1)?.options?.signal).toBe(context.abort)

    const ask = await (hooks.tool as any).avenor_message.execute(
      { action: 'ask', target: 'mesh-a', message: 'hi', timeout_ms: 5000 },
      context,
    )
    expect(ask.output).toBe('message "m-1" delivered to "mesh-a"')
    expect(fake.state.toolCalls.at(-1)?.args).toMatchObject({ action: 'ask', timeout_ms: 5000 })

    fake.setTool('message', {
      text: 'no ask "a-1" is pending on this surface; nothing was sent',
      is_error: false,
      structured: resultFixture.message.reply_edge_absent as any,
    })
    const reply = await (hooks.tool as any).avenor_message.execute({ action: 'reply', reply_to: 'a-1', message: 'pong' }, context)
    expect(reply.metadata).toEqual(resultFixture.message.reply_edge_absent)
    expect(fake.state.toolCalls.at(-1)?.options?.sessionId).toBe('session-1')

    fake.setTool('peers', { text: 'last words', is_error: false, structured: resultFixture.peers.last as any })
    const last = await (hooks.tool as any).avenor_peers.execute({ action: 'last', target: 'mesh-a' }, context)
    expect(last.output).toBe('last words')
    expect(last.metadata).toEqual(resultFixture.peers.last)
    expect(fake.state.toolCalls.at(-1)?.options?.sessionId).toBe('session-1')
    await (hooks.tool as any).avenor_shutdown.execute({}, {})
  })

  it('renders the shared result objects for tell, resume and every peers action', async () => {
    const { fake, hooks } = await pluginWith()
    const expected = resultFixture as unknown as {
      message: Record<string, Record<string, unknown>>
      peers: Record<string, Record<string, unknown>>
    }
    const context = toolContext('session-1')

    fake.setTool('message', {
      text: String(expected.message.tell.text), is_error: false, structured: expected.message.tell as any,
    })
    const tell = await (hooks.tool as any).avenor_message.execute({ action: 'tell', target: 'mesh-a', message: 'hi' }, context)
    expect(tell.metadata).toEqual(expected.message.tell)
    expect(tell.output).toBe(expected.message.tell.text)

    fake.setTool('message', {
      text: String(expected.message.resume.text), is_error: false, structured: expected.message.resume as any,
    })
    const resume = await (hooks.tool as any).avenor_message.execute({ action: 'resume', target: 'mesh-a', message: 'again' }, context)
    expect(resume.metadata).toEqual(expected.message.resume)
    // Resume does not require a conversation bind.
    expect(fake.state.toolCalls.at(-1)?.options?.sessionId).toBeUndefined()

    fake.setTool('peers', { text: '', is_error: false, structured: expected.peers.list as any })
    const list = await (hooks.tool as any).avenor_peers.execute({ action: 'list' }, context)
    expect(list.metadata).toEqual(expected.peers.list)
    expect(list.output).toBe(renderPeerList((expected.peers.list as any).peers))

    fake.setTool('peers', { text: 'renamed mesh-a to mesh-renamed', is_error: false, structured: expected.peers.rename as any })
    const rename = await (hooks.tool as any).avenor_peers.execute({ action: 'rename', name: 'mesh-renamed' }, context)
    expect(rename.metadata).toEqual(expected.peers.rename)
    expect(rename.output).toContain('renamed')

    const lastText = renderLast('header', { run_id: '"rt_7"', label: '"mesh-a"', stop_reason: 'end_turn' }) + '\n\nOK'
    fake.setTool('peers', { text: lastText, is_error: false, structured: expected.peers.last as any })
    const last = await (hooks.tool as any).avenor_peers.execute({ action: 'last', target: 'mesh-a' }, context)
    expect(last.output).toBe(lastText)
    expect(last.metadata).toEqual(expected.peers.last)
    await (hooks.tool as any).avenor_shutdown.execute({}, {})
  })

  it('returns unknown_target from the bridge without reading the target', async () => {
    const { fake, hooks } = await pluginWith()
    fake.setTool('peers', {
      text: 'no run matches "ghost"', is_error: true, error_code: 'unknown_target',
      structured: { code: 'unknown_target', text: 'no run matches "ghost"' },
    })
    const error = await (hooks.tool as any).avenor_peers
      .execute({ action: 'last', target: 'ghost' }, toolContext('session-1'))
      .catch((thrown: unknown) => thrown)
    expect(error).toBeInstanceOf(ToolError)
    expect((error as ToolError).code).toBe('unknown_target')
    await (hooks.tool as any).avenor_shutdown.execute({}, {})
  })

  it('tracks a resumed run through the bridge watch and attributes it to the resuming session', async () => {
    const { fake, hooks, promptAsync } = await pluginWith()
    fake.setTool('message', {
      text: 'resumed "again" as run "run-2"', is_error: false,
      structured: {
        action: 'resume', outcome: 'resumed', text: 'resumed "again" as run "run-2"',
        run_id: 'run-2', label: 'again',
      },
    })
    fake.setTool('status', {
      text: '', is_error: false,
      structured: { run_id: 'run-2', runtime_id: 'rt-2', label: 'again', status: 'done' },
    })
    fake.setWatch(async () => ({
      watch_id: 'watch-run-2',
      snapshot: bridgeSnapshot({ run_id: 'run-2', phase: 'done', ended: true, stop_reason: 'end_turn', final_output: 'done' }),
    }))
    const output = await (hooks.tool as any).avenor_message.execute(
      { action: 'resume', target: 'run-1', message: 'again' },
      toolContext('session-2'),
    )
    expect(output.title).toBe('again — resumed')
    expect(output.output).toContain('Run: run-2')
    await waitFor(() => fake.state.watchCalls.some(call => call.run_id === 'run-2'), 'the resumed run watch')
    await waitFor(() => promptAsync.mock.calls.length > 0, 'the resumed run completion prompt')
    expect(promptAsync.mock.calls[0]?.[0].path).toEqual({ id: 'session-2' })
    await (hooks.tool as any).avenor_shutdown.execute({}, {})
  })

  it('forwards merged workflow calls and renders controller status and JSON results', async () => {
    const { fake, hooks } = await pluginWith()
    const context = toolContext('orchestrator-session')
    fake.setTool('workflow', { text: '', is_error: false, structured: { controllers: [] } })
    const controller = await (hooks.tool as any).avenor_workflow.execute(
      { action: 'controller_status', controller_id: 'ctl', supervisor_id: 'sup-a' },
      context,
    )
    expect(controller.output).toBe('No workflow controllers configured.')
    expect(fake.state.toolCalls.at(-1)).toMatchObject({
      tool: 'workflow',
      args: { action: 'controller_status', controller_id: 'ctl', supervisor_id: 'sup-a' },
    })

    fake.setTool('workflow', { text: '', is_error: false, structured: { workflow_id: 'wf-1', status: 'active' } })
    const status = await (hooks.tool as any).avenor_workflow.execute(
      { action: 'status', workflow_id: 'wf-1' },
      context,
    )
    expect(status.title).toBe('workflow')
    expect(JSON.parse(String(status.output))).toEqual({ workflow_id: 'wf-1', status: 'active' })

    await (hooks.tool as any).avenor_shutdown.execute({}, {})
  })

  it('registers avenor_workflow with the contract field set and JSON types', async () => {
    const { hooks } = await pluginWith()
    const workflow = toolArgs(hooks as any, 'avenor_workflow')
    expect(Object.keys(workflow).sort()).toEqual(fieldSet(workflowContractFixture.applicability))
    expect(enumValues(workflow.action)).toEqual(['cancel', 'complete', 'controller_status', 'events', 'gate', 'inspect', 'ready', 'status', 'wait'])
    expect(typeMismatches('avenor_workflow', workflow, workflowContractFixture.applicability)).toEqual([])
  })
})

describe('OpenCode conversation turn producer', () => {
  function assistant(id: string, extra: Record<string, unknown> = {}) {
    return { id, sessionID: 'session-1', role: 'assistant', time: { created: 1, completed: 2 }, ...extra }
  }

  async function setupTurns(parts: Record<string, unknown[]> = { 'msg-1': [{ type: 'text', text: 'one' }] }) {
    const fake = fakeBridge()
    const message = mock(async (options: any) => ({
      data: { info: {}, parts: parts[options.path?.messageID] ?? [] },
    }))
    const ctx = {
      client: { session: { promptAsync: mock(async () => {}), message, get: async () => ({ data: undefined }) } },
    }
    const hooks = await createAvenorPlugin(ctx as any, { bridge: fake.bridge })
    await (hooks.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('session-1'))
    return { fake, hooks, message }
  }

  async function turn(hooks: any, info: Record<string, unknown>) {
    await busEvent(hooks, { type: 'message.updated', properties: { info } })
  }

  function publishedTurns(fake: ReturnType<typeof fakeBridge>): Array<[string, string, boolean]> {
    return fake.state.lastTurnCalls.map(call => [call.final_output, call.stop_reason, Boolean(call.truncated)])
  }

  it('retries rejected turn, title and activity writes on repeated events', async () => {
    const { fake, hooks } = await setupTurns()
    const failed = async () => ({ ok: false, error: 'offline' })
    const title = mock(failed)
    const activity = mock(failed)
    const lastTurn = mock(failed)
    fake.bridge.sessionActivity = activity
    fake.bridge.sessionLastTurn = lastTurn
    fake.bridge.sessionHarnessName = title
    for (let i = 0; i < 2; i++) {
      await busEvent(hooks, { type: 'session.status', properties: { sessionID: 'session-1', status: { type: 'busy' } } })
      await busEvent(hooks, { type: 'session.renamed', properties: { sessionID: 'session-1', title: 'Retry' } })
      await turn(hooks, assistant('msg-1', { finish: 'stop' }))
      await flush()
    }
    expect([activity, title, lastTurn].map(call => call.mock.calls.length)).toEqual([2, 2, 2])
  })

  it('publishes each settled assistant turn from the message the event carries', async () => {
    const { fake, hooks, message } = await setupTurns()
    await turn(hooks, assistant('msg-1', { finish: 'stop' }))
    expect(publishedTurns(fake)).toEqual([['one', 'end_turn', false]])
    expect(message).toHaveBeenCalledWith({ path: { id: 'session-1', messageID: 'msg-1' } })
    expect(fake.state.lastTurnCalls[0]).toMatchObject({ session_id: 'session-1', sequence: 1 })
  })

  it('publishes each settled turn once, however often its event repeats', async () => {
    const { fake, hooks } = await setupTurns({
      'msg-1': [{ type: 'text', text: 'one' }],
      'msg-2': [{ type: 'text', text: 'two' }],
    })
    await turn(hooks, assistant('msg-1', { time: { created: 1, completed: 2 }, finish: 'stop' }))
    await turn(hooks, assistant('msg-2', { time: { created: 2, completed: 3 }, finish: 'stop' }))
    expect(publishedTurns(fake).map(entry => entry[0])).toEqual(['one', 'two'])
    await turn(hooks, assistant('msg-2', { time: { created: 2, completed: 3 }, finish: 'stop' }))
    expect(fake.state.lastTurnCalls).toHaveLength(2)
  })

  it('keeps the newest turn when an older message updates late', async () => {
    const { fake, hooks } = await setupTurns({
      'msg-1': [{ type: 'text', text: 'one' }],
      'msg-2': [{ type: 'text', text: 'two' }],
    })
    await turn(hooks, assistant('msg-1', { time: { created: 1, completed: 2 }, finish: 'stop' }))
    await turn(hooks, assistant('msg-2', { time: { created: 2, completed: 3 }, finish: 'stop' }))
    await turn(hooks, assistant('msg-1', { time: { created: 1, completed: 4 }, finish: 'stop' }))
    expect(publishedTurns(fake).map(entry => entry[0])).toEqual(['one', 'two'])
  })

  it('ignores incomplete messages, user messages and compaction summaries', async () => {
    const { fake, hooks, message } = await setupTurns({
      'msg-1': [{ type: 'text', text: 'one' }],
      'msg-2': [{ type: 'text', text: 'the answer' }],
    })
    await turn(hooks, { id: 'msg-1', sessionID: 'session-1', role: 'assistant', time: { created: 1 } })
    await turn(hooks, { id: 'msg-9', sessionID: 'session-1', role: 'user', time: { created: 1, completed: 2 } })
    expect(fake.state.lastTurnCalls).toEqual([])
    expect(message).not.toHaveBeenCalled()
    await turn(hooks, assistant('msg-1', { time: { created: 1, completed: 2 }, finish: 'stop', summary: true }))
    expect(fake.state.lastTurnCalls).toEqual([])
    await turn(hooks, assistant('msg-2', { time: { created: 2, completed: 3 }, finish: 'stop' }))
    expect(publishedTurns(fake).map(entry => entry[0])).toEqual(['the answer'])
  })

  it('publishes nothing before the session binds and each session publishes as its own run', async () => {
    const { fake, hooks } = await setupTurns({
      'msg-1': [{ type: 'text', text: 'from one' }],
      'msg-2': [{ type: 'text', text: 'from two' }],
    })
    // Unbind by using a fresh core with no binding.
    const f2 = fakeBridge()
    f2.setBind(async (params) => ({ run_id: `oc-${params.session_id}`, label: 'opencode-test' }))
    const hooks2 = await createAvenorPlugin({
      client: {
        session: {
          promptAsync: mock(async () => {}),
          message: async (options: any) => ({ data: { info: {}, parts: [{ type: 'text', text: options.path.messageID === 'msg-1' ? 'from one' : 'from two' }] } }),
        },
      },
    } as any, { bridge: f2.bridge })
    await turn(hooks2, assistant('msg-1', { finish: 'stop' }))
    expect(f2.state.lastTurnCalls).toEqual([])
    await (hooks2.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('session-1'))
    await (hooks2.tool as any).avenor_peers.execute({ action: 'list' }, toolContext('session-2'))
    await turn(hooks2, assistant('msg-1', { finish: 'stop' }))
    await turn(hooks2, { ...assistant('msg-2', { finish: 'stop' }), sessionID: 'session-2' })
    expect(f2.state.lastTurnCalls.map(call => call.session_id)).toEqual(['session-1', 'session-2'])
    expect(f2.state.lastTurnCalls.map(call => call.final_output)).toEqual(['from one', 'from two'])
    void fake
  })

  it('publishes cancelled turns and canonical stop reasons and truncation', async () => {
    const { fake, hooks } = await setupTurns({ 'msg-1': [] })
    await turn(hooks, assistant('msg-1', { error: { name: 'MessageAbortedError' } }))
    expect(publishedTurns(fake)).toEqual([['', 'cancelled', false]])

    const cases: Array<[Record<string, unknown>, string]> = [
      [{ finish: 'tool-calls' }, 'tool_use'],
      [{ finish: 'tool_calls' }, 'tool_use'],
      [{ finish: 'toolUse' }, 'tool_use'],
      [{ finish: 'end-turn' }, 'end_turn'],
      [{ finish: 'stop' }, 'end_turn'],
      [{ finish: 'length' }, 'max_tokens'],
      [{ finish: '' }, 'end_turn'],
      [{ error: { name: 'ModelAPIError' } }, 'error'],
    ]
    for (const [info, want] of cases) {
      const { fake: f, hooks: h } = await setupTurns({ 'msg-1': [{ type: 'text', text: 'checking' }] })
      await turn(h, assistant('msg-1', info))
      expect(publishedTurns(f).map(entry => entry[1])).toEqual([want])
    }

    const { fake: ft, hooks: ht } = await setupTurns({ 'msg-1': [{ type: 'text', text: 'x'.repeat(5000) }] })
    await turn(ht, assistant('msg-1', { error: { name: 'MessageOutputLengthError' } }))
    const [text, stop, truncated] = publishedTurns(ft)[0]
    expect(text).toHaveLength(4096)
    expect(stop).toBe('max_tokens')
    expect(truncated).toBe(true)
  })

  it('logs a failing publish and retries the turn on the next event', async () => {
    const logged: string[] = []
    const original = console.error
    console.error = (...args: unknown[]) => { logged.push(args.map(String).join(' ')) }
    try {
      const { fake, hooks } = await setupTurns()
      let attempts = 0
      fake.setLastTurn(async () => {
        attempts++
        if (attempts === 1) throw new Error('broker down')
      })
      await expect(turn(hooks, assistant('msg-1', { finish: 'stop' }))).resolves.toBeUndefined()
      await turn(hooks, assistant('msg-1', { finish: 'stop' }))
      expect(attempts).toBe(2)
      expect(publishedTurns(fake)).toEqual([['one', 'end_turn', false]])
    } finally { console.error = original }
    expect(logged.join('\n')).toContain('last turn publish failed')
  })

  it('publishes queued turns in order and collapses an in-flight repeat', async () => {
    let releaseFirst: (() => void) | undefined
    const { fake, hooks, message } = await setupTurns({
      'msg-1': [{ type: 'text', text: 'one' }],
      'msg-2': [{ type: 'text', text: 'two' }],
      'msg-3': [{ type: 'text', text: 'three' }],
    })
    let calls = 0
    fake.setLastTurn(async () => {
      calls++
      if (calls === 1) await new Promise<void>(resolve => { releaseFirst = resolve })
    })
    const first = turn(hooks, assistant('msg-1', { time: { created: 1, completed: 2 }, finish: 'stop' }))
    await flush()
    const repeat = turn(hooks, assistant('msg-1', { time: { created: 1, completed: 2 }, finish: 'stop' }))
    await flush()
    const second = turn(hooks, assistant('msg-2', { time: { created: 2, completed: 3 }, finish: 'stop' }))
    await flush()
    releaseFirst?.()
    await Promise.all([first, repeat, second])
    expect(publishedTurns(fake).map(entry => entry[0])).toEqual(['one', 'two'])
    await turn(hooks, assistant('msg-2', { time: { created: 2, completed: 3 }, finish: 'stop' }))
    expect(publishedTurns(fake).map(entry => entry[0])).toEqual(['one', 'two'])
    await turn(hooks, assistant('msg-3', { time: { created: 3, completed: 4 }, finish: 'stop' }))
    expect(publishedTurns(fake).map(entry => entry[0])).toEqual(['one', 'two', 'three'])
    void message
  })
})
