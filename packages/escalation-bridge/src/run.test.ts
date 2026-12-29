import { EventEmitter } from 'node:events'

import { describe, expect, test } from 'bun:test'

import { buildBridgeArgs, runBridge } from './index.js'
import type { BridgeChild, BridgeOptions, BridgeSpawn } from './index.js'

class FakeChild extends EventEmitter implements BridgeChild {
  exitCode: number | null = null
  pid = 12345
  kills: Array<NodeJS.Signals | number | undefined> = []

  kill(signal?: NodeJS.Signals | number): boolean {
    this.kills.push(signal)
    return true
  }

  close(code: number | null, signal: NodeJS.Signals | null = null): void {
    this.exitCode = code
    this.emit('close', code, signal)
  }
}

function baseOptions(): BridgeOptions {
  return {
    socketPath: '/tmp/s.sock',
    workflowId: 'wf_1',
    webhookUrl: 'http://127.0.0.1:1/ask',
    decisionDir: '/tmp/decisions',
    templatePath: '/tmp/template.json',
  }
}

function recordSpawn(child: FakeChild) {
  const calls: Array<{ command: string; args: readonly string[]; options: { stdio: 'inherit' } }> = []
  const spawn: BridgeSpawn = (command, args, options) => {
    calls.push({ command, args, options })
    return child
  }
  return { calls, spawn }
}

describe('buildBridgeArgs', () => {
  test('builds the required flags after the escalation-bridge subcommand', () => {
    expect(buildBridgeArgs(baseOptions())).toEqual([
      'escalation-bridge',
      '--socket',
      '/tmp/s.sock',
      '--workflow-id',
      'wf_1',
      '--webhook-url',
      'http://127.0.0.1:1/ask',
      '--decision-dir',
      '/tmp/decisions',
      '--template',
      '/tmp/template.json',
    ])
  })

  test('passes string duration flags through in order', () => {
    expect(
      buildBridgeArgs({ ...baseOptions(), wait: '10s', gateTimeout: '2m', poll: '5s' }),
    ).toEqual([
      'escalation-bridge',
      '--socket',
      '/tmp/s.sock',
      '--workflow-id',
      'wf_1',
      '--webhook-url',
      'http://127.0.0.1:1/ask',
      '--decision-dir',
      '/tmp/decisions',
      '--template',
      '/tmp/template.json',
      '--wait',
      '10s',
      '--gate-timeout',
      '2m',
      '--poll',
      '5s',
    ])
  })

  test('converts millisecond options to whole-second contract durations', () => {
    const args = buildBridgeArgs({
      ...baseOptions(),
      waitMs: 5000,
      gateTimeoutMs: 90_000,
      pollMs: 100,
    })
    expect(args.slice(-6)).toEqual([
      '--wait',
      '5s',
      '--gate-timeout',
      '90s',
      '--poll',
      '1s',
    ])
    const rounded = buildBridgeArgs({ ...baseOptions(), waitMs: 1500 })
    expect(rounded.slice(-2)).toEqual(['--wait', '2s'])
  })

  test('string duration wins when both spellings are supplied', () => {
    const args = buildBridgeArgs({ ...baseOptions(), wait: '45s', waitMs: 1000 })
    expect(args.slice(-2)).toEqual(['--wait', '45s'])
  })

  test('rejects invalid millisecond options', () => {
    for (const bad of [0, -1000, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => buildBridgeArgs({ ...baseOptions(), waitMs: bad })).toThrow(RangeError)
      expect(() => buildBridgeArgs({ ...baseOptions(), gateTimeoutMs: bad })).toThrow(RangeError)
      expect(() => buildBridgeArgs({ ...baseOptions(), pollMs: bad })).toThrow(RangeError)
    }
  })
})

describe('runBridge', () => {
  test('spawns avenor escalation-bridge with inheriting stdio and resolves its exit code', async () => {
    const child = new FakeChild()
    const { calls, spawn } = recordSpawn(child)
    const options = { ...baseOptions(), binaryPath: '/fake/avenor', spawn }
    const promise = runBridge(options)
    expect(calls).toHaveLength(1)
    expect(calls[0]).toEqual({
      command: '/fake/avenor',
      args: buildBridgeArgs(options),
      options: { stdio: 'inherit' },
    })
    child.close(0)
    expect(await promise).toBe(0)
  })

  test('resolves non-zero exit codes verbatim', async () => {
    for (const code of [1, 2, 130]) {
      const child = new FakeChild()
      const { spawn } = recordSpawn(child)
      const promise = runBridge({ ...baseOptions(), binaryPath: '/fake/avenor', spawn })
      child.close(code)
      expect(await promise).toBe(code)
    }
  })

  test('maps a child killed by SIGINT to 130', async () => {
    const child = new FakeChild()
    const { spawn } = recordSpawn(child)
    const promise = runBridge({ ...baseOptions(), binaryPath: '/fake/avenor', spawn })
    child.close(null, 'SIGINT')
    expect(await promise).toBe(130)
  })

  test('rejects with an actionable error when the avenor binary is missing', async () => {
    const previous = process.env.AVENOR_BIN
    try {
      process.env.AVENOR_BIN = '/tmp/nonexistent-avenor-binary-for-test'
      await expect(runBridge(baseOptions())).rejects.toThrow(/AVENOR_BIN/)
    } finally {
      if (previous === undefined) delete process.env.AVENOR_BIN
      else process.env.AVENOR_BIN = previous
    }
  })

  test('rejects with an actionable error when spawn fails', async () => {
    const child = new FakeChild()
    const { spawn } = recordSpawn(child)
    const promise = runBridge({ ...baseOptions(), binaryPath: '/fake/avenor', spawn })
    child.emit('error', new Error('ENOENT'))
    let caught: Error | undefined
    try {
      await promise
    } catch (err) {
      caught = err as Error
    }
    expect(caught).toBeDefined()
    expect(caught!.message).toContain('AVENOR_BIN')
    expect(caught!.message).toContain('/fake/avenor')
    expect(caught!.message).toContain('Install avenor')
  })

  test('forwards abort signal as SIGTERM and resolves the child exit code', async () => {
    const child = new FakeChild()
    const { spawn } = recordSpawn(child)
    const controller = new AbortController()
    const promise = runBridge({
      ...baseOptions(),
      binaryPath: '/fake/avenor',
      signal: controller.signal,
      spawn,
    })
    controller.abort()
    expect(child.kills).toEqual(['SIGTERM'])
    child.close(130)
    expect(await promise).toBe(130)
  })

  test('forwards an already-aborted signal immediately after spawn', async () => {
    const child = new FakeChild()
    const { spawn } = recordSpawn(child)
    const controller = new AbortController()
    controller.abort()
    const promise = runBridge({
      ...baseOptions(),
      binaryPath: '/fake/avenor',
      signal: controller.signal,
      spawn,
    })
    expect(child.kills).toEqual(['SIGTERM'])
    child.close(130)
    expect(await promise).toBe(130)
  })
})
