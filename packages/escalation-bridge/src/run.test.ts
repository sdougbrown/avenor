import { EventEmitter } from 'node:events'
import * as fs from 'node:fs'
import * as os from 'node:os'
import * as path from 'node:path'
import { pathToFileURL } from 'node:url'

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

  test('hooks SIGTERM/SIGINT to reap the child and removes listeners when settled', async () => {
    const beforeTerm = new Set(process.listeners('SIGTERM'))
    const beforeInt = new Set(process.listeners('SIGINT'))
    const child = new FakeChild()
    const { spawn } = recordSpawn(child)
    const promise = runBridge({ ...baseOptions(), binaryPath: '/fake/avenor', spawn })
    const addedTerm = process.listeners('SIGTERM').filter((listener) => !beforeTerm.has(listener))
    const addedInt = process.listeners('SIGINT').filter((listener) => !beforeInt.has(listener))
    expect(addedTerm).toHaveLength(1)
    expect(addedInt).toHaveLength(1)

    addedTerm[0]('SIGTERM')
    expect(child.kills).toEqual(['SIGTERM'])
    child.close(null, 'SIGTERM')
    expect(await promise).toBe(143)

    expect(process.listeners('SIGTERM').filter((listener) => !beforeTerm.has(listener))).toHaveLength(0)
    expect(process.listeners('SIGINT').filter((listener) => !beforeInt.has(listener))).toHaveLength(0)
  })

  test('forwards SIGINT received before spawn returns', async () => {
    const child = new FakeChild()
    const spawn: BridgeSpawn = () => {
      process.emit('SIGINT', 'SIGINT')
      return child
    }
    const promise = runBridge({ ...baseOptions(), binaryPath: '/fake/avenor', spawn })
    child.close(130)
    expect(await promise).toBe(130)
    expect(child.kills).toEqual(['SIGINT'])
  })

  test('kills the child on a second signal', async () => {
    const child = new FakeChild()
    const { spawn } = recordSpawn(child)
    const promise = runBridge({ ...baseOptions(), binaryPath: '/fake/avenor', spawn })
    process.emit('SIGINT', 'SIGINT')
    process.emit('SIGINT', 'SIGINT')
    expect(child.kills).toEqual(['SIGINT', 'SIGKILL'])
    child.close(null, 'SIGKILL')
    await promise
  })

  test('removes its listeners when spawn throws', async () => {
    const events = ['exit', 'SIGINT', 'SIGTERM']
    const before = events.map((event) => process.listenerCount(event))
    const spawn: BridgeSpawn = () => {
      throw new Error('EACCES')
    }
    await expect(
      runBridge({ ...baseOptions(), binaryPath: '/fake/avenor', spawn }),
    ).rejects.toThrow(/Install avenor/)
    expect(events.map((event) => process.listenerCount(event))).toEqual(before)
  })

  test('forwards SIGINT to the child and resolves 130', async () => {
    const beforeInt = new Set(process.listeners('SIGINT'))
    const child = new FakeChild()
    const { spawn } = recordSpawn(child)
    const promise = runBridge({ ...baseOptions(), binaryPath: '/fake/avenor', spawn })
    const addedInt = process.listeners('SIGINT').filter((listener) => !beforeInt.has(listener))
    expect(addedInt).toHaveLength(1)

    addedInt[0]('SIGINT')
    expect(child.kills).toEqual(['SIGINT'])
    child.close(null, 'SIGINT')
    expect(await promise).toBe(130)
    expect(process.listeners('SIGINT').filter((listener) => !beforeInt.has(listener))).toHaveLength(0)
  })

  test('repeated runBridge calls do not leak signal listeners', async () => {
    const baselineTerm = process.listenerCount('SIGTERM')
    const baselineInt = process.listenerCount('SIGINT')
    for (let i = 0; i < 3; i++) {
      const child = new FakeChild()
      const { spawn } = recordSpawn(child)
      const promise = runBridge({ ...baseOptions(), binaryPath: '/fake/avenor', spawn })
      expect(process.listenerCount('SIGTERM')).toBe(baselineTerm + 1)
      expect(process.listenerCount('SIGINT')).toBe(baselineInt + 1)
      child.close(0)
      expect(await promise).toBe(0)
      expect(process.listenerCount('SIGTERM')).toBe(baselineTerm)
      expect(process.listenerCount('SIGINT')).toBe(baselineInt)
    }
  })

  test('direct SIGTERM to the host process reaps the child', async () => {
    if (process.platform === 'win32') return
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'escalation-bridge-signal-'))
    const pidFile = path.join(dir, 'child.pid')
    const fakeBinary = path.join(dir, 'fake-avenor')
    fs.writeFileSync(fakeBinary, '#!/bin/sh\necho $$ > "$PIDFILE"\nwhile true; do sleep 0.05; done\n', {
      mode: 0o755,
    })
    const runner = path.join(dir, 'runner.ts')
    const indexUrl = pathToFileURL(path.join(import.meta.dir, 'index.ts')).href
    fs.writeFileSync(
      runner,
      'import { runBridge } from ' +
        JSON.stringify(indexUrl) +
        '\nawait runBridge(' +
        JSON.stringify({
          socketPath: path.join(dir, 'missing.sock'),
          workflowId: 'wf_1',
          webhookUrl: 'http://127.0.0.1:1/ask',
          decisionDir: path.join(dir, 'decisions'),
          templatePath: path.join(dir, 'template.json'),
          binaryPath: fakeBinary,
        }) +
        ')\n',
    )
    const proc = Bun.spawn({
      cmd: [process.execPath, runner],
      stdout: 'ignore',
      stderr: 'ignore',
      stdin: 'ignore',
      env: { ...process.env, PIDFILE: pidFile },
    })
    let childPid = 0
    try {
      for (let i = 0; i < 100; i++) {
        try {
          childPid = Number(fs.readFileSync(pidFile, 'utf8').trim())
          if (Number.isInteger(childPid) && childPid > 0) break
        } catch {
          // child has not started yet
        }
        await Bun.sleep(20)
      }
      expect(childPid).toBeGreaterThan(0)
      proc.kill('SIGTERM')
      await proc.exited
      let gone = false
      for (let i = 0; i < 50; i++) {
        try {
          process.kill(childPid, 0)
        } catch {
          gone = true
          break
        }
        await Bun.sleep(20)
      }
      expect(gone).toBe(true)
    } finally {
      try {
        proc.kill('SIGKILL')
      } catch {
        // already exited
      }
      if (childPid > 0) {
        try {
          process.kill(childPid, 'SIGKILL')
        } catch {
          // already reaped
        }
      }
      fs.rmSync(dir, { recursive: true, force: true })
    }
  }, 20_000)
})
