import * as fs from 'node:fs'
import * as os from 'node:os'
import * as path from 'node:path'

import { describe, expect, test } from 'bun:test'

const CLI = path.join(import.meta.dir, 'cli.ts')

interface CliRun {
  exitCode: number
  stdout: string
  stderr: string
}

function spawnCli(args: string[], env?: NodeJS.ProcessEnv): Promise<CliRun> {
  const proc = Bun.spawn({
    cmd: [process.execPath, CLI, ...args],
    stdout: 'pipe',
    stderr: 'pipe',
    stdin: 'ignore',
    env: env ?? process.env,
  })
  return Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]).then(([stdout, stderr, exitCode]) => ({ exitCode, stdout, stderr }))
}

function writeScript(dir: string, name: string, body: string): string {
  const script = path.join(dir, name)
  fs.writeFileSync(script, body, { mode: 0o755 })
  return script
}

const requiredFlags = [
  '--socket',
  '/tmp/bridge.sock',
  '--workflow-id',
  'wf_1',
  '--webhook-url',
  'http://127.0.0.1:1/ask',
  '--decision-dir',
  '/tmp/decisions',
  '--template',
  '/tmp/template.json',
]

describe('cli wrapper', () => {
  test('reports a missing binary with AVENOR_BIN guidance', async () => {
    const run = await spawnCli(['--socket', '/tmp/bridge.sock'], {
      ...process.env,
      AVENOR_BIN: '/tmp/nonexistent-avenor-binary-for-cli-test',
    })
    expect(run.exitCode).toBe(1)
    expect(run.stderr).toContain('AVENOR_BIN')
  })

  test('forwards argv to avenor escalation-bridge and exits with its code', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'escalation-bridge-cli-'))
    const script = writeScript(
      dir,
      'fake-avenor',
      '#!/bin/sh\nprintf "first:%s\\n" "$1"\nprintf "args:%s\\n" "$*"\nexit 7\n',
    )
    const run = await spawnCli(['--socket', '/tmp/s.sock', '--custom', 'value'], {
      ...process.env,
      AVENOR_BIN: script,
    })
    expect(run.exitCode).toBe(7)
    expect(run.stdout).toContain('first:escalation-bridge')
    expect(run.stdout).toContain('--socket /tmp/s.sock --custom value')
  })

  test('forwards SIGINT, waits for the child to exit 130, and leaves no orphan', async () => {
    if (process.platform === 'win32') return
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'escalation-bridge-cli-'))
    const pidFile = path.join(dir, 'child.pid')
    const script = writeScript(
      dir,
      'fake-avenor',
      '#!/bin/sh\n' +
        "trap 'echo interrupted; exit 130' INT\n" +
        "trap 'echo terminated; exit 130' TERM\n" +
        'echo $$ > "$PIDFILE"\n' +
        'echo ready\n' +
        'while true; do sleep 0.05; done\n',
    )
    const proc = Bun.spawn({
      cmd: [process.execPath, CLI, '--socket', '/tmp/s.sock'],
      stdout: 'pipe',
      stderr: 'ignore',
      stdin: 'ignore',
      env: { ...process.env, AVENOR_BIN: script, PIDFILE: pidFile },
    })
    const decoder = new TextDecoder()
    let stdout = ''
    const reader = proc.stdout.getReader()
    try {
      while (!stdout.includes('ready')) {
        const { value, done } = await reader.read()
        if (done) break
        stdout += decoder.decode(value)
      }
      const childPid = Number(fs.readFileSync(pidFile, 'utf8').trim())
      expect(Number.isInteger(childPid)).toBe(true)
      proc.kill('SIGINT')
      for (;;) {
        const { value, done } = await reader.read()
        if (done) break
        stdout += decoder.decode(value)
      }
      const exitCode = await proc.exited
      expect(exitCode).toBe(130)
      expect(stdout).toContain('interrupted')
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
      reader.releaseLock()
    }
  }, 20_000)
})

describe('real avenor binary', () => {
  test.skipIf(!process.env.AVENOR_BIN)(
    'validates strict durations through avenor escalation-bridge',
    async () => {
      const binary = path.resolve(process.env.AVENOR_BIN!)
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'escalation-bridge-real-'))
      const template = path.join(dir, 'template.json')
      fs.writeFileSync(template, JSON.stringify({ nodes: [] }))
      const env = { ...process.env, AVENOR_BIN: binary }
      const args = requiredFlags.map((arg) => (arg === '/tmp/template.json' ? template : arg))
      const bad = await spawnCli([...args, '--wait', '5'], env)
      expect(bad.exitCode).toBe(2)
      expect(bad.stderr).toContain('invalid duration')
      const missing = await spawnCli(['--socket', '/tmp/bridge.sock'], env)
      expect(missing.exitCode).toBe(2)
    },
  )

  test.skipIf(!process.env.AVENOR_BIN)(
    'runs the real bridge, forwards SIGINT, and exits 130',
    async () => {
      if (process.platform === 'win32') return
      const binary = path.resolve(process.env.AVENOR_BIN!)
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'escalation-bridge-real-'))
      const template = path.join(dir, 'template.json')
      fs.writeFileSync(template, JSON.stringify({ nodes: [] }))
      const proc = Bun.spawn({
        cmd: [
          process.execPath,
          CLI,
          '--socket',
          path.join(dir, 'missing.sock'),
          '--workflow-id',
          'wf_1',
          '--webhook-url',
          'http://127.0.0.1:1/ask',
          '--decision-dir',
          path.join(dir, 'decisions'),
          '--template',
          template,
        ],
        stdout: 'pipe',
        stderr: 'pipe',
        stdin: 'ignore',
        env: { ...process.env, AVENOR_BIN: binary },
      })
      const decoder = new TextDecoder()
      let stderr = ''
      const reader = proc.stderr.getReader()
      try {
        while (!stderr.includes('bridge: watching')) {
          const { value, done } = await reader.read()
          if (done) break
          stderr += decoder.decode(value)
        }
        expect(stderr).toContain('bridge: watching')
        proc.kill('SIGINT')
        for (;;) {
          const { value, done } = await reader.read()
          if (done) break
          stderr += decoder.decode(value)
        }
        expect(await proc.exited).toBe(130)
        expect(stderr).toContain('bridge: interrupted')
        expect(await new Response(proc.stdout).text()).toBe('')
      } finally {
        reader.releaseLock()
      }
    },
    30_000,
  )
})
