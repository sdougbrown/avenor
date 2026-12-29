import { spawn as nodeSpawn } from 'node:child_process'

import { findAvenorBinary } from '@dougbots/avenor-core'

/** Minimal child-process surface the wrapper needs; tests can supply a fake. */
export interface BridgeChild {
  once(event: string, listener: (...args: any[]) => void): unknown
  on(event: string, listener: (...args: any[]) => void): unknown
  kill(signal?: NodeJS.Signals | number): boolean
  exitCode: number | null
  pid?: number
}

/** Spawn function seam for unit tests. */
export type BridgeSpawn = (
  command: string,
  args: ReadonlyArray<string>,
  options: { stdio: 'inherit' },
) => BridgeChild

/** Options for the Go-backed escalation bridge wrapper. */
export interface BridgeOptions {
  /** Avenor stable control socket path. */
  socketPath: string
  workflowId: string
  /** Transport endpoint the question payload is POSTed to. */
  webhookUrl: string
  /** Directory the transport writes decision files into. */
  decisionDir: string
  /** Template JSON the workflow was instantiated from. */
  templatePath: string
  /** workflow.wait timeout per tick (e.g. '30s'); overrides waitMs. */
  wait?: string
  /** workflow.wait timeout per tick in milliseconds (rounded up to whole seconds). */
  waitMs?: number
  /** Max wait per asked gate before re-asking (e.g. '15m'); overrides gateTimeoutMs. */
  gateTimeout?: string
  /** Max wait per asked gate in milliseconds (rounded up to whole seconds). */
  gateTimeoutMs?: number
  /** Decision-file poll interval (e.g. '2s'); overrides pollMs. */
  poll?: string
  /** Decision-file poll interval in milliseconds (rounded up to whole seconds). */
  pollMs?: number
  /** Override the avenor binary path; defaults to findAvenorBinary(). */
  binaryPath?: string
  /** Abort signal that terminates the child bridge process. */
  signal?: AbortSignal
  /** Spawn implementation for unit tests. */
  spawn?: BridgeSpawn
}

function durationFromMs(ms: number, name: string): string {
  if (!Number.isFinite(ms) || !Number.isInteger(ms) || ms <= 0) {
    throw new RangeError(`${name} must be a positive whole number of milliseconds`)
  }
  return `${Math.ceil(ms / 1000)}s`
}

/**
 * Build the argv passed to the avenor binary for one bridge invocation:
 * ['escalation-bridge', flags...]. Optional duration flags are omitted when
 * unset so the Go CLI applies its own defaults.
 */
export function buildBridgeArgs(options: BridgeOptions): string[] {
  const args = [
    'escalation-bridge',
    '--socket',
    options.socketPath,
    '--workflow-id',
    options.workflowId,
    '--webhook-url',
    options.webhookUrl,
    '--decision-dir',
    options.decisionDir,
    '--template',
    options.templatePath,
  ]
  const wait = options.wait ?? (options.waitMs !== undefined ? durationFromMs(options.waitMs, 'waitMs') : undefined)
  const gateTimeout =
    options.gateTimeout ??
    (options.gateTimeoutMs !== undefined ? durationFromMs(options.gateTimeoutMs, 'gateTimeoutMs') : undefined)
  const poll = options.poll ?? (options.pollMs !== undefined ? durationFromMs(options.pollMs, 'pollMs') : undefined)
  if (wait !== undefined) args.push('--wait', wait)
  if (gateTimeout !== undefined) args.push('--gate-timeout', gateTimeout)
  if (poll !== undefined) args.push('--poll', poll)
  return args
}

function actionableSpawnError(binary: string, cause: unknown): Error {
  const detail = cause instanceof Error ? cause.message : String(cause)
  return new Error(
    `failed to start avenor escalation-bridge (${binary}): ${detail}. ` +
      'Install avenor with `curl -fsSL https://avenor.douggo.com/install.sh | sh`, ' +
      "set AVENOR_BIN=/path/to/avenor, or ensure 'avenor' is on PATH.",
  )
}

function signalExitCode(signal: NodeJS.Signals): number {
  if (signal === 'SIGINT') return 130
  if (signal === 'SIGTERM') return 143
  return 1
}

function spawnAdapter(): BridgeSpawn {
  return nodeSpawn as unknown as BridgeSpawn
}

/**
 * Spawn `avenor escalation-bridge` for the given options and resolve with the
 * child's exit code. Missing binaries and spawn failures reject with an
 * actionable error naming AVENOR_BIN and installation.
 */
export async function runBridge(options: BridgeOptions): Promise<number> {
  const binary = options.binaryPath ?? findAvenorBinary()
  const args = buildBridgeArgs(options)
  const spawn = options.spawn ?? spawnAdapter()
  return await new Promise<number>((resolve, reject) => {
    let child: BridgeChild
    try {
      child = spawn(binary, args, { stdio: 'inherit' })
    } catch (err) {
      reject(actionableSpawnError(binary, err))
      return
    }
    let settled = false
    let forwarded: NodeJS.Signals | null = null
    const forward = (signal: NodeJS.Signals) => {
      if (forwarded !== null) {
        if (child.exitCode === null) child.kill('SIGKILL')
        return
      }
      forwarded = signal
      if (child.exitCode === null) child.kill(signal)
    }
    const onSigint = () => forward('SIGINT')
    const onSigterm = () => forward('SIGTERM')
    const onProcessExit = () => {
      if (child.exitCode === null) child.kill('SIGTERM')
    }
    const onAbort = () => {
      if (child.exitCode === null) child.kill('SIGTERM')
    }
    const cleanup = () => {
      process.removeListener('exit', onProcessExit)
      process.removeListener('SIGINT', onSigint)
      process.removeListener('SIGTERM', onSigterm)
      options.signal?.removeEventListener('abort', onAbort)
    }
    process.once('exit', onProcessExit)
    process.on('SIGINT', onSigint)
    process.on('SIGTERM', onSigterm)
    if (options.signal) {
      if (options.signal.aborted) onAbort()
      else options.signal.addEventListener('abort', onAbort, { once: true })
    }
    child.once('error', (err: Error) => {
      if (settled) return
      settled = true
      cleanup()
      reject(actionableSpawnError(binary, err))
    })
    child.once('close', (code: number | null, exitSignal: NodeJS.Signals | null) => {
      if (settled) return
      settled = true
      cleanup()
      if (code !== null) {
        resolve(code)
        return
      }
      resolve(exitSignal ? signalExitCode(exitSignal) : 1)
    })
  })
}

/**
 * Forward argv to `avenor escalation-bridge`, inheriting stdio, forwarding
 * SIGINT/SIGTERM to the child, and waiting for the child to be reaped before
 * resolving with its exit code (130 on SIGINT).
 */
export async function runBridgeCli(argv: string[] = process.argv.slice(2)): Promise<number> {
  const binary = findAvenorBinary()
  const args = ['escalation-bridge', ...argv]
  const spawn = spawnAdapter()
  return await new Promise<number>((resolve, reject) => {
    let child: BridgeChild
    try {
      child = spawn(binary, args, { stdio: 'inherit' })
    } catch (err) {
      reject(actionableSpawnError(binary, err))
      return
    }
    let settled = false
    let forwarded: NodeJS.Signals | null = null
    const forward = (signal: NodeJS.Signals) => {
      if (forwarded !== null) {
        if (child.exitCode === null) child.kill('SIGKILL')
        return
      }
      forwarded = signal
      if (child.exitCode === null) child.kill(signal)
    }
    const onSigint = () => forward('SIGINT')
    const onSigterm = () => forward('SIGTERM')
    const onProcessExit = () => {
      if (child.exitCode === null) child.kill('SIGTERM')
    }
    process.on('SIGINT', onSigint)
    process.on('SIGTERM', onSigterm)
    process.once('exit', onProcessExit)
    const cleanup = () => {
      process.removeListener('SIGINT', onSigint)
      process.removeListener('SIGTERM', onSigterm)
      process.removeListener('exit', onProcessExit)
    }
    child.once('error', (err: Error) => {
      if (settled) return
      settled = true
      cleanup()
      reject(actionableSpawnError(binary, err))
    })
    child.once('close', (code: number | null, exitSignal: NodeJS.Signals | null) => {
      if (settled) return
      settled = true
      cleanup()
      if (code !== null) {
        resolve(code)
        return
      }
      if (forwarded === 'SIGINT' || exitSignal === 'SIGINT') {
        resolve(130)
        return
      }
      resolve(exitSignal ? signalExitCode(exitSignal) : 1)
    })
  })
}
