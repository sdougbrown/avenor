import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { findAvenorBinary } from '../binary.js'
import {
  BRIDGE_PROTOCOL_VERSION, BridgeError, BridgeProtocolMismatchError,
  type BridgeClientOptions, type BridgeClientState, type BridgeInitParams,
  type BridgeInitResult, type BridgeNotification, type BridgeToolCallResult,
  type BridgePublishResult, type BridgeSessionBindParams, type BridgeSessionBindResult,
  type BridgeSessionActivityParams, type BridgeSessionHarnessNameParams, type BridgeSessionLastTurnParams,
  type BridgeInboundDeliveryFailedParams, type BridgeRunWatchParams, type BridgeRunWatchResult,
} from './protocol.js'

type Pending = {
  watchedRun?: string
  resolve: (value: unknown) => void
  reject: (error: unknown) => void
  cleanup: () => void
}
type Listener = (notification: BridgeNotification) => void
type CallOptions = { signal?: AbortSignal }

export class BridgeClient {
  private phase: BridgeClientState = 'new'
  private child?: ChildProcessWithoutNullStreams
  private startup?: Promise<BridgeInitResult>
  private closing?: Promise<void>
  private exited?: Promise<void>
  private nextId = 1
  private pending = new Map<number, Pending>()
  private watches = new Map<string, string>()
  private listeners = new Set<Listener>()
  private stderr = Buffer.alloc(0)
  private partial = ''

  constructor(private readonly options: BridgeClientOptions) {}

  get state(): BridgeClientState { return this.phase }

  start(): Promise<BridgeInitResult> {
    if (this.phase === 'new') {
      this.phase = 'starting'
      this.startup = this.initialize()
      return this.startup
    }
    if (this.startup && (this.phase === 'starting' || this.phase === 'ready')) return this.startup
    return Promise.reject(new BridgeError(`Bridge is ${this.phase}`))
  }

  private async initialize(): Promise<BridgeInitResult> {
    const o = this.options
    const args = ['bridge', '--host', o.host]
    if (o.supervisorSocket) args.push('--supervisor-socket', o.supervisorSocket)
    if (o.noAutostart) args.push('--no-autostart')
    if (o.idleTimeout) args.push('--idle-timeout', o.idleTimeout)
    if (o.maxWait) args.push('--max-wait', o.maxWait)
    if (o.launchWrapperPolicy) args.push('--mcp-launch-wrapper-policy', o.launchWrapperPolicy)
    const timer = setTimeout(() => this.fail('bridge.init timed out'), 10_000)
    try {
      const child = this.child = (o.spawn ?? spawn)(o.binaryPath ?? findAvenorBinary(), args)
      this.exited = new Promise(resolve => {
        child.once('close', (code, signal) => {
          this.child = undefined
          if (this.phase !== 'closing' || code !== 0 || this.partial) this.fail(`Bridge exited (${signal ?? code})`)
          else this.rejectAll(new BridgeError('Bridge closed'))
          resolve()
        })
      })
      const onError = (error: Error) => this.fail(error.message)
      child.on('error', onError)
      child.stdin.on('error', (error: Error) => {
        if (this.phase === 'closing' || this.phase === 'closed') return
        this.fail(error.message)
      })
      for (const stream of [child.stdout, child.stderr]) stream.on('error', onError)
      child.stderr.on('data', (chunk: Buffer) => {
        this.stderr = Buffer.from(Buffer.concat([this.stderr, chunk]).subarray(-8192))
      })
      child.stdout.setEncoding('utf8').on('data', (chunk: string) => this.read(chunk))
      const params: BridgeInitParams = {
        protocol_version: BRIDGE_PROTOCOL_VERSION, host: o.host,
        mode: o.mode, subagent_env: o.subagentEnv, disable_top_level: o.disableTopLevel,
        top_level_broker_url: o.topLevelBrokerUrl, top_level_node_token: o.topLevelNodeToken,
        supervisor_socket: o.supervisorSocket, default_dir: o.defaultDir, central: o.central,
      }
      const result = await this.request<BridgeInitResult>('bridge.init', params)
      if (result?.protocol_version !== BRIDGE_PROTOCOL_VERSION) throw new BridgeProtocolMismatchError(result)
      if ((result.mode !== 'host' && !(o.host === 'pi' && o.mode !== 'host' && result.mode === 'child')) || result.host !== o.host) throw new BridgeError('Invalid bridge.init response')
      if (this.phase !== 'starting') throw new BridgeError(`Bridge is ${this.phase}`)
      this.phase = 'ready'
      return result
    } catch (err) {
      if (this.phase === 'starting') this.fail(String(err))
      throw err
    } finally {
      clearTimeout(timer)
    }
  }

  call<T = unknown>(method: string, params: object = {}, { signal }: CallOptions = {}): Promise<T> {
    if (signal?.aborted) return Promise.reject(signal.reason)
    if (this.phase !== 'ready') return Promise.reject(new BridgeError(`Bridge is ${this.phase}`))
    return this.request(method, params, signal)
  }

  sessionBind(params: BridgeSessionBindParams, options?: CallOptions): Promise<BridgeSessionBindResult> {
    return this.call('session.bind', params, options)
  }

  async sessionUnbind(sessionId: string, options?: CallOptions): Promise<void> {
    await this.call('session.unbind', { session_id: sessionId }, options)
  }

  async sessionInbound(sessionId: string, active: boolean, options?: CallOptions): Promise<void> {
    await this.call('session.inbound', { session_id: sessionId, active }, options)
  }

  sessionActivity(params: BridgeSessionActivityParams, options?: CallOptions): Promise<BridgePublishResult> {
    return this.call('session.activity', params, options)
  }

  sessionHarnessName(params: BridgeSessionHarnessNameParams, options?: CallOptions): Promise<BridgePublishResult> {
    return this.call('session.harness_name', params, options)
  }

  sessionLastTurn(params: BridgeSessionLastTurnParams, options?: CallOptions): Promise<BridgePublishResult> {
    return this.call('session.last_turn', params, options)
  }

  inboundDeliveryFailed(params: BridgeInboundDeliveryFailedParams, options?: CallOptions): Promise<{ ok: true }> {
    return this.call('inbound.delivery_failed', params, options)
  }

  async nestedCounts(supervisorId?: string, options?: CallOptions): Promise<Record<string, number>> {
    const { counts } = await this.call<{ counts: Record<string, number> }>('supervisor.nested_counts', { supervisor_id: supervisorId }, options)
    return counts
  }

  runWatch(params: BridgeRunWatchParams, options?: CallOptions): Promise<BridgeRunWatchResult> {
    return this.call('run.watch', params, options)
  }

  runUnwatch(watchId: string, options?: CallOptions): Promise<{ ok: true }> {
    return this.call('run.unwatch', { watch_id: watchId }, options)
  }

  toolCall(tool: string, args: object = {}, options?: CallOptions & { sessionId?: string }): Promise<BridgeToolCallResult> {
    return this.call('tool.call', { tool, args, session_id: options?.sessionId }, options)
  }

  onNotification(listener: Listener): () => void {
    this.listeners.add(listener)
    return () => this.listeners.delete(listener)
  }

  private request<T>(method: string, params: object, signal?: AbortSignal): Promise<T> {
    const id = this.nextId++
    return new Promise<T>((resolve, reject) => {
      const line = JSON.stringify({ jsonrpc: '2.0', id, method, params })
      const abort = () => {
        this.take(id)?.reject(signal?.reason)
        if (this.phase === 'ready' || this.phase === 'starting') {
          this.write(JSON.stringify({ jsonrpc: '2.0', method: '$/cancelRequest', params: { id } }))
        }
      }
      this.pending.set(id, {
        watchedRun: method === 'run.watch' ? (params as BridgeRunWatchParams).run_id : undefined,
        resolve: value => resolve(value as T), reject,
        cleanup: () => signal?.removeEventListener('abort', abort),
      })
      signal?.addEventListener('abort', abort, { once: true })
      this.write(line)
    })
  }

  private write(line: string) {
    try { this.child!.stdin.write(line + '\n') }
    catch (err) { this.fail(String(err)) }
  }

  private take(id: number) {
    const call = this.pending.get(id)
    this.pending.delete(id)
    call?.cleanup()
    return call
  }

  private notify(msg: BridgeNotification) {
    if (msg.method === 'run.closed') this.watches.delete(msg.params.watch_id)
    // A watch response and its first update can share a stdout chunk. Let
    // the awaiting host install its watch id before delivering the update.
    const listeners = [...this.listeners]
    const dispatch = () => {
      for (const listener of listeners) {
        try { Promise.resolve(listener(msg)).catch(() => {}) } catch { /* isolate host listeners */ }
      }
    }
    if (msg.method === 'run.snapshot' || msg.method === 'run.closed') queueMicrotask(dispatch)
    else dispatch()
  }

  private read(chunk: string) {
    const lines = (this.partial + chunk).split('\n')
    this.partial = lines.pop()!
    for (const line of lines) {
      if (this.phase === 'failed') return
      let msg
      try { msg = JSON.parse(line) } catch { return this.fail('Invalid bridge JSON') }
      if (msg?.jsonrpc !== '2.0') return this.fail('Invalid bridge frame')
      if (typeof msg.method === 'string' && !('id' in msg)) {
        this.notify(msg)
        continue
      }
      const { id, error } = msg
      if (!Number.isSafeInteger(id) || 'method' in msg || ('result' in msg) === ('error' in msg) ||
          ('error' in msg && (!Number.isInteger(error?.code) || typeof error.message !== 'string'))) {
        return this.fail('Invalid bridge response')
      }
      const call = this.take(id)
      if (!call) {
        // The bridge may already have committed a locally cancelled watch.
        if (msg.result?.watch_id && msg.result.snapshot) void this.runUnwatch(msg.result.watch_id).catch(() => {})
        continue
      }
      if (call.watchedRun && !error && msg.result?.watch_id) {
        this.watches.set(msg.result.watch_id, call.watchedRun)
      }
      if (!error) call.resolve(msg.result)
      else if (error.code === -32001) call.reject(new BridgeProtocolMismatchError(error.data))
      else call.reject(new BridgeError(error.message, error.code, error.data))
    }
  }

  private rejectAll(error: BridgeError) {
    for (const id of this.pending.keys()) this.take(id)?.reject(error)
    for (const [watch_id, run_id] of this.watches) {
      this.notify({ jsonrpc: '2.0', method: 'run.closed', params: { watch_id, run_id, reason: 'bridge_disconnected', retryable: false } })
    }
    this.listeners.clear()
  }

  private fail(message: string) {
    if (this.phase === 'failed' || this.phase === 'closed') return
    this.phase = 'failed'
    this.rejectAll(new BridgeError(this.stderr.length ? `${message}\n${this.stderr.toString()}` : message))
    this.child?.kill('SIGKILL')
  }

  shutdown(): Promise<void> { return this.close() }

  close(): Promise<void> { return this.closing ??= this.finish() }

  private async finish() {
    const ready = this.phase === 'ready'
    if (this.phase !== 'failed') this.phase = 'closing'
    if (this.child) {
      let timer: ReturnType<typeof setTimeout>
      const timeout = new Promise<void>(resolve => {
        timer = setTimeout(() => {
          this.fail('Bridge shutdown timed out')
          resolve()
        }, this.options.closeTimeoutMs ?? 5000)
      })
      try {
        if (ready) {
          const ack = await this.request<{ ok: true }>('bridge.shutdown', {})
          if (!ack?.ok) this.fail('Invalid bridge.shutdown response')
        }
        this.child?.stdin.end()
      } catch (err) {
        if (this.phase === 'closing' && !this.child) {
          // A clean exit-0 close raced the shutdown response; treat as clean close.
        } else {
          this.fail(String(err))
        }
      }
      await Promise.race([this.exited, timeout])
      clearTimeout(timer!)
    }
    this.rejectAll(new BridgeError('Bridge closed'))
    if (this.phase !== 'failed') this.phase = 'closed'
  }
}
