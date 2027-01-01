import type { ChildProcessWithoutNullStreams } from 'node:child_process'

export const BRIDGE_PROTOCOL_VERSION = 1
export type BridgeHost = 'pi' | 'opencode' | 'dsh'
export type BridgeClientState = 'new' | 'starting' | 'ready' | 'closing' | 'closed' | 'failed'

export interface BridgeInitParams {
  protocol_version: typeof BRIDGE_PROTOCOL_VERSION
  host: BridgeHost
  supervisor_socket?: string
  default_dir?: string
}

export interface BridgeInitResult {
  protocol_version: typeof BRIDGE_PROTOCOL_VERSION
  mode: 'host'
  host: BridgeHost
}

export interface BridgeToolCallResult {
  text: string
  structured?: unknown
  is_error: boolean
  error_code?: string
}

export interface BridgeSessionBindParams {
  session_id: string
  dir?: string
  label?: string
  start_inbound?: boolean
}

export interface BridgeSessionBindResult {
  run_id: string
  label: string
}

export type BridgeNotification = BridgeInboundAskNotification

export interface BridgeInboundAskNotification {
  jsonrpc: '2.0'
  method: 'inbound.ask'
  params: {
    session_id: string
    from_run_id: string
    sender?: string
    message_id: string
    message: string
    expects_reply: boolean
    answerable: boolean
  }
}

export interface BridgeClientOptions {
  host: BridgeHost
  binaryPath?: string
  supervisorSocket?: string
  defaultDir?: string
  noAutostart?: boolean
  idleTimeout?: string
  maxWait?: string
  launchWrapperPolicy?: string
  closeTimeoutMs?: number
  spawn?: (binary: string, args: string[]) => ChildProcessWithoutNullStreams
}

export class BridgeError extends Error {
  override name = 'BridgeError'
  constructor(message: string, readonly code?: number, readonly data?: unknown) {
    super(message)
  }
}

export class BridgeProtocolMismatchError extends BridgeError {
  override name = 'BridgeProtocolMismatchError'
  constructor(data: unknown) {
    super(`Unsupported avenor bridge protocol (expected v${BRIDGE_PROTOCOL_VERSION}). Upgrade avenor and the host package together, and check AVENOR_BIN.`, -32001, data)
  }
}
