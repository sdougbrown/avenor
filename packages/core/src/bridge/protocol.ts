import type { ChildProcessWithoutNullStreams } from 'node:child_process'
import type { RunSnapshotView, RunReducerLimits } from '../run-reducer.js'

export const BRIDGE_PROTOCOL_VERSION = 1
export type BridgeHost = 'pi' | 'opencode' | 'dsh'
export type BridgeClientState = 'new' | 'starting' | 'ready' | 'closing' | 'closed' | 'failed'

export interface BridgeInitParams {
  protocol_version: typeof BRIDGE_PROTOCOL_VERSION
  host: BridgeHost
  mode?: 'auto' | 'host' | 'child'
  subagent_env?: { broker_url: string; run_id: string; broker_token: string }
  top_level_broker_url?: string
  top_level_node_token?: string
  disable_top_level?: boolean
  supervisor_socket?: string
  default_dir?: string
  central?: false | { broker_url: string; node_token?: string }
}

export interface BridgeInitResult {
  protocol_version: typeof BRIDGE_PROTOCOL_VERSION
  mode: 'host' | 'child'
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
  native_session_id?: string
  start_inbound?: boolean
}

export interface BridgePublishResult {
  ok: boolean
  refused?: boolean
  message?: string
  error?: string
}

export interface BridgeSessionBindResult {
  supervisor_socket?: string
  run_id: string
  label: string
}

export interface BridgePublishParams {
  session_id?: string
  target?: 'bound' | 'central' | 'both'
}
export interface BridgeSessionActivityParams extends BridgePublishParams {
  dir?: string
  status: string
  pending_permission?: boolean
}
export interface BridgeSessionHarnessNameParams extends BridgePublishParams { title: string }
export interface BridgeSessionLastTurnParams extends BridgePublishParams {
  sequence: number
  final_output: string
  stop_reason: string
  truncated?: boolean
}
export interface BridgeInboundDeliveryFailedParams { session_id: string; message_id: string; reason: string }
export interface BridgeRunWatchParams {
  run_id: string
  supervisor_id?: string
  limits?: Partial<RunReducerLimits>
}
export type BridgeRunSnapshot = RunSnapshotView
export interface BridgeRunWatchResult { watch_id: string; snapshot: BridgeRunSnapshot }
export interface BridgeRunSnapshotNotification {
  jsonrpc: '2.0'
  method: 'run.snapshot'
  params: BridgeRunWatchResult & { run_id: string }
}
export interface BridgeRunClosedNotification {
  jsonrpc: '2.0'
  method: 'run.closed'
  params: { watch_id: string; run_id: string; reason: string; final_snapshot?: BridgeRunSnapshot; retryable: boolean }
}
export interface BridgeLifecycleNoticeNotification {
  jsonrpc: '2.0'
  method: 'lifecycle.notice'
  params: { session_id: string; message_id?: string; notice: { status: string; child_id: string; body: string }; raw_text: string }
}
export type BridgeNotification = BridgeNoticeNotification | BridgeInboundAskNotification
  | BridgeLifecycleNoticeNotification | BridgeRunSnapshotNotification | BridgeRunClosedNotification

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

export interface BridgeNoticeNotification {
  jsonrpc: '2.0'
  method: 'bridge.notice'
  params: { text?: string; session_id?: string; scope: string; code: string; message: string; terminal: boolean }
}

export interface BridgeClientOptions {
  host: BridgeHost
  binaryPath?: string
  mode?: BridgeInitParams['mode']
  subagentEnv?: BridgeInitParams['subagent_env']
  topLevelBrokerUrl?: string
  topLevelNodeToken?: string
  disableTopLevel?: boolean
  supervisorSocket?: string
  defaultDir?: string
  central?: BridgeInitParams['central']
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
