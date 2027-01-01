// Pure, transport-independent DTO types shared by the host surfaces.

export type TerminalStatus = 'done' | 'failed' | 'timeout' | 'killed'

export type PromptMode = 'steer' | 'follow-up' | 'interrupt'

export type StatusView = 'lifecycle' | 'full'

export type MessageOutcome =
  | 'sent'
  | 'replied'
  | 'timed-out'
  | 'withdrawn'
  | 'edge-absent'
  | 'auth-rejected'
  | 'not-sent'
  | 'possibly-pending'
  | 'lost'
  | 'resumed'
  | 'renamed'
  | 'updated'
  | 'cleared'

import type { RunSnapshot, RunSnapshotView } from './run-reducer.js'
export type { RunChunkRole, RunPermissionOption, RunPermissionSummary, RunToolSummary } from './run-events.js'
export type { RunReducerLimits, RunTranscriptEntry, RunToolState, RunIdentity, RunSnapshot, RunSnapshotView } from './run-reducer.js'

export interface StatusResult {
  run_id: string
  label: string
  status: string
  runtime_id?: string
  phase?: string
  phase_label?: string
  pending_permission?: {
    request_id: string
    description: string
    options: Array<{ option_id: string; label: string; kind: string; requires_message?: boolean }>
  }
  session_id?: string
  stop_reason?: string
  roster_file?: string
  roster_entry?: string
  backend?: string
  agent?: string
  model?: string
  agent_profile?: string
  effective_backend?: string
  effective_agent?: string
  effective_model?: string
  dir?: string
  parent_id?: string
  children?: string[]
  pid?: number
  event_path?: string
  usage?: Record<string, unknown>
  latest_seq?: number
  final_output?: string
  final_output_truncated?: boolean
  runtime_output_available?: boolean
}

export interface StatusListResult {
  runs: StatusResult[]
  count: number
}

export interface ResultResult {
  run_id: string
  label: string
  status: string
  ready: boolean
  runtime_id?: string
  session_id?: string
  stop_reason?: string
  pending_permission?: StatusResult['pending_permission']
  output?: string
  output_truncated?: boolean
  output_event_path?: string
  timed_out?: boolean
}

export interface InspectResult {
  run_id: string
  label: string
  status: StatusResult
  snapshot: RunSnapshotView
  transcript: RunSnapshot['transcript']
  tools: RunSnapshot['tools']
  live_tools: RunSnapshot['live_tools']
  permissions: RunSnapshot['permissions']
  pending_permission?: RunSnapshot['pending_permission']
  final_output?: string
}

export interface SpawnToolArgs {
  agent?: string
  prompt?: string
  promptFile?: string
  label?: string
  dir?: string
  timeout?: string
  model?: string
  thinking?: string
  agentProfile?: string
  backend?: string
  persistSessions?: boolean
  messaging?: boolean
  delegation?: boolean
  rosterFile?: string
  rosterEntry?: string
  serverUrl?: string
  sessionId?: string
  supervisorId?: string
  parent_run_id?: string
}

export type GroupAction = 'list' | 'join' | 'leave' | 'post' | 'read' | 'update' | 'close'

export interface GroupConflict {
  code: 'version-conflict'
  current_version: number
  current_summary: string
  summary_updated_by?: string
  summary_updated_at?: number
}

interface GroupRow {
  name: string
  scope: string
  summary_version: number
  closed_at?: number
  post_count: number
}

interface GroupPost {
  seq: number
  from_conversation_id: string
  from_run_id: string
  body: string
  notified?: string[]
}

export interface GroupResult {
  action: GroupAction
  outcome: 'ok' | 'version_conflict'
  conflict?: GroupConflict
  groups?: Array<GroupRow & { member_count: number; summary_preview?: string }>
  has_more?: boolean
  next_cursor?: string
  partial?: boolean
  hub_error?: string
  group?: GroupRow & {
    summary?: string
    members?: Array<{
      conversation_id: string
      label?: string
      run_id?: string
      live: boolean
      role?: string
      working_on?: string
    }>
  }
  posts?: GroupPost[]
  next_seq?: number
  truncated?: boolean
  left?: boolean
  reason?: string
  post?: GroupPost
  notify_results?: Array<{ target: string; outcome: string }>
}

/** One peers `list` entry: the tool's projection of the broker's SessionInfo. */
export interface PeerRecord {
  run_id: string
  conversation_id?: string
  node_id?: string
  node?: string
  parent_conversation_id?: string
  has_parent?: boolean
  spawn_parents?: Record<string, { conversation_id: string; local?: boolean }>
  activity_at?: number
  last_seen?: number
  run_ids?: string[]
  tell_target?: string | null
  last_message_target?: string | null
  label?: string
  kind?: string
  status?: string
  backend?: string
  model?: string
  dir?: string
  repo?: string
  session_id?: string
  parent_run_id?: string
  pending_permission?: boolean
  /** The peer's self-published blurb; empty when it published none. */
  working_on?: string
  groups?: string[]
  /** Unix seconds the peer last published the blurb. */
  working_on_updated_at?: number
  /** Set by the router, never by the transport: the record is the caller's own session. */
  self?: boolean
}

export interface PeersRouterResult {
  action: 'list' | 'rename' | 'last' | 'update' | 'search'
  outcome?: MessageOutcome
  text: string
  peers: PeerRecord[]
  renamed?: { run_id: string; label: string; previous_label: string }
  updated?: { run_id: string; working_on: string }
  search?: {
    query: string
    repo: string
    harness: string
    node?: string
    matches: PeerRecord[]
  }
  matched_on?: Record<string, string>
  last?: {
    run_id: string
    runtime_id: string
    label: string
    final_output: string
    stop_reason: string
    final_output_truncated: boolean
  }
}
