export { findAvenorBinary } from './binary.js'
export { BridgeClient } from './bridge/client.js'
export * from './bridge/protocol.js'
export { openRunWatch } from './bridge/watch.js'
export { extractPendingPermission } from './permission.js'
export { extractEventText } from './run-events.js'
export { DEFAULT_RUN_REDUCER_LIMITS, RunReducer } from './run-reducer.js'
export { getInstallDir, getVersion, installerBinaryPath } from './install-path.js'

export {
  isTerminalStatus,
  parsePromptMode,
  PROMPT_MODES,
  SUPERVISOR_RUN_ID,
} from './format.js'
export type {
  GroupAction,
  GroupConflict,
  GroupResult,
  InspectResult,
  MessageOutcome,
  PeerRecord,
  PeersRouterResult,
  PromptMode,
  ResultResult,
  RunChunkRole,
  RunIdentity,
  RunPermissionOption,
  RunPermissionSummary,
  RunReducerLimits,
  RunSnapshot,
  RunSnapshotView,
  RunToolState,
  RunToolSummary,
  RunTranscriptEntry,
  SpawnToolArgs,
  StatusListResult,
  StatusResult,
  StatusView,
  TerminalStatus,
} from './types.js'

export {
  boundFinalOutput,
  boundedRunes,
  extractTurnText,
  MAX_FINAL_OUTPUT_RUNES,
  normalizeTurnStopReason,
  PEER_MESSAGE_NOTICE,
  renderLast,
} from './messaging-text.js'
export { sanitize, quote, substitute } from './text.js'
export {
  LIFECYCLE_PREFIX,
  codeFence,
  noticeOutput,
  parseLifecycleNotice,
  sanitizeNoticeText,
} from './lifecycle-notice.js'
export type { LifecycleNotice } from './lifecycle-notice.js'
export {
  formatInboundAskBody,
  inboundAskDisplay,
  isValidBrokerSessionId,
  parseControlMessage,
} from './broker-frame.js'
export type {
  InboundAskBodyOptions,
  InboundAskDisplay,
  PeerAsk,
} from './broker-frame.js'

export {
  ToolError,
  UNTRUSTED_INSTRUCTION,
  peersDetails,
  renderPeerList,
  renderPeerMatches,
} from './peer-format.js'
export { prepareGroupArguments, renderGroup } from './group-format.js'

export {
  spawnFieldDescription,
  spawnFieldEnum,
  spawnFieldNames,
  spawnFieldProperties,
  spawnSurfaceFields,
  THINKING_LEVELS,
} from './spawn-schema.js'
export type { SpawnSurface, ThinkingLevel } from './spawn-schema.js'
export { validateSpawnSelection } from './spawn-selection.js'
export type { SpawnSelectionInput } from './spawn-selection.js'
