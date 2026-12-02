// PreToolUse: bind the avenor message and peers tools to this Antigravity
// conversation's broker record, and refuse any call whose model supplied a
// host peer binding argument itself. Handles both Antigravity's lazy
// `call_mcp_tool` wrapper and direct MCP tool names.

import {
  isAvenorServerName,
  parseDirectAvenorTool,
  peerDirFor,
  readHookInput,
  readRecord,
  recordPathFor,
} from "./common.mjs";

// Every property the MCP server reads as a host's record path (peerHosts in
// internal/mcpserver/peer_record.go).
const PEER_BINDINGS = ["codex_peer_file", "claude_peer_file", "agy_peer_file"];

const input = await readHookInput();
const conversationID = typeof input.conversationId === "string" ? input.conversationId : "";
const toolCall = input.toolCall !== null && typeof input.toolCall === "object" ? input.toolCall : {};
const toolName = typeof toolCall.name === "string" ? toolCall.name : "";
const rawArgs = toolCall.args !== null && typeof toolCall.args === "object" ? toolCall.args : {};

let isLazyWrapper = false;
let avenorTool = "";
let toolArgs = null;

if (toolName === "call_mcp_tool") {
  const serverName = typeof rawArgs.ServerName === "string" ? rawArgs.ServerName : "";
  const innerTool = typeof rawArgs.ToolName === "string" ? rawArgs.ToolName : "";
  if (isAvenorServerName(serverName) && (innerTool === "message" || innerTool === "peers")) {
    isLazyWrapper = true;
    avenorTool = innerTool;
    toolArgs = rawArgs.Arguments !== null && typeof rawArgs.Arguments === "object" ? rawArgs.Arguments : {};
  }
} else {
  const direct = parseDirectAvenorTool(toolName);
  if (direct !== "") {
    avenorTool = direct;
    toolArgs = rawArgs;
  }
}

if (avenorTool === "" || toolArgs === null) {
  passThrough();
}

if (PEER_BINDINGS.some((name) => Object.prototype.hasOwnProperty.call(toolArgs, name))) {
  emit({
    decision: "deny",
    reason: "The avenor plugin sets the peer binding arguments itself; remove them from the call.",
  });
}

if (peerDirFor(undefined, conversationID) === "") passThrough();

const record = readRecord(conversationID);
if (record === null) passThrough();

// Resume is the supervisor's own authority; a broker-authenticated run cannot
// continue a run it did not spawn, so the unbound surface keeps serving it.
if (avenorTool === "message" && toolArgs.action === "resume") passThrough();

const recordPath = recordPathFor(process.env.AVENOR_HOME || undefined, conversationID);
const overwrite = isLazyWrapper
  ? { Arguments: { ...toolArgs, agy_peer_file: recordPath } }
  : { agy_peer_file: recordPath };

emit({ decision: "allow", overwrite });

function passThrough() {
  emit({});
}

function emit(payload) {
  process.stdout.write(JSON.stringify(payload));
  process.exit(0);
}
