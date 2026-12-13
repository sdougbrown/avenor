// PreToolUse: bind Avenor's message, peers, and spawn tools to this Antigravity
// conversation's broker record. Refuses any call where the model supplied a
// peer binding argument, covering both `call_mcp_tool` and direct MCP names.

import {
  PEER_BINDINGS,
  isAvenorServerName,
  parseDirectAvenorTool,
  peerDirFor,
  readHookInput,
  readRecord,
  recordPathFor,
} from "./common.mjs";

const input = await readHookInput();
const conversationID = typeof input.conversationId === "string" ? input.conversationId : "";
const toolCall = input.toolCall !== null && typeof input.toolCall === "object" ? input.toolCall : {};
const toolName = typeof toolCall.name === "string" ? toolCall.name : "";
const rawArgs = toolCall.args !== null && typeof toolCall.args === "object" ? toolCall.args : {};

let isLazyWrapper = false;
let isAvenorCall = false;
let avenorTool = "";
let toolArgs = null;

if (toolName === "call_mcp_tool") {
  const serverName = typeof rawArgs.ServerName === "string" ? rawArgs.ServerName : "";
  const innerTool = typeof rawArgs.ToolName === "string" ? rawArgs.ToolName : "";
  if (isAvenorServerName(serverName)) {
    isAvenorCall = true;
    if (innerTool === "message" || innerTool === "peers" || innerTool === "spawn") {
      isLazyWrapper = true;
      avenorTool = innerTool;
      toolArgs = rawArgs.Arguments !== null && typeof rawArgs.Arguments === "object" ? rawArgs.Arguments : {};
    }
  }
} else {
  const direct = parseDirectAvenorTool(toolName);
  if (direct !== "") {
    isAvenorCall = true;
    avenorTool = direct;
    toolArgs = rawArgs;
  }
}

if (avenorTool === "" || toolArgs === null) {
  isAvenorCall ? allowUntouched() : passThrough();
}

if (PEER_BINDINGS.some((name) => Object.prototype.hasOwnProperty.call(toolArgs, name))) {
  emit({
    decision: "deny",
    reason: "The avenor plugin sets the peer binding arguments itself; remove them from the call.",
  });
}

if (peerDirFor(undefined, conversationID) === "") allowUntouched();

const record = readRecord(conversationID);
if (record === null) allowUntouched();

// Resume is the supervisor's own authority; a broker-authenticated run cannot
// continue a run it did not spawn, so the unbound surface keeps serving it.
if (avenorTool === "message" && toolArgs.action === "resume") allowUntouched();

const recordPath = recordPathFor(process.env.AVENOR_HOME || undefined, conversationID);
const overwrite = isLazyWrapper
  ? { Arguments: { ...toolArgs, agy_peer_file: recordPath } }
  : { agy_peer_file: recordPath };

emit({ decision: "allow", overwrite });

function allowUntouched() {
  emit({ decision: "allow" });
}

// Antigravity requires an explicit PreToolUse decision; an empty object denies
// the tool call. Defer non-Avenor call_mcp_tool calls to normal permissions.
function passThrough() {
  emit({ decision: "ask" });
}

function emit(payload) {
  process.stdout.write(JSON.stringify(payload));
  process.exit(0);
}
