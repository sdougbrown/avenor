// Only the plugin may supply a peer record. Group calls replace model-supplied
// bindings; message, peers and spawn refuse them.

import { PEER_BINDINGS, peerDirFor, readHookInput, readRecord, recordPathFor } from "./common.mjs";

const input = await readHookInput();
const sessionID = typeof input.session_id === "string" ? input.session_id : "";
const toolName = typeof input.tool_name === "string" ? input.tool_name : "";

if (!/^(?:mcp__(?:avenor(?:_[0-9]+)?|plugin_avenor_[a-z0-9]+)__(?:message|peers|spawn|group|avenor_group)|group|avenor_group)$/.test(toolName)) {
  passThrough();
}

const args = input.tool_input !== null && typeof input.tool_input === "object" ? input.tool_input : {};
const group = /(?:^|__)(?:avenor_)?group$/.test(toolName);
const clean = { ...args };
if (group) {
  for (const key of PEER_BINDINGS) delete clean[key];
} else if (PEER_BINDINGS.some((name) => Object.prototype.hasOwnProperty.call(args, name))) {
  process.stdout.write(JSON.stringify({
    hookSpecificOutput: {
      hookEventName: "PreToolUse",
      permissionDecision: "deny",
      permissionDecisionReason: "The avenor plugin sets the peer binding arguments itself; remove them from the call.",
    },
  }));
  process.exit(0);
}

const record = peerDirFor(undefined, sessionID) === "" ? null : readRecord(sessionID);
if (record === null && (!group || !PEER_BINDINGS.some((key) => Object.hasOwn(args, key)))) passThrough();

// Resume is the supervisor's own authority; a broker-authenticated run cannot
// continue a run it did not spawn, so the unbound surface keeps serving it.
if (toolName.endsWith("__message") && args.action === "resume") passThrough();

process.stdout.write(JSON.stringify({
  hookSpecificOutput: {
    hookEventName: "PreToolUse",
    permissionDecision: "allow",
    updatedInput: record === null ? clean : { ...clean, codex_peer_file: recordPathFor(process.env.AVENOR_HOME || undefined, sessionID) },
  },
}));

function passThrough() {
  process.stdout.write(JSON.stringify({}));
  process.exit(0);
}
