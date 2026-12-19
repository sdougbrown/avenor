// Stop: drain queued inbound peer messages at the end of a normal turn when no
// App sidecar or CLI watcher holds poller.lock. Non-normal terminations
// (USER_CANCELED, ERROR, MAX_INVOCATIONS, etc.) pass through untouched.

import {
  drainInbox,
  readHookInput,
  readRecord,
  recordPathFor,
} from "./common.mjs";

const input = await readHookInput();
const conversationID = typeof input.conversationId === "string" ? input.conversationId : "";
const reason = typeof input.terminationReason === "string" ? input.terminationReason : "";

if (reason !== "" && reason !== "NO_TOOL_CALL") {
  emit({});
}
if (conversationID === "" || recordPathFor(process.env.AVENOR_HOME || undefined, conversationID) === "") {
  emit({});
}

const record = readRecord(conversationID);
if (record === null) {
  emit({});
}

const { messages } = await drainInbox(conversationID, record, { force: true });
if (messages.length === 0) {
  emit({});
}

emit({
  decision: "continue",
  reason: messages.join("\n\n"),
});

function emit(payload) {
  process.stdout.write(JSON.stringify(payload));
  process.exit(0);
}
