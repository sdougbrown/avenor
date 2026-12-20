// Stop: drain queued inbound peer messages at the end of a normal turn when no
// App sidecar or CLI watcher holds poller.lock. Non-normal terminations
// (USER_CANCELED, ERROR, MAX_INVOCATIONS, etc.) mark the session idle without draining.

import {
  drainInbox,
  publishActivity,
  readHookInput,
  readRecord,
  recordPathFor,
} from "./common.mjs";

const input = await readHookInput();
const conversationID = typeof input.conversationId === "string" ? input.conversationId : "";
const reason = typeof input.terminationReason === "string" ? input.terminationReason : "";

const cwd = typeof input.cwd === "string" && input.cwd !== "" ? input.cwd : process.cwd();
if (conversationID === "" || recordPathFor(process.env.AVENOR_HOME || undefined, conversationID) === "") {
  emit({});
}

const record = readRecord(conversationID);
if (record === null) {
  emit({});
}

const { messages } = reason === "" || reason === "NO_TOOL_CALL"
  ? await drainInbox(conversationID, record, { force: true })
  : { messages: [] };
await publishActivity(record, messages.length > 0 ? "running" : "idle", cwd);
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
