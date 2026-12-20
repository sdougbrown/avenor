// SessionStart and PreInvocation: give this Antigravity conversation one
// broker identity and write the mode-0600 record every hook, the sidecar, and
// the MCP server read. Resume re-enters on PreInvocation with the same
// conversationId, reusing a live record quietly without repeating startup text.
// When no App sidecar or CLI watcher holds poller.lock, PreInvocation also
// drains queued peer messages into injectSteps.

import { gitRepoName } from "../peer-common.mjs";
import { fileURLToPath } from "node:url";

import {
  drainInbox,
  isPollerActive,
  logLine,
  publishActivity,
  readHookInput,
  readRecord,
  recordIsLive,
  recordPathFor,
  registerAndWrite,
  sessionActivity,
  withSessionLock,
} from "./common.mjs";

const WATCH_SCRIPT = fileURLToPath(new URL("./watch.mjs", import.meta.url));

const input = await readHookInput();
const conversationID = typeof input.conversationId === "string" ? input.conversationId : "";
const eventName = typeof input.hookEventName === "string" ? input.hookEventName : "SessionStart";
const isSessionStart = eventName === "SessionStart";
const isPreInvocation = eventName === "PreInvocation";
const invocationNum = typeof input.invocationNum === "number" ? input.invocationNum : 0;
const cwd = typeof input.cwd === "string" && input.cwd !== "" ? input.cwd : process.cwd();

if (conversationID === "" || recordPathFor(process.env.AVENOR_HOME || undefined, conversationID) === "") {
  emit({});
}

const status = isPreInvocation ? "running" : "idle";
const before = readRecord(conversationID);
const activity = before?.provisioned === false ? sessionActivity(conversationID, status, cwd, await gitRepoName(cwd)) : undefined;
if (before !== null && (await recordIsLive(before, undefined, activity))) {
  if (isSessionStart) {
    logLine(conversationID, "peer layer on (reused run " + before.run_id + ", event " + eventName + ")");
    emit(stepsPayload([startupText(before)]));
  }
  const drained = isPreInvocation ? await drainMessages(before) : [];
  emit(stepsPayload(drained));
}

let outcome;
try {
  outcome = await withSessionLock(conversationID, () => registerAndWrite(conversationID, { cwd }));
} catch (err) {
  disabled(err instanceof Error ? err.message : String(err));
}
if (outcome === undefined) {
  const recorded = readRecord(conversationID);
  if (recorded === null) emit({});
  await publishActivity(recorded, status, cwd);
  const texts = [];
  if (isSessionStart) texts.push(startupText(recorded));
  if (isPreInvocation) texts.push(...(await drainMessages(recorded)));
  emit(stepsPayload(texts));
}

await publishActivity(outcome.record, status, cwd);
logLine(conversationID, "peer layer on (" + (outcome.reused ? "reused" : "registered") + " run " + outcome.record.run_id + ", event " + eventName + ")");
const texts = [];
if (!outcome.reused || isSessionStart) texts.push(startupText(outcome.record));
if (isPreInvocation) texts.push(...(await drainMessages(outcome.record)));
emit(stepsPayload(texts));

async function drainMessages(record) {
  const { messages } = await drainInbox(conversationID, record, { invocationNum });
  return messages;
}

function disabled(reason) {
  if (isSessionStart || (typeof process.env.AVENOR_BROKER_URL === "string" && process.env.AVENOR_BROKER_URL !== "")) {
    logLine(conversationID, "peer layer off: " + reason);
  }
  emit({});
}

function startupText(record) {
  const node = typeof record.node === "string" && record.node !== "" ? " on node `" + record.node + "`" : "";
  const name = typeof record.label === "string" && record.label !== "" ? record.label : record.run_id;
  if (isPollerActive(conversationID)) {
    return "Avenor peer layer on: this session is broker peer `" + name + "`" + node + " (run `" + record.run_id + "`). " +
      "Peers reach it with the avenor message tool; inbound peer messages arrive automatically as push messages.";
  }
  return "Avenor peer layer on: this session is broker peer `" + name + "`" + node + " (run `" + record.run_id + "`). " +
    "Peers reach it with the avenor message tool; inbound peer messages drain automatically on turns. " +
    "No Antigravity App sidecar is active; for live async wakeups while idle (such as delegated spawn completions), " +
    "run `node " + WATCH_SCRIPT + " --detach` once via run_command (outside the sandbox).";
}

function stepsPayload(texts) {
  if (texts.length === 0) return {};
  return {
    injectSteps: texts.map((text) => ({
      systemMessage: {
        systemMessage: text,
      },
    })),
  };
}

function emit(payload) {
  process.stdout.write(JSON.stringify(payload));
  process.exit(0);
}
