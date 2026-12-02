// SessionStart and PreInvocation: give this Antigravity conversation one
// broker identity and write the mode-0600 record every hook, the sidecar, and
// the MCP server read. Resume re-enters on PreInvocation with the same
// conversationId, reusing a live record quietly without repeating startup text.

import {
  logLine,
  readHookInput,
  readRecord,
  recordIsLive,
  recordPathFor,
  registerAndWrite,
  withSessionLock,
} from "./common.mjs";

const input = await readHookInput();
const conversationID = typeof input.conversationId === "string" ? input.conversationId : "";
const eventName = typeof input.hookEventName === "string" ? input.hookEventName : "SessionStart";
const isSessionStart = eventName === "SessionStart";
const cwd = typeof input.cwd === "string" && input.cwd !== "" ? input.cwd : process.cwd();

if (conversationID === "" || recordPathFor(process.env.AVENOR_HOME || undefined, conversationID) === "") {
  emit({});
}

const before = readRecord(conversationID);
if (before !== null && (await recordIsLive(before))) {
  if (isSessionStart) {
    logLine(conversationID, "peer layer on (reused run " + before.run_id + ", event " + eventName + ")");
    emit(startupStep(before));
  }
  emit({});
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
  emit(isSessionStart ? startupStep(recorded) : {});
}

logLine(conversationID, "peer layer on (" + (outcome.reused ? "reused" : "registered") + " run " + outcome.record.run_id + ", event " + eventName + ")");
emit(!outcome.reused || isSessionStart ? startupStep(outcome.record) : {});

function disabled(reason) {
  if (isSessionStart || (typeof process.env.AVENOR_BROKER_URL === "string" && process.env.AVENOR_BROKER_URL !== "")) {
    logLine(conversationID, "peer layer off: " + reason);
  }
  emit({});
}

function startupStep(record) {
  const name = typeof record.label === "string" && record.label !== "" ? record.label : record.run_id;
  return {
    injectSteps: [
      {
        systemMessage: {
          systemMessage: "Avenor peer layer on: this session is broker peer `" + name + "` (run `" + record.run_id + "`). " +
            "Peers reach it with the avenor message tool; inbound peer messages arrive automatically as push messages.",
        },
      },
    ],
  };
}

function emit(payload) {
  process.stdout.write(JSON.stringify(payload));
  process.exit(0);
}
