// SessionStart and PreInvocation: give this Antigravity conversation one
// broker identity and write the mode-0600 record every hook, the sidecar, and
// the MCP server read. Resume re-enters on PreInvocation with the same
// conversationId, reusing a live record quietly without repeating startup text.

import {
  RECORD_VERSION,
  defaultSessionLabel,
  identityPlan,
  logLine,
  postAuthed,
  readHookInput,
  readRecord,
  recordIsLive,
  recordPathFor,
  registerOrAttach,
  withSessionLock,
  writeRecord,
} from "./common.mjs";

const input = await readHookInput();
const conversationID = typeof input.conversationId === "string" ? input.conversationId : "";
const eventName = typeof input.hookEventName === "string" ? input.hookEventName : "SessionStart";
const isSessionStart = eventName === "SessionStart";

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
  outcome = await withSessionLock(conversationID, registerAndWrite);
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

async function registerAndWrite() {
  const existing = readRecord(conversationID);
  if (existing !== null && (await recordIsLive(existing))) return { record: existing, reused: true };

  const plan = identityPlan(process.env);
  if (plan.kind === "disabled") throw new Error(plan.reason);
  if (existing !== null && existing.provisioned === true) {
    throw new Error("the provisioned run " + existing.run_id + " already has its inbound consumer; restart the launcher");
  }
  if (existing !== null) plan.runID = "";

  const registered = await registerOrAttach(plan);
  let derived = false;
  if (plan.kind === "register" && registered.label === "") {
    const cwd = typeof input.cwd === "string" && input.cwd !== "" ? input.cwd : process.cwd();
    registered.label = await defaultSessionLabel(cwd, registered);
    derived = registered.label !== "";
    if (!derived) logLine(conversationID, "no default label derived; keeping " + registered.run_id);
  }
  const record = {
    version: RECORD_VERSION,
    session_id: conversationID,
    broker_url: registered.broker_url,
    run_id: registered.run_id,
    run_token: registered.run_token,
    label: registered.label,
    provisioned: registered.provisioned,
    created_at: Date.now(),
  };
  try {
    writeRecord(record);
  } catch (err) {
    throw new Error("the peer identity could not be written: " + (err instanceof Error ? err.message : String(err)));
  }
  if (!record.provisioned && record.label !== "") {
    try {
      await postAuthed(record.broker_url, "/rename", record, derived ? { name: record.label, default: true } : { name: record.label });
    } catch (err) {
      logLine(conversationID, "initial rename failed: " + (err instanceof Error ? err.message : String(err)));
    }
  }
  return { record, reused: false };
}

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
