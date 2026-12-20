// SessionStart and UserPromptSubmit: give this Codex thread one broker identity
// and leave the record every other hook reads. Resume, clear and compaction
// re-enter here with the same thread id, so a live record is reused instead of
// registered twice; a fork arrives with a new id and mints its own peer.

import { gitRepoName } from "../peer-common.mjs";
import {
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

const input = await readHookInput();
const sessionID = typeof input.session_id === "string" ? input.session_id : "";
const source = typeof input.source === "string" ? input.source : "startup";
// Codex does not emit SessionStart for `codex resume`, so the same idempotent
// registration also runs before every prompt. A resumed thread re-arms there.
const prompted = input.hook_event_name === "UserPromptSubmit";
const eventName = prompted ? "UserPromptSubmit" : "SessionStart";
const cwd = typeof input.cwd === "string" && input.cwd !== "" ? input.cwd : process.cwd();

if (sessionID === "" || recordPathFor(process.env.AVENOR_HOME || undefined, sessionID) === "") {
  process.stdout.write(JSON.stringify({}));
  process.exit(0);
}

const before = readRecord(sessionID);
const activity = before !== null && before.provisioned === false && (prompted || source !== "compact")
  ? sessionActivity(before.session_id, prompted ? "running" : "idle", cwd, await gitRepoName(cwd))
  : undefined;
if (before !== null && (await recordIsLive(before, undefined, activity))) {
  await reuse(before, "reused", activity !== undefined);
}

let outcome;
try {
  outcome = await withSessionLock(sessionID, () => registerAndWrite(sessionID, { cwd }));
} catch (err) {
  disabled(err instanceof Error ? err.message : String(err));
}
if (outcome === undefined) {
  // Another invocation held the lock. It writes the record; report it if it is
  // there, and otherwise stay quiet rather than duplicate the registration.
  const recorded = readRecord(sessionID);
  if (recorded === null) {
    process.stdout.write(JSON.stringify({}));
    process.exit(0);
  }
  await reuse(recorded);
}
await reuse(outcome.record, outcome.reused ? "reused" : "registered");

async function reuse(record, how = "reused", activityPublished = false) {
  if (!activityPublished && (prompted || source !== "compact")) {
    await publishActivity(record, prompted ? "running" : "idle", cwd);
  }
  logLine(sessionID, "peer layer on (" + how + " run " + record.run_id + ", source " + source + ")");
  process.stdout.write(JSON.stringify(context(describe(record))));
  process.exit(0);
}

function disabled(reason) {
  logLine(sessionID, "peer layer off: " + reason);
  process.stdout.write(JSON.stringify(
    !prompted && source === "startup" ? { systemMessage: "avenor peer layer off: " + reason } : {},
  ));
  process.exit(0);
}

function describe(r) {
  const node = typeof r.node === "string" && r.node !== "" ? " on node `" + r.node + "`" : "";
  const name = typeof r.label === "string" && r.label !== "" ? r.label : r.run_id;
  return "this session is broker peer `" + name + "`" + node + " (run `" + r.run_id + "`). " +
    "Peers reach it with the avenor message tool; inbound peer messages arrive as Codex-queued turns.";
}

function context(text) {
  return { hookSpecificOutput: { hookEventName: eventName, additionalContext: "Avenor peer layer on: " + text } };
}
