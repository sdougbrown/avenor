// SessionEnd: record that the peer's turn-producing session is over. The
// background poller is cancelled by Codex, so this hook owns no process; it
// keeps the identity record so a later resume can reuse a still-live run.

import { logLine, postAuthed, publishActivity, readHookInput, readRecord, peerDirFor } from "./common.mjs";

const input = await readHookInput();
const sessionID = typeof input.session_id === "string" ? input.session_id : "";
if (peerDirFor(undefined, sessionID) === "") {
  process.stdout.write(JSON.stringify({}));
  process.exit(0);
}

const record = readRecord(sessionID);
// Stop and Interrupt end a turn; only SessionEnd ends the peer.
const turnOnly = input.hook_event_name === "Stop" || input.hook_event_name === "Interrupt";
if (turnOnly) {
  if (record !== null) {
    await publishActivity(record, "idle", input.cwd || process.cwd());
  }
  process.stdout.write(JSON.stringify({}));
  process.exit(0);
}
if (record !== null) {
  // Publish the ended state and finish the peer in parallel, so a slow
  // heartbeat cannot consume the whole hook budget before /finish is sent.
  const activity = publishActivity(record, "ended", input.cwd || process.cwd());
  const finish = postAuthed(record.broker_url, "/finish", record, {
    status: "ended",
    summary: "codex session ended",
  }).catch((err) => {
    logLine(sessionID, "finish failed: " + (err instanceof Error ? err.message : String(err)));
  });
  await Promise.allSettled([activity, finish]);
}
logLine(sessionID, "session ended");
process.stdout.write(JSON.stringify({}));
