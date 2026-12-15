// PermissionRequest and PostToolUse: report a thread that waits on an approval
// prompt, and clear the wait once the approved tool has run. Either hook only
// observes; Codex keeps the decision with the person at the prompt. A denied
// prompt clears at the turn's Stop, or at the next prompt's UserPromptSubmit.

import fs from "node:fs";

import { permissionWaitPath, publishActivity, readHookInput, readRecord } from "./common.mjs";

const input = await readHookInput();
const sessionID = typeof input.session_id === "string" ? input.session_id : "";
const cwd = typeof input.cwd === "string" && input.cwd !== "" ? input.cwd : process.cwd();
const asked = input.hook_event_name === "PermissionRequest";
const marker = permissionWaitPath(sessionID);

if (marker !== "" && (asked || fs.existsSync(marker))) {
  const record = readRecord(sessionID);
  if (record !== null) await publishActivity(record, "running", cwd, asked);
}
process.stdout.write(JSON.stringify({}));
