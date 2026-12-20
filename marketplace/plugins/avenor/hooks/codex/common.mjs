// Shared state and transport for the Codex peer layer. Command hooks run as
// separate processes, so each session's identity lives in a mode-0600 record
// under the avenor home. Host-agnostic peer machinery lives in
// ../peer-common.mjs; this file binds it to "codex" and adds `codex queue`.

import { execFile } from "node:child_process";
import fs from "node:fs";
import path from "node:path";

import {
  PEER_BINDINGS,
  RECORD_VERSION,
  BrokerRefusal,
  acquirePidLock,
  appendUndelivered,
  asksDirForHost,
  avenorHome,
  defaultSessionLabelFor,
  framePeerMessage,
  getAuthed,
  identityPlanFor,
  logLineFor,
  peerDirForHost,
  peerRootFor,
  postAuthed,
  postJSON,
  processAlive,
  readClientConfig,
  readHookInput,
  readRecordFor,
  recordIsLive,
  recordPathForHost,
  registerAndWriteFor,
  registerOrAttachFor,
  releasePidLock,
  rememberAskFor,
  cachedRepoNameFor,
  sessionActivityFor,
  withSessionLockFor,
  writeRecordFor,
} from "../peer-common.mjs";

export {
  PEER_BINDINGS,
  RECORD_VERSION,
  BrokerRefusal,
  acquirePidLock,
  appendUndelivered,
  avenorHome,
  framePeerMessage,
  getAuthed,
  postAuthed,
  postJSON,
  processAlive,
  readHookInput,
  recordIsLive,
  releasePidLock,
};

export const QUEUE_TIMEOUT_MS = 20000;

const HOST = "codex";

export function sessionActivity(sessionID, status, cwd, repo) {
  return sessionActivityFor(HOST, sessionID, status, cwd, repo);
}

export function cachedRepoName(record, cwd, options) {
  return cachedRepoNameFor(HOST, record, cwd, options);
}

// publishActivity reports the thread's status and whether it waits on a
// permission prompt. It alone writes the wait marker, so PostToolUse can tell
// an answered prompt from an ordinary tool call without asking the broker.
export async function publishActivity(record, status, cwd, pendingPermission = false) {
  if (record.provisioned !== false) return;
  const marker = permissionWaitPath(record.session_id);
  if (marker !== "") {
    if (pendingPermission) fs.writeFileSync(marker, "", { mode: 0o600 });
    else fs.rmSync(marker, { force: true });
  }
  try {
    const result = await postAuthed(record.broker_url, "/heartbeat", record, {
      ...sessionActivity(record.session_id, status, cwd, await cachedRepoName(record, cwd)),
      pending_permission: pendingPermission,
    });
    if (!result.ok) logLine(record.session_id, "activity update refused: " + result.status);
  } catch (err) {
    logLine(record.session_id, "activity update failed: " + String(err));
  }
}

export function peerRoot(home = avenorHome()) {
  return peerRootFor(HOST, home);
}

export function peerDirFor(home, sessionID) {
  return peerDirForHost(HOST, home, sessionID);
}

export function permissionWaitPath(sessionID, home = avenorHome()) {
  const dir = peerDirFor(home, sessionID);
  return dir === "" ? "" : path.join(dir, "permission-wait");
}

export function recordPathFor(home, sessionID) {
  return recordPathForHost(HOST, home, sessionID);
}

export function asksDirFor(home, sessionID) {
  return asksDirForHost(HOST, home, sessionID);
}

export function readRecord(sessionID, home = avenorHome()) {
  return readRecordFor(HOST, sessionID, home);
}

export function writeRecord(record, home = avenorHome()) {
  return writeRecordFor(HOST, record, home);
}

export function logLine(sessionID, text, home = avenorHome()) {
  return logLineFor(HOST, sessionID, text, home);
}

export function identityPlan(env) {
  return identityPlanFor(env, {
    runtimeDisabledReason: "this Codex session belongs to an avenor-launched run; its launcher owns the peer identity (see #486 step 5)",
    clientConfig: readClientConfig(env),
  });
}

export function defaultSessionLabel(dir, record, git, fetchGet) {
  return defaultSessionLabelFor(HOST, dir, record, git, fetchGet);
}

export function registerOrAttach(plan, fetchPost) {
  return registerOrAttachFor(HOST, plan, fetchPost);
}

export function registerAndWrite(sessionID, { cwd, env } = {}) {
  return registerAndWriteFor(HOST, sessionID, {
    cwd,
    env,
    runtimeDisabledReason: "this Codex session belongs to an avenor-launched run; its launcher owns the peer identity (see #486 step 5)",
  });
}

export function withSessionLock(sessionID, fn) {
  return withSessionLockFor(HOST, sessionID, fn);
}

export function rememberAsk(sessionID, ask, home = avenorHome()) {
  return rememberAskFor(HOST, sessionID, ask, home);
}

/**
 * Wake a Codex thread with a peer message. `codex queue` accepts both the busy
 * and idle cases: Codex holds the message until the next safe point, and starts
 * a turn when the session is idle.
 */
export function queueMessage(sessionID, text, timeoutMs = QUEUE_TIMEOUT_MS) {
  const bin = process.env.AVENOR_CODEX_BIN || "codex";
  return new Promise((resolve) => {
    execFile(
      bin,
      ["queue", "--thread", sessionID, "--message", text],
      { timeout: timeoutMs, maxBuffer: 1024 * 1024 },
      (error, _stdout, stderr) => {
        if (error === null) {
          resolve({ ok: true, reason: "" });
          return;
        }
        const detail = (stderr || "").trim() || error.message;
        resolve({ ok: false, reason: detail });
      },
    );
  });
}

/** A queue failure that will never succeed on retry: the thread is gone. */
export function threadGone(reason) {
  const text = String(reason).toLowerCase();
  return text.includes("not found") || text.includes("no such") || text.includes("unknown thread") ||
    text.includes("unknown session");
}
