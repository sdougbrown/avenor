// Shared state and Antigravity delivery helpers for the agy peer layer.
// Host-agnostic broker registration, framing and locking live in
// ../peer-common.mjs; this file binds them to the "agy" host and adds
// push delivery through `agy agentapi send-message`.

import fs from "node:fs";
import path from "node:path";
import { execFile } from "node:child_process";

import { parseControlMessage } from "../wire.js";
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
  readPidLock,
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
  readPidLock,
  recordIsLive,
  releasePidLock,
};

export const DELIVER_TIMEOUT_MS = 20000;
export const LIVENESS_TIMEOUT_MS = 5000;
export const HOOK_DRAIN_TIMEOUT_MS = 4000;

const HOST = "agy";

export function peerRoot(home = avenorHome()) {
  return peerRootFor(HOST, home);
}

export function peerDirFor(home, conversationID) {
  return peerDirForHost(HOST, home, conversationID);
}

export function recordPathFor(home, conversationID) {
  return recordPathForHost(HOST, home, conversationID);
}

export function asksDirFor(home, conversationID) {
  return asksDirForHost(HOST, home, conversationID);
}

export function readRecord(conversationID, home = avenorHome()) {
  return readRecordFor(HOST, conversationID, home);
}

export function writeRecord(record, home = avenorHome()) {
  return writeRecordFor(HOST, record, home);
}

export function logLine(conversationID, text, home = avenorHome()) {
  return logLineFor(HOST, conversationID, text, home);
}

export function sessionActivity(conversationID, status, cwd, repo) {
  return sessionActivityFor(HOST, conversationID, status, cwd, repo);
}

export function cachedRepoName(record, cwd, options) {
  return cachedRepoNameFor(HOST, record, cwd, options);
}

export async function publishActivity(record, status, cwd, pendingPermission = false, fetchPost = postAuthed) {
  if (record === null || typeof record !== "object" || record.provisioned !== false ||
      typeof record.session_id !== "string" || record.session_id === "") return;
  try {
    const result = await fetchPost(record.broker_url, "/heartbeat", record, {
      ...sessionActivity(record.session_id, status, cwd, await cachedRepoName(record, cwd)), pending_permission: pendingPermission,
    });
    if (!result.ok) logLine(record.session_id, "activity update refused: " + result.status);
  } catch (err) {
    logLine(record.session_id, "activity update failed: " + String(err));
  }
}

export function identityPlan(env) {
  return identityPlanFor(env, {
    runtimeDisabledReason: "this Antigravity session belongs to an avenor-launched run; its launcher owns the peer identity",
    clientConfig: readClientConfig(env),
  });
}

export function defaultSessionLabel(dir, record, git, fetchGet) {
  return defaultSessionLabelFor(HOST, dir, record, git, fetchGet);
}

export function registerOrAttach(plan, fetchPost) {
  return registerOrAttachFor(HOST, plan, fetchPost);
}

export function registerAndWrite(conversationID, { cwd, env } = {}) {
  return registerAndWriteFor(HOST, conversationID, {
    cwd,
    env,
    runtimeDisabledReason: "this Antigravity session belongs to an avenor-launched run; its launcher owns the peer identity",
  });
}

export function withSessionLock(conversationID, fn, home = avenorHome()) {
  return withSessionLockFor(HOST, conversationID, fn, home);
}

export function rememberAsk(conversationID, ask, home = avenorHome()) {
  return rememberAskFor(HOST, conversationID, ask, home);
}

/** PID of the live sidecar or CLI watcher holding `poller.lock`, or 0. */
export function pollerPid(conversationID, home = avenorHome()) {
  const dir = peerDirFor(home, conversationID);
  return dir === "" ? 0 : readPidLock(dir, "poller.lock");
}

/** Whether a sidecar or CLI watcher actively polls this conversation's inbox. */
export function isPollerActive(conversationID, home = avenorHome()) {
  return pollerPid(conversationID, home) > 0;
}

function drainStatePath(conversationID, home) {
  const dir = peerDirFor(home, conversationID);
  return dir === "" ? "" : path.join(dir, "drain-state.json");
}

function readBrokerNowait(conversationID, brokerURL, home) {
  const file = drainStatePath(conversationID, home);
  if (file === "") return false;
  try {
    const parsed = JSON.parse(fs.readFileSync(file, "utf8"));
    return parsed !== null && typeof parsed === "object" &&
      parsed.broker_url === brokerURL && parsed.nowait === true;
  } catch {
    return false;
  }
}

function writeBrokerNowait(conversationID, brokerURL, nowait, home) {
  const dir = peerDirFor(home, conversationID);
  const file = drainStatePath(conversationID, home);
  if (dir === "" || file === "") return;
  try {
    fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
    const tmp = file + ".tmp-" + process.pid;
    fs.writeFileSync(tmp, JSON.stringify({ broker_url: brokerURL, nowait: Boolean(nowait) }) + "\n", { mode: 0o600 });
    fs.renameSync(tmp, file);
  } catch {
    // Capability cache is best effort.
  }
}

/**
 * Drain queued inbound peer messages during a synchronous hook (PreInvocation
 * or Stop) when no App sidecar or CLI watcher holds `poller.lock`.
 *
 * Uses `nowait: true` so upgraded brokers answer immediately when empty. For
 * mid-turn PreInvocation calls (`invocationNum > 0`), drains only after the
 * broker advertises `Avenor-Poll-Nowait: 1`, avoiding a 2s wait per tool call
 * against older hubs.
 */
export async function drainInbox(conversationID, record, {
  home = avenorHome(),
  fetchPost = postAuthed,
  invocationNum = 0,
  force = false,
  timeoutMs = HOOK_DRAIN_TIMEOUT_MS,
} = {}) {
  if (!conversationID || record === null || typeof record !== "object") {
    return { messages: [], skipped: "no-record" };
  }
  if (isPollerActive(conversationID, home)) {
    return { messages: [], skipped: "poller-active" };
  }
  const midTurn = typeof invocationNum === "number" && Number.isFinite(invocationNum) && invocationNum > 0;
  if (!force && midTurn && !readBrokerNowait(conversationID, record.broker_url, home)) {
    return { messages: [], skipped: "no-nowait" };
  }
  let answer;
  try {
    answer = await fetchPost(
      record.broker_url,
      "/poll-control",
      record,
      { agent_only: true, nowait: true },
      timeoutMs,
    );
  } catch {
    return { messages: [], skipped: "error" };
  }
  if (!answer) return { messages: [], skipped: "error" };
  if (answer.status === 409) return { messages: [], skipped: "duplicate-consumer" };
  if (!answer.ok) return { messages: [], skipped: "http-" + answer.status };

  const headerVal = typeof answer.headers?.get === "function"
    ? answer.headers.get("avenor-poll-nowait")
    : answer.headers?.["avenor-poll-nowait"] ?? answer.headers?.["Avenor-Poll-Nowait"];
  writeBrokerNowait(conversationID, record.broker_url, headerVal === "1", home);

  const rows = Array.isArray(answer.body) ? answer.body : [];
  const messages = [];
  for (const row of rows) {
    const ask = parseControlMessage(row);
    if (ask === null) continue;
    if (ask.expectsReply && ask.messageId !== "") rememberAsk(conversationID, ask, home);
    messages.push(framePeerMessage(ask));
  }
  return { messages, skipped: "" };
}

/** Resolve the `agy` binary used for `agentapi` subcommands. */
export function agentapiBin(env = process.env) {
  if (typeof env.AVENOR_AGY_BIN === "string" && env.AVENOR_AGY_BIN !== "") {
    return env.AVENOR_AGY_BIN;
  }
  if (typeof env.ANTIGRAVITY_AGENTAPI_EXE === "string" && env.ANTIGRAVITY_AGENTAPI_EXE !== "") {
    return env.ANTIGRAVITY_AGENTAPI_EXE;
  }
  return "agy";
}

/**
 * Parse an `agy agentapi` invocation's outcome. `agentapi` reports RPC
 * failures in a JSON envelope (`{"response":{},"error":"..."}`) even when it
 * exits 0, so both the exit status and the JSON `error` field are checked.
 */
export function parseAgentapiOutcome(error, stdout, stderr) {
  const out = typeof stdout === "string" ? stdout.trim() : "";
  if (out !== "") {
    try {
      const parsed = JSON.parse(out);
      if (parsed !== null && typeof parsed === "object" && typeof parsed.error === "string" && parsed.error !== "") {
        return { ok: false, reason: parsed.error };
      }
    } catch {
      // Non-JSON stdout falls through to exit status.
    }
  }
  if (error === null) return { ok: true, reason: "" };
  const detail = (typeof stderr === "string" ? stderr.trim() : "") || error.message;
  return { ok: false, reason: detail };
}

/**
 * Push a peer message into an Antigravity conversation via `agy agentapi
 * send-message`. Antigravity delivers agent messages into the conversation's
 * reactive inbox, waking an idle conversation automatically and queueing into
 * an active turn without interrupting it.
 */
export function deliverMessage(conversationID, text, { title = "Avenor peer message", timeoutMs = DELIVER_TIMEOUT_MS, env = process.env } = {}) {
  const bin = agentapiBin(env);
  return new Promise((resolve) => {
    execFile(
      bin,
      ["agentapi", "send-message", "--title", title, conversationID, text],
      { env, timeout: timeoutMs, maxBuffer: 1024 * 1024 },
      (error, stdout, stderr) => {
        resolve(parseAgentapiOutcome(error, stdout, stderr));
      },
    );
  });
}

/**
 * Check whether the Antigravity Language Server serves this conversation.
 * Returns status "alive" on RPC success, "gone" on a terminal refusal (LS gone
 * or conversation deleted), or "error" on transient/unrecognized failures.
 */
export function checkConversationAlive(conversationID, { timeoutMs = LIVENESS_TIMEOUT_MS, env = process.env } = {}) {
  const bin = agentapiBin(env);
  return new Promise((resolve) => {
    execFile(
      bin,
      ["agentapi", "get-conversation-metadata", conversationID],
      { env, timeout: timeoutMs, maxBuffer: 1024 * 1024 },
      (error, stdout, stderr) => {
        const outcome = parseAgentapiOutcome(error, stdout, stderr);
        if (outcome.ok) {
          resolve({ status: "alive", reason: "" });
          return;
        }
        if (conversationGone(outcome.reason)) {
          resolve({ status: "gone", reason: outcome.reason });
          return;
        }
        resolve({ status: "error", reason: outcome.reason });
      },
    );
  });
}

/** A delivery or liveness failure that will never succeed on retry: the
 * conversation was deleted or the Language Server hosting it has exited. */
export function conversationGone(reason) {
  const text = String(reason).toLowerCase();
  return text.includes("connection refused") ||
    text.includes("not found") ||
    text.includes("no such") ||
    text.includes("unknown conversation") ||
    text.includes("unknown session") ||
    text.includes("does not exist");
}

/** Whether a `call_mcp_tool` ServerName names the Avenor MCP server. */
export function isAvenorServerName(serverName) {
  if (typeof serverName !== "string" || serverName === "") return false;
  return /^(plugin_avenor_)?avenor(_[0-9]+)?$/.test(serverName) || serverName === "avenor_avenor";
}

/** Whether a direct MCP tool name names Avenor's message, peers, or spawn tool. */
export function parseDirectAvenorTool(toolName) {
  if (typeof toolName !== "string") return "";
  if (toolName === "group") return "group";
  const match = /(?:^|__|_)avenor(?:_[0-9]+)?(?:__|_)((?:message|peers|spawn|group|avenor_group))$/.exec(toolName);
  return match ? match[1] : "";
}
