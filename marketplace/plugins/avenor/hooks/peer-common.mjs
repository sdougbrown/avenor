// Shared state, registration, framing and locking for command-hook peer layers
// (Codex and Antigravity). Command hooks run as separate processes, so each
// session's identity lives in a mode-0600 record under
// `$AVENOR_HOME/peers/<host>/<id>/`. Broker wire shapes stay in ./wire.js and
// label derivation stays in ./label.js.

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { execFile } from "node:child_process";

import { defaultHostLabel, repoNameFromGitCommonDir, takenLabelsFromBody } from "./label.js";
import { MESSAGE_ID, escapeNonPrintable } from "./wire.js";

export const RECORD_VERSION = 1;

// Every property the MCP server reads as a host's record path (peerHosts in
// internal/mcpserver/peer_record.go).
export const PEER_BINDINGS = ["codex_peer_file", "claude_peer_file", "agy_peer_file"];

const SESSION_ID = /^[A-Za-z0-9][A-Za-z0-9._-]*$/;

/** One JSON object from the hook's stdin, already closed by the host. */
export async function readHookInput() {
  let raw = "";
  for await (const chunk of process.stdin) raw += chunk;
  try {
    const parsed = JSON.parse(raw || "{}");
    return parsed !== null && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

/** The avenor home both the hooks and the Go surfaces resolve. */
export function avenorHome() {
  const configured = process.env.AVENOR_HOME;
  return configured !== "" && configured !== undefined
    ? configured
    : path.join(os.homedir(), ".avenor");
}

/**
 * The node client config written by `avenor broker init` / `enroll`. A
 * caller-supplied env object without a home directory reads nothing, so pure
 * tests never pick up the operator's real config.
 */
export function clientConfigPath(env = process.env) {
  if (typeof env.AVENOR_CLIENT_CONFIG === "string" && env.AVENOR_CLIENT_CONFIG !== "") return env.AVENOR_CLIENT_CONFIG;
  const home = typeof env.HOME === "string" ? env.HOME : "";
  if (home === "") return "";
  const base = typeof env.XDG_CONFIG_HOME === "string" && env.XDG_CONFIG_HOME.startsWith("/")
    ? env.XDG_CONFIG_HOME
    : path.join(home, ".config");
  return path.join(base, "avenor", "client.json");
}

export function readClientConfig(env = process.env) {
  const file = clientConfigPath(env);
  if (file === "") return null;
  try {
    const parsed = JSON.parse(fs.readFileSync(file, "utf8"));
    if (parsed === null || typeof parsed !== "object") return null;
    const brokerURL = typeof parsed.broker_url === "string" ? parsed.broker_url : "";
    const nodeToken = typeof parsed.node_token === "string" ? parsed.node_token : "";
    if (brokerURL === "" || nodeToken === "") return null;
    return {
      broker_url: brokerURL,
      node_token: nodeToken,
      label: typeof parsed.label === "string" ? parsed.label : "",
    };
  } catch {
    return null;
  }
}

export function peerRootFor(host, home = avenorHome()) {
  return path.join(home, "peers", host);
}

export function peerDirForHost(host, home, sessionID) {
  if (typeof sessionID !== "string" || !SESSION_ID.test(sessionID)) return "";
  return path.join(peerRootFor(host, home), sessionID);
}

export function recordPathForHost(host, home, sessionID) {
  const dir = peerDirForHost(host, home, sessionID);
  return dir === "" ? "" : path.join(dir, "identity.json");
}

export function asksDirForHost(host, home, sessionID) {
  const dir = peerDirForHost(host, home, sessionID);
  return dir === "" ? "" : path.join(dir, "asks");
}

export function readRecordFor(host, sessionID, home = avenorHome()) {
  const file = recordPathForHost(host, home, sessionID);
  if (file === "") return null;
  try {
    const record = JSON.parse(fs.readFileSync(file, "utf8"));
    return record !== null && typeof record === "object" ? record : null;
  } catch {
    return null;
  }
}

/** Write one record atomically, owner-only: a half-written identity is worse
 * than none, and every later hook trusts this file without re-deriving it. */
export function writeRecordFor(host, record, home = avenorHome()) {
  const dir = peerDirForHost(host, home, record.session_id);
  if (dir === "") throw new Error("invalid " + host + " session id");
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  const file = path.join(dir, "identity.json");
  const temp = file + ".tmp-" + process.pid;
  fs.writeFileSync(temp, JSON.stringify(record, null, 2) + "\n", { mode: 0o600 });
  fs.renameSync(temp, file);
  return file;
}

/** Append one line to the session's own log. A hook never fails the host
 * because it could not write a diagnostic. */
export function logLineFor(host, sessionID, text, home = avenorHome()) {
  const dir = peerDirForHost(host, home, sessionID);
  if (dir === "") return;
  try {
    fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
    fs.appendFileSync(path.join(dir, "layer.log"), new Date().toISOString() + " " + text + "\n");
  } catch {
    // Diagnostics are best effort.
  }
}

/**
 * The identity a session's environment selects. Kept pure so the ladder is
 * testable without a broker: a provisioned pair is a one-shot attach, a bare
 * run id or nothing self-registers, and a launcher-owned runtime keeps its
 * identity with the launcher rather than minting a duplicate.
 */
function sameBrokerURL(a, b) {
  if (typeof a !== "string" || typeof b !== "string") return false;
  try {
    const ua = new URL(a);
    const ub = new URL(b);
    if (ua.protocol !== ub.protocol) return false;
    const norm = (u) => {
      let host = u.hostname.toLowerCase();
      if (host === "localhost" || host === "::1" || host === "[::1]" || host === "127.0.0.1") host = "127.0.0.1";
      let port = u.port;
      if (port === "") port = u.protocol === "https:" ? "443" : u.protocol === "http:" ? "80" : "";
      return host + ":" + port;
    };
    return norm(ua) === norm(ub);
  } catch {
    return false;
  }
}

export function identityPlanFor(env, { runtimeDisabledReason, clientConfig } = {}) {
  const url = typeof env.AVENOR_BROKER_URL === "string" ? env.AVENOR_BROKER_URL : "";
  const runID = typeof env.AVENOR_RUN_ID === "string" ? env.AVENOR_RUN_ID : "";
  const token = typeof env.AVENOR_BROKER_TOKEN === "string" ? env.AVENOR_BROKER_TOKEN : "";
  const launchLabel = typeof env.AVENOR_LABEL === "string" && env.AVENOR_LABEL !== ""
    ? env.AVENOR_LABEL
    : typeof env.AVENOR_SESSION_NAME === "string" ? env.AVENOR_SESSION_NAME : "";
  if (runID !== "" && token !== "") {
    if (url === "") {
      return { kind: "disabled", reason: "no avenor broker is configured: set AVENOR_BROKER_URL" };
    }
    return { kind: "attach", url, runID, token, label: launchLabel, provisioned: true };
  }
  if (runID === "" && typeof env.AVENOR_RUNTIME_ID === "string" && env.AVENOR_RUNTIME_ID !== "") {
    return {
      kind: "disabled",
      reason: runtimeDisabledReason || "this session belongs to an avenor-launched run; its launcher owns the peer identity",
    };
  }
  let resolvedURL = url;
  let nodeToken = typeof env.AVENOR_NODE_TOKEN === "string" ? env.AVENOR_NODE_TOKEN : "";
  const partialIdentity = runID !== "" || token !== "";
  if (resolvedURL === "" && !partialIdentity && clientConfig !== null && clientConfig !== undefined) {
    resolvedURL = typeof clientConfig.broker_url === "string" ? clientConfig.broker_url : "";
  }
  if (nodeToken === "" && !partialIdentity && clientConfig !== null && clientConfig !== undefined &&
      sameBrokerURL(resolvedURL, clientConfig.broker_url) &&
      typeof clientConfig.node_token === "string") {
    nodeToken = clientConfig.node_token;
  }
  if (resolvedURL === "") {
    return { kind: "disabled", reason: "no avenor broker is configured: set AVENOR_BROKER_URL or run `avenor broker enroll`" };
  }
  return { kind: "register", url: resolvedURL, runID, label: launchLabel, nodeToken, provisioned: false };
}

export async function postJSON(url, route, body, timeoutMs = 10000, signal = undefined) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  const combined = signal ? AbortSignal.any([controller.signal, signal]) : controller.signal;
  try {
    const response = await fetch(url.replace(/\/+$/, "") + route, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal: combined,
    });
    const text = await response.text();
    let parsed = null;
    try {
      parsed = text === "" ? null : JSON.parse(text);
    } catch {
      parsed = null;
    }
    return { status: response.status, ok: response.ok, body: parsed, text, headers: response.headers };
  } finally {
    clearTimeout(timer);
  }
}

export async function postAuthed(url, route, record, body, timeoutMs, signal) {
  return postJSON(url, route, { ...body, run_id: record.run_id, token: record.run_token }, timeoutMs, signal);
}

export class BrokerRefusal extends Error {}

/**
 * The label a self-registered session takes when nobody named it:
 * "<host>-<repo>" from the hook's directory, with a run-id tail
 * where the name alone is not unique (see hooks/label.js). Empty means nothing
 * usable derives and the run keeps its minted id.
 */
export async function defaultSessionLabelFor(host, dir, record, git = gitAnswer, fetchGet = getAuthed) {
  try {
    const toplevel = await git(dir, ["rev-parse", "--show-toplevel"]);
    return defaultHostLabel({
      host,
      dir,
      toplevel,
      runId: record.run_id,
      taken: await takenLabels(record, fetchGet),
    });
  } catch {
    return "";
  }
}

export { repoNameFromGitCommonDir };

export async function gitRepoName(dir, git = gitAnswer) {
  if (!dir) return "";
  try {
    const common = await git(dir, ["rev-parse", "--git-common-dir"]);
    return repoNameFromGitCommonDir(path.resolve(dir), common);
  } catch {
    return "";
  }
}

/**
 * Resolve the canonical repo for `cwd`, reusing the memoized value on the
 * session's identity record when `cwd` matches and updating only the repo
 * fields under the session lock on a non-empty miss so repeat hook invocations
 * avoid spawning `git` on every heartbeat without racing re-registration.
 */
export async function cachedRepoNameFor(host, record, cwd, { home = avenorHome(), git = gitAnswer } = {}) {
  if (typeof cwd !== "string" || cwd === "") return "";
  if (record !== null && typeof record === "object" && record.repo_dir === cwd && typeof record.repo === "string" && record.repo !== "") {
    return record.repo;
  }
  const repo = await gitRepoName(cwd, git);
  if (repo !== "" && record !== null && typeof record === "object") {
    record.repo_dir = cwd;
    record.repo = repo;
    if (typeof record.session_id === "string" && record.session_id !== "") {
      try {
        await withSessionLockFor(host, record.session_id, () => {
          const latest = readRecordFor(host, record.session_id, home);
          if (latest !== null && latest.run_id === record.run_id && latest.run_token === record.run_token) {
            latest.repo_dir = cwd;
            latest.repo = repo;
            writeRecordFor(host, latest, home);
          }
        }, home);
      } catch {
        // Caching on disk is best effort.
      }
    }
  }
  return repo;
}

function gitAnswer(dir, args) {
  return new Promise((resolve) => {
    execFile("git", ["-C", dir, ...args], { timeout: 5000 }, (error, stdout) => {
      resolve(error === null ? stdout.trim() : "");
    });
  });
}

/** The labels the broker lists to this run, or null when the listing is unreadable or partial. */
async function takenLabels(record, fetchGet) {
  try {
    const answer = await fetchGet(record.broker_url, "/sessions", record);
    return answer.ok ? takenLabelsFromBody(answer.body, record.run_id) : null;
  } catch {
    return null;
  }
}

export async function getAuthed(url, route, record, timeoutMs = 10000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(url.replace(/\/+$/, "") + route, {
      headers: { "X-Avenor-Run-Id": record.run_id, "X-Avenor-Run-Token": record.run_token },
      signal: controller.signal,
    });
    const text = await response.text();
    let body = null;
    try {
      body = text === "" ? null : JSON.parse(text);
    } catch {
      body = null;
    }
    return { status: response.status, ok: response.ok, body };
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Trade the environment's identity at the broker. Provisioned sessions attach
 * once; everything else registers its own run and names it. A refusal is a
 * reason the layer reports, not a crash.
 */
export async function registerOrAttachFor(host, plan, fetchPost = postJSON) {
  if (plan.kind === "attach") {
    const answer = await fetchPost(plan.url, "/attach", { run_id: plan.runID, token: plan.token });
    if (!answer.ok) {
      const reason = answer.body !== null && typeof answer.body.error === "string"
        ? answer.body.error
        : "attach refused with status " + answer.status;
      throw new BrokerRefusal("the avenor broker refused this launch's attach for " + plan.runID + ": " + reason);
    }
    const token = answer.body !== null && typeof answer.body.token === "string" ? answer.body.token : "";
    if (token === "") throw new BrokerRefusal("the broker answered the attach with no run credential");
    return {
      broker_url: plan.url,
      run_id: plan.runID,
      run_token: token,
      node: typeof answer.body?.node === "string" ? answer.body.node : "",
      label: plan.label,
      provisioned: true,
    };
  }
  let runID = plan.runID;
  for (let attempt = 0; attempt < 2; attempt += 1) {
    if (runID === "") runID = host + "-" + randomSuffix();
    const answer = await fetchPost(plan.url, "/register", {
      run_id: runID,
      ...(plan.nodeToken ? { node_token: plan.nodeToken } : {}),
    });
    if (answer.ok) {
      const token = answer.body !== null && typeof answer.body.token === "string" ? answer.body.token : "";
      if (token === "") throw new BrokerRefusal("the broker minted no run token for " + runID);
      return {
        broker_url: plan.url,
        run_id: runID,
        run_token: token,
        node: typeof answer.body?.node === "string" ? answer.body.node : "",
        label: plan.label,
        provisioned: false,
      };
    }
    const retryable = plan.runID === "" && attempt === 0 && answer.status === 409;
    if (!retryable) throw new BrokerRefusal("the broker refused registration for " + runID + " with status " + answer.status);
    runID = "";
  }
  throw new BrokerRefusal("the broker refused every registration attempt");
}

function randomSuffix() {
  const bytes = new Uint8Array(3);
  globalThis.crypto.getRandomValues(bytes);
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

/** Build one /heartbeat activity payload, dropping any dir the broker would reject. */
export function sessionActivityFor(host, sessionID, status, cwd, repo = "") {
  const validDir = typeof cwd === "string" && cwd !== "" && !/[\0\r\n]/.test(cwd) && Buffer.byteLength(cwd) <= 4096;
  return { backend: host, session_id: sessionID, ...(validDir ? { dir: cwd } : {}), ...(repo ? { repo } : {}), status };
}

/** A record that still authenticates can be reused after resume, clear or
 * compaction. A heartbeat is the cheapest authenticated route. */
export async function recordIsLive(record, fetchPost = postJSON, activity = undefined) {
  if (record === null || typeof record !== "object") return false;
  if (typeof record.broker_url !== "string" || record.broker_url === "") return false;
  if (typeof record.run_id !== "string" || record.run_id === "") return false;
  if (typeof record.run_token !== "string" || record.run_token === "") return false;
  try {
    const answer = await fetchPost(record.broker_url, "/heartbeat", {
      ...(activity ?? {}),
      run_id: record.run_id,
      token: record.run_token,
    });
    return answer.ok;
  } catch {
    return false;
  }
}

/**
 * The text a command-hook session receives for one inbound peer message. The
 * avenor message tool is the reply path here, and the broker-stamped sender is
 * the only identity the frame trusts.
 */
export function framePeerMessage(ask) {
  const sender = ask.sender !== "" ? ask.sender : ask.fromRunId;
  const safeID = ask.messageId === "" ? "" : escapeNonPrintable(ask.messageId);
  let frame = "**📨 Message from avenor peer `" + sender + "`** (broker run `" + ask.fromRunId + "`";
  frame += safeID === "" ? "" : ", message id `" + safeID + "`";
  frame += ")\n\n" + ask.message + "\n\n";
  frame += ask.expectsReply === true
    ? "Answer with the avenor message tool: `action: \"reply\"`, `reply_to: \"" + safeID + "\"`, `message: \"…\"`."
    : "No reply is required; answer only if the message itself asks you to.";
  return frame;
}

/**
 * Shared register-or-attach and identity-record writer for command-hook hosts
 * (Codex and Antigravity). Reuses a live record, mints or attaches a run
 * otherwise, writes mode-0600 identity.json, and posts the initial /rename.
 */
export async function registerAndWriteFor(host, sessionID, {
  cwd = process.cwd(),
  env = process.env,
  home = avenorHome(),
  runtimeDisabledReason,
} = {}) {
  const existing = readRecordFor(host, sessionID, home);
  if (existing !== null && (await recordIsLive(existing))) return { record: existing, reused: true };

  const plan = identityPlanFor(env, { runtimeDisabledReason, clientConfig: readClientConfig(env) });
  if (plan.kind === "disabled") throw new Error(plan.reason);
  if (existing !== null && existing.provisioned === true) {
    throw new Error("the provisioned run " + existing.run_id + " already has its inbound consumer; restart the launcher");
  }
  // A stale register-plan id is dropped so the broker mints a fresh one. An
  // attach plan's run id is the launch's own, and the one-shot grant is bound
  // to it: blanking it sends an attach the broker must reject as
  // "missing run_id or token", losing a still-usable grant.
  if (existing !== null && plan.kind === "register") plan.runID = "";

  const registered = await registerOrAttachFor(host, plan);
  let derived = false;
  if (plan.kind === "register" && registered.label === "") {
    registered.label = await defaultSessionLabelFor(host, cwd, registered);
    derived = registered.label !== "";
    if (!derived) logLineFor(host, sessionID, "no default label derived; keeping " + registered.run_id, home);
  }
  const repo = !registered.provisioned && typeof cwd === "string" && cwd !== "" ? await gitRepoName(cwd) : "";
  const record = {
    version: RECORD_VERSION,
    session_id: sessionID,
    broker_url: registered.broker_url,
    run_id: registered.run_id,
    run_token: registered.run_token,
    label: registered.label,
    ...(registered.node ? { node: registered.node } : {}),
    ...(!registered.provisioned && repo !== "" ? { repo_dir: cwd, repo } : {}),
    provisioned: registered.provisioned,
    created_at: Date.now(),
  };
  try {
    writeRecordFor(host, record, home);
  } catch (err) {
    throw new Error("the peer identity could not be written: " + (err instanceof Error ? err.message : String(err)));
  }
  if (!record.provisioned && record.label !== "") {
    try {
      await postAuthed(record.broker_url, "/rename", record, derived ? { name: record.label, default: true } : { name: record.label });
    } catch (err) {
      logLineFor(host, sessionID, "initial rename failed: " + (err instanceof Error ? err.message : String(err)), home);
    }
  }
  return { record, reused: false };
}

/** A pid-file lock. One holder at a time; a dead holder's lock is reclaimed.
 * `waitMs` > 0 polls for the critical section; 0 gives up after `attempts`. */
export async function acquirePidLock(dir, name, { attempts = 2, waitMs = 0 } = {}) {
  const file = path.join(dir, name);
  for (let attempt = 0; attempt < attempts; attempt += 1) {
    // Write PID to a private temp file and hard-link atomically so a racing
    // reader never observes an empty lock file and unlinks a live holder.
    const tmp = file + ".tmp-" + process.pid + "-" + Math.random().toString(16).slice(2);
    let linked = false;
    try {
      fs.writeFileSync(tmp, String(process.pid), { mode: 0o600, flag: "wx" });
      fs.linkSync(tmp, file);
      linked = true;
    } catch {
      linked = false;
    } finally {
      try { fs.rmSync(tmp, { force: true }); } catch {}
    }
    if (linked) return file;

    let pid = 0;
    try {
      pid = Number(fs.readFileSync(file, "utf8"));
    } catch {
      pid = 0;
    }
    if (!(pid > 0 && processAlive(pid))) {
      try {
        fs.rmSync(file, { force: true });
      } catch {
        return null;
      }
      continue;
    }
    if (waitMs <= 0) return null;
    await new Promise((resolve) => setTimeout(resolve, waitMs));
  }
  return null;
}

export function releasePidLock(file) {
  if (file === null || file === undefined) return;
  try {
    fs.rmSync(file, { force: true });
  } catch {
    // Already released.
  }
}

export function readPidLock(dir, name) {
  if (typeof dir !== "string" || dir === "") return 0;
  let pid = 0;
  try {
    pid = Number(fs.readFileSync(path.join(dir, name), "utf8").trim());
  } catch {
    return 0;
  }
  return Number.isInteger(pid) && pid > 0 && processAlive(pid) ? pid : 0;
}

export function processAlive(pid) {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

/** One writer for the register-and-record step: two hooks can fire together on
 * the first prompt, and a second writer would leave outbound on one run and
 * the poller on another. */
export async function withSessionLockFor(host, sessionID, fn, home = avenorHome()) {
  const dir = peerDirForHost(host, home, sessionID);
  if (dir === "") return fn();
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  const file = await acquirePidLock(dir, "session.lock", { attempts: 100, waitMs: 50 });
  if (file === null) return undefined;
  try {
    return await fn();
  } finally {
    releasePidLock(file);
  }
}

/** One file per pending ask, written only while the poller owns the delivery.
 * The MCP server claims it by linking it to `<id>.claimed` before answering.
 * The link fails once a claim exists, so an ask is answered at most once. */
export function rememberAskFor(host, sessionID, ask, home = avenorHome()) {
  if (!MESSAGE_ID.test(ask.messageId)) return;
  const dir = asksDirForHost(host, home, sessionID);
  if (dir === "") return;
  try {
    fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
    // A redelivered ask that was already answered stays answered.
    if (fs.existsSync(path.join(dir, ask.messageId + ".claimed"))) return;
    const file = path.join(dir, ask.messageId + ".json");
    fs.writeFileSync(file, JSON.stringify({ message_id: ask.messageId, asker_run_id: ask.fromRunId }) + "\n", {
      mode: 0o600,
      flag: "wx",
    });
  } catch {
    // A duplicate row for an ask already recorded is fine.
  }
}

export function appendUndelivered(sessionDir, ask, frame) {
  try {
    fs.appendFileSync(path.join(sessionDir, "undelivered.jsonl"),
      JSON.stringify({ at: Date.now(), message_id: ask.messageId, from_run_id: ask.fromRunId, text: frame }) + "\n",
      { mode: 0o600 });
  } catch {
    // Best effort.
  }
}
