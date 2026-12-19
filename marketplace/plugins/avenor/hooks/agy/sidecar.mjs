// Antigravity plugin sidecar: polls the broker for active Antigravity
// conversations hosted by this Language Server. Antigravity owns this process
// and supplies ANTIGRAVITY_LS_ADDRESS and ANTIGRAVITY_CSRF_TOKEN for
// `agy agentapi send-message`.

import fs from "node:fs";

import { parseControlMessage } from "../wire.js";
import {
  acquirePidLock,
  appendUndelivered,
  checkConversationAlive,
  conversationGone,
  deliverMessage,
  framePeerMessage,
  logLine,
  peerDirFor,
  peerRoot,
  postAuthed,
  readRecord,
  recordPathFor,
  releasePidLock,
  rememberAsk,
} from "./common.mjs";

const SCAN_INTERVAL_MS = positiveMs(process.env.AVENOR_AGY_SCAN_INTERVAL_MS, 1000);
const POLL_TIMEOUT_MS = 5000;
const LIVENESS_INTERVAL_MS = positiveMs(process.env.AVENOR_AGY_LIVENESS_INTERVAL_MS, 30000);
const GONE_RECHECK_MS = positiveMs(process.env.AVENOR_AGY_GONE_RECHECK_MS, 60000);

function parseArgs(argv) {
  let exitWhenGone = false;
  let seed = "";
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--exit-when-gone") {
      exitWhenGone = true;
    } else if (arg === "--seed" && i + 1 < argv.length) {
      seed = argv[i + 1];
      i += 1;
    } else if (arg.startsWith("--seed=")) {
      seed = arg.slice("--seed=".length);
    }
  }
  if (exitWhenGone && seed === "" && typeof process.env.ANTIGRAVITY_CONVERSATION_ID === "string") {
    seed = process.env.ANTIGRAVITY_CONVERSATION_ID;
  }
  return { exitWhenGone, seed };
}

const CLI_OPTS = parseArgs(process.argv.slice(2));
let everAdopted = false;

const active = new Map(); // conversationID -> { stop: () => void, done: Promise<void> }
const rejected = new Map(); // conversationID -> "run_id:run_token"
const goneCache = new Map(); // conversationID -> { mtime, until }
const heldLocks = new Set();
const shutdownController = new AbortController();
let stopping = false;

function positiveMs(raw, fallback) {
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

function markGone(convID, mtime) {
  goneCache.set(convID, { mtime, until: Date.now() + GONE_RECHECK_MS });
}

function isGoneCached(convID, mtime) {
  const entry = goneCache.get(convID);
  if (!entry) return false;
  if (entry.mtime !== mtime || Date.now() >= entry.until) {
    goneCache.delete(convID);
    return false;
  }
  return true;
}

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
process.on("exit", releaseAllLocks);

async function main() {
  for (;;) {
    if (stopping) break;
    await scanPeers();
    if (CLI_OPTS.exitWhenGone && active.size === 0 && (await shouldExitWhenGone())) {
      shutdown();
      break;
    }
    await pause(SCAN_INTERVAL_MS, shutdownController.signal);
  }
}

async function shouldExitWhenGone() {
  if (CLI_OPTS.seed !== "") {
    if (goneCache.has(CLI_OPTS.seed)) return true;
    if (process.env.ANTIGRAVITY_LS_ADDRESS) {
      const check = await checkConversationAlive(CLI_OPTS.seed);
      return check.status === "gone";
    }
    return everAdopted;
  }
  return everAdopted;
}

function recordMtime(convID) {
  const file = recordPathFor(process.env.AVENOR_HOME || undefined, convID);
  if (file === "") return 0;
  try {
    return fs.statSync(file).mtimeMs;
  } catch {
    return 0;
  }
}

function credKey(record) {
  return record.run_id + ":" + record.run_token;
}

async function scanPeers() {
  const root = peerRoot();
  let entries;
  try {
    entries = fs.readdirSync(root, { withFileTypes: true });
  } catch {
    return;
  }
  for (const entry of entries) {
    if (stopping || !entry.isDirectory()) continue;
    const convID = entry.name;
    if (active.has(convID)) continue;
    if (peerDirFor(undefined, convID) === "") continue;
    const mtime = recordMtime(convID);
    if (mtime === 0) continue;
    if (isGoneCached(convID, mtime)) continue;
    const record = readRecord(convID);
    if (record === null) continue;
    if (rejected.get(convID) === credKey(record)) continue;
    // Adopt only conversations explicitly confirmed alive on this Language Server.
    // Never call finishRun here: another LS sharing AVENOR_HOME may own it.
    if (process.env.ANTIGRAVITY_LS_ADDRESS) {
      const check = await checkConversationAlive(convID);
      if (check.status === "gone") {
        markGone(convID, mtime);
        continue;
      }
      if (check.status !== "alive") continue;
    }
    goneCache.delete(convID);
    rejected.delete(convID);
    startWorker(convID, record);
  }
}

function startWorker(conversationID, initialRecord) {
  if (active.has(conversationID)) return;
  let workerStopped = false;
  let finished = false;
  const controller = {
    stop() {
      workerStopped = true;
    },
    done: null,
  };
  active.set(conversationID, controller);

  controller.done = (async () => {
    const directory = peerDirFor(undefined, conversationID);
    const lock = await acquirePidLock(directory, "poller.lock");
    if (lock === null) {
      active.delete(conversationID);
      return;
    }
    heldLocks.add(lock);
    everAdopted = true;
    logLine(conversationID, "sidecar poller started (run " + initialRecord.run_id + ")");
    let lastLivenessCheck = Date.now();
    try {
      for (;;) {
        if (stopping || workerStopped) break;
        const recordFile = recordPathFor(process.env.AVENOR_HOME || undefined, conversationID);
        if (!fs.existsSync(recordFile)) break;
        const record = readRecord(conversationID) || initialRecord;
        let answer;
        try {
          answer = await postAuthed(
            record.broker_url,
            "/poll-control",
            record,
            { agent_only: true },
            POLL_TIMEOUT_MS,
            shutdownController.signal,
          );
        } catch {
          if (stopping || workerStopped) break;
          if (await shouldStopForGoneLS(conversationID, record)) {
            finished = true;
            break;
          }
          await pause(2000, shutdownController.signal);
          continue;
        }
        if (answer.status === 401 || answer.status === 403 || answer.status === 404) {
          rejected.set(conversationID, credKey(record));
          logLine(conversationID, "poller stopped: broker refused the run credential (" + answer.status + ")");
          break;
        }
        if (!answer.ok) {
          if (await shouldStopForGoneLS(conversationID, record)) {
            finished = true;
            break;
          }
          await pause(2000, shutdownController.signal);
          continue;
        }
        const rows = Array.isArray(answer.body) ? answer.body : [];
        for (const row of rows) {
          const ask = parseControlMessage(row);
          if (ask !== null) {
            const keepGoing = await deliver(conversationID, directory, record, ask);
            if (!keepGoing) {
              finished = true;
              return;
            }
            lastLivenessCheck = Date.now();
          }
        }
        if (rows.length === 0 && Date.now() - lastLivenessCheck >= LIVENESS_INTERVAL_MS) {
          lastLivenessCheck = Date.now();
          if (await shouldStopForGoneLS(conversationID, record)) {
            finished = true;
            break;
          }
        }
      }
    } finally {
      if (stopping && !finished) {
        await finishRun(conversationID, readRecord(conversationID) || initialRecord, 1500);
      }
      heldLocks.delete(lock);
      releasePidLock(lock);
      active.delete(conversationID);
    }
  })();
}

async function deliver(id, sessionDir, rec, ask) {
  if (ask.expectsReply && ask.messageId !== "") rememberAsk(id, ask);
  const frame = framePeerMessage(ask);
  const sender = ask.sender !== "" ? ask.sender : ask.fromRunId;
  const title = "Avenor peer " + sender;
  for (let attempt = 0; attempt < 3; attempt += 1) {
    const pushed = await deliverMessage(id, frame, { title });
    if (pushed.ok) return true;
    if (conversationGone(pushed.reason)) {
      markGone(id, recordMtime(id));
      logLine(id, "poller stopped: Antigravity no longer serves conversation " + id + " (" + pushed.reason + ")");
      await finishRun(id, rec);
      return false;
    }
    if (attempt < 2) await pause(500 * (attempt + 1), shutdownController.signal);
    else {
      logLine(id, "inbound message " + (ask.messageId || "(no id)") + " could not be delivered: " + pushed.reason);
      appendUndelivered(sessionDir, ask, frame);
    }
  }
  return true;
}

async function shouldStopForGoneLS(id, rec) {
  if (!process.env.ANTIGRAVITY_LS_ADDRESS) return false;
  const check = await checkConversationAlive(id);
  if (check.status !== "gone") return false;
  markGone(id, recordMtime(id));
  logLine(id, "poller stopped: Antigravity session ended (" + check.reason + ")");
  await finishRun(id, rec);
  return true;
}

async function finishRun(id, rec, timeoutMs = 5000) {
  try {
    await postAuthed(rec.broker_url, "/finish", rec, {
      status: "ended",
      summary: "antigravity session ended",
    }, timeoutMs);
  } catch (err) {
    logLine(id, "finish failed: " + (err instanceof Error ? err.message : String(err)));
  }
}

function releaseAllLocks() {
  for (const lock of heldLocks) {
    releasePidLock(lock);
  }
  heldLocks.clear();
}

function shutdown() {
  if (stopping) return;
  stopping = true;
  shutdownController.abort();
  const pending = [];
  for (const w of active.values()) {
    w.stop();
    if (w.done) pending.push(w.done);
  }
  const forceExit = setTimeout(() => {
    releaseAllLocks();
    process.exit(0);
  }, 2000);
  forceExit.unref();
  Promise.allSettled(pending).then(() => {
    clearTimeout(forceExit);
    releaseAllLocks();
    process.exit(0);
  });
}

function pause(ms, signal) {
  return new Promise((resolve) => {
    if (signal && signal.aborted) {
      resolve();
      return;
    }
    const timer = setTimeout(() => {
      if (signal) signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    function onAbort() {
      clearTimeout(timer);
      resolve();
    }
    if (signal) signal.addEventListener("abort", onAbort, { once: true });
  });
}

main();
