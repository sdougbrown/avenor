// Antigravity plugin sidecar: the inbound broker consumer for all active
// Antigravity conversations hosted by this Language Server. Antigravity owns
// this process's lifecycle and supplies ANTIGRAVITY_LS_ADDRESS and
// ANTIGRAVITY_CSRF_TOKEN so `agy agentapi send-message` can push inbound
// broker messages directly into idle or active conversations.

import fs from "node:fs";
import path from "node:path";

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

const SCAN_INTERVAL_MS = 1000;
const POLL_TIMEOUT_MS = 5000;
const LIVENESS_INTERVAL_MS = 30000;

const active = new Map(); // conversationID -> { stop: () => void }
let stopping = false;

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

async function main() {
  for (;;) {
    if (stopping) break;
    await scanPeers();
    await pause(SCAN_INTERVAL_MS);
  }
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
    const record = readRecord(convID);
    if (record === null) continue;
    // Only poll conversations owned by this Language Server instance.
    if (process.env.ANTIGRAVITY_LS_ADDRESS) {
      const check = await checkConversationAlive(convID);
      if (!check.alive) continue;
    }
    startWorker(convID, record);
  }
}

function startWorker(conversationID, initialRecord) {
  if (active.has(conversationID)) return;
  let workerStopped = false;
  const controller = {
    stop() {
      workerStopped = true;
    },
  };
  active.set(conversationID, controller);

  (async () => {
    const directory = peerDirFor(undefined, conversationID);
    const lock = await acquirePidLock(directory, "poller.lock");
    if (lock === null) {
      active.delete(conversationID);
      return;
    }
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
          answer = await postAuthed(record.broker_url, "/poll-control", record, { agent_only: true }, POLL_TIMEOUT_MS);
        } catch {
          if (await shouldStopForGoneLS(conversationID, record)) break;
          await pause(2000);
          continue;
        }
        if (answer.status === 401 || answer.status === 403 || answer.status === 404) {
          logLine(conversationID, "poller stopped: broker refused the run credential (" + answer.status + ")");
          break;
        }
        if (!answer.ok) {
          if (await shouldStopForGoneLS(conversationID, record)) break;
          await pause(2000);
          continue;
        }
        const rows = Array.isArray(answer.body) ? answer.body : [];
        for (const row of rows) {
          const ask = parseControlMessage(row);
          if (ask !== null) {
            const keepGoing = await deliver(conversationID, directory, record, ask);
            if (!keepGoing) return;
            lastLivenessCheck = Date.now();
          }
        }
        if (rows.length === 0 && Date.now() - lastLivenessCheck >= LIVENESS_INTERVAL_MS) {
          lastLivenessCheck = Date.now();
          if (await shouldStopForGoneLS(conversationID, record)) break;
        }
      }
    } finally {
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
      logLine(id, "poller stopped: Antigravity no longer serves conversation " + id + " (" + pushed.reason + ")");
      await finishRun(id, rec);
      return false;
    }
    if (attempt < 2) await pause(500 * (attempt + 1));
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
  if (check.alive) return false;
  logLine(id, "poller stopped: Antigravity session ended (" + check.reason + ")");
  await finishRun(id, rec);
  return true;
}

async function finishRun(id, rec) {
  try {
    await postAuthed(rec.broker_url, "/finish", rec, {
      status: "ended",
      summary: "antigravity session ended",
    });
  } catch (err) {
    logLine(id, "finish failed: " + (err instanceof Error ? err.message : String(err)));
  }
}

function shutdown() {
  stopping = true;
  for (const w of active.values()) w.stop();
  setTimeout(() => process.exit(0), 250).unref();
}

function pause(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

main();
