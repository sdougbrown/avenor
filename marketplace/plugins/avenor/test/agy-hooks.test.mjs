// Antigravity (agy) plugin peer layer tests: PreToolUse binding (both lazy
// call_mcp_tool and direct MCP names), spoofed-binding refusal, resume
// pass-through, SessionStart/PreInvocation idempotent registration, and
// agentapi outcome / liveness / poller push delivery.

import assert from "node:assert/strict"
import { linkedWorktree } from "./worktree.mjs"
import { spawn } from "node:child_process"
import { readFileSync } from "node:fs"
import { chmod, mkdtemp, readFile, stat, writeFile } from "node:fs/promises"
import http from "node:http"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { fileURLToPath } from "node:url"
import test from "node:test"

import {
  PEER_BINDINGS,
  asksDirFor,
  checkConversationAlive,
  conversationGone,
  framePeerMessage,
  identityPlan,
  isAvenorServerName,
  isPollerActive,
  parseAgentapiOutcome,
  parseDirectAvenorTool,
  peerDirFor,
  pollerPid,
  readRecord,
  recordPathFor,
  writeRecord,
} from "../hooks/agy/common.mjs"

const PRE_TOOL_USE = fileURLToPath(new URL("../hooks/agy/pre-tool-use.mjs", import.meta.url))
const SESSION_START = fileURLToPath(new URL("../hooks/agy/session-start.mjs", import.meta.url))
const STOP_HOOK = fileURLToPath(new URL("../hooks/agy/stop.mjs", import.meta.url))
const SIDECAR = fileURLToPath(new URL("../hooks/agy/sidecar.mjs", import.meta.url))
const WATCH = fileURLToPath(new URL("../hooks/agy/watch.mjs", import.meta.url))
const CONV = "4cde9ebd-d624-407e-a057-67f54aa32413"

function cleanEnv(extra) {
  const base = Object.fromEntries(
    Object.entries(process.env).filter(([k]) => !k.startsWith("AVENOR_") && !k.startsWith("ANTIGRAVITY_")),
  )
  return { ...base, ...extra }
}

async function runPreToolUse({ toolName, args, bound, conversationId = CONV }) {
  const home = await mkdtemp(join(tmpdir(), "agy-pretool-"))
  if (bound) {
    writeRecord({
      version: 1,
      session_id: conversationId,
      broker_url: "http://127.0.0.1:1",
      run_id: "agy-abc123",
      run_token: "tok_test",
      label: "agy-avenor",
    }, home)
  }
  const child = spawn(process.execPath, [PRE_TOOL_USE], {
    env: cleanEnv({ AVENOR_HOME: home }),
    stdio: ["pipe", "pipe", "ignore"],
  })
  let out = ""
  child.stdout.on("data", (chunk) => { out += chunk })
  child.stdin.end(JSON.stringify({
    conversationId,
    hookEventName: "PreToolUse",
    toolCall: { id: "call_1", name: toolName, args },
  }))
  await new Promise((resolve) => child.on("close", resolve))
  return { output: JSON.parse(out), home }
}

async function runSessionStart({ home, env, payload }) {
  const child = spawn(process.execPath, [SESSION_START], {
    env: cleanEnv({ AVENOR_HOME: home, ...env }),
    stdio: ["pipe", "pipe", "ignore"],
  })
  let out = ""
  child.stdout.on("data", (chunk) => { out += chunk })
  child.stdin.end(JSON.stringify(payload))
  await new Promise((resolve) => child.on("close", resolve))
  return JSON.parse(out)
}

async function runStopHook({ home, env, payload }) {
  const child = spawn(process.execPath, [STOP_HOOK], {
    env: cleanEnv({ AVENOR_HOME: home, ...env }),
    stdio: ["pipe", "pipe", "ignore"],
  })
  let out = ""
  child.stdout.on("data", (chunk) => { out += chunk })
  child.stdin.end(JSON.stringify(payload))
  await new Promise((resolve) => child.on("close", resolve))
  return JSON.parse(out)
}

async function runWatch({ home, env, args = [] }) {
  const child = spawn(process.execPath, [WATCH, ...args], {
    env: cleanEnv({ AVENOR_HOME: home, ...env }),
    stdio: ["ignore", "pipe", "pipe"],
  })
  let stdout = ""
  let stderr = ""
  child.stdout.on("data", (chunk) => { stdout += chunk })
  child.stderr.on("data", (chunk) => { stderr += chunk })
  const code = await new Promise((resolve) => child.on("close", resolve))
  return { code, stdout, stderr }
}

async function startFakeBroker(handler) {
  const server = http.createServer(async (req, res) => {
    let raw = ""
    for await (const chunk of req) raw += chunk
    let body = null
    try {
      body = raw === "" ? null : JSON.parse(raw)
    } catch {
      body = null
    }
    const result = await handler(req.method, req.url, body, req.headers)
    res.writeHead(result.status ?? 200, { "Content-Type": "application/json", ...(result.headers ?? {}) })
    res.end(JSON.stringify(result.body ?? {}))
  })
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve))
  const { port } = server.address()
  return {
    url: "http://127.0.0.1:" + port,
    close: () => new Promise((resolve) => server.close(resolve)),
  }
}

test("direct and lazy group calls replace spoofed paths only with the conversation record", async () => {
  for (const toolName of ["avenor_group", "mcp__avenor__group", "call_mcp_tool"]) {
    for (const bound of [true, false]) {
      const lazy = toolName === "call_mcp_tool"
      const input = { action: "list", claude_peer_file: "/a", codex_peer_file: "/b", agy_peer_file: "/c" }
      const args = lazy ? { ServerName: "avenor", ToolName: "group", Arguments: input } : input
      const { output, home } = await runPreToolUse({ toolName, args, bound })
      const expected = bound ? { action: "list", agy_peer_file: recordPathFor(home, CONV) } : { action: "list" }
      assert.deepEqual(output, { decision: "allow", overwrite: lazy ? { Arguments: expected } : expected })
    }
  }
  const foreign = await runPreToolUse({ toolName: "group", args: { action: "list", claude_peer_file: "/a" }, bound: true })
  assert.deepEqual(foreign.output, { decision: "ask" })
})

test("PreToolUse binds lazy call_mcp_tool calls for avenor message and peers", async () => {
  for (const serverName of ["avenor", "avenor_avenor", "plugin_avenor_avenor"]) {
    const { output, home } = await runPreToolUse({
      toolName: "call_mcp_tool",
      args: { ServerName: serverName, ToolName: "peers", Arguments: { action: "list" } },
      bound: true,
    })
    assert.equal(output.decision, "allow", serverName)
    assert.deepEqual(output.overwrite, {
      Arguments: { action: "list", agy_peer_file: recordPathFor(home, CONV) },
    })
  }

  const msg = await runPreToolUse({
    toolName: "call_mcp_tool",
    args: { ServerName: "avenor", ToolName: "message", Arguments: { action: "tell", target: "x", message: "hi" } },
    bound: true,
  })
  assert.equal(msg.output.decision, "allow")
  assert.deepEqual(msg.output.overwrite, {
    Arguments: { action: "tell", target: "x", message: "hi", agy_peer_file: recordPathFor(msg.home, CONV) },
  })
})

test("PreToolUse binds direct MCP tool names and passes through resume and unrelated tools", async () => {
  const direct = await runPreToolUse({
    toolName: "mcp_avenor_message",
    args: { action: "reply", reply_to: "av1.x.0", message: "ok" },
    bound: true,
  })
  assert.equal(direct.output.decision, "allow")
  assert.deepEqual(direct.output.overwrite, {
    agy_peer_file: recordPathFor(direct.home, CONV),
  })

  // Resume stays on the supervisor surface, allowed without overwrite.
  const resume = await runPreToolUse({
    toolName: "call_mcp_tool",
    args: { ServerName: "avenor", ToolName: "message", Arguments: { action: "resume", target: "x", message: "go" } },
    bound: true,
  })
  assert.deepEqual(resume.output, { decision: "allow" })

  // Spawn is bound so the supervisor can push child lifecycle transitions to
  // this conversation's broker inbox; other tools such as status stay untouched.
  for (const serverName of ["avenor", "avenor_avenor", "plugin_avenor_avenor"]) {
    const spawnCall = await runPreToolUse({
      toolName: "call_mcp_tool",
      args: { ServerName: serverName, ToolName: "spawn", Arguments: { dir: "/tmp/repo", prompt: "hi" } },
      bound: true,
    })
    assert.equal(spawnCall.output.decision, "allow", serverName)
    assert.deepEqual(spawnCall.output.overwrite, {
      Arguments: { dir: "/tmp/repo", prompt: "hi", agy_peer_file: recordPathFor(spawnCall.home, CONV) },
    }, serverName)

    const statusCall = await runPreToolUse({
      toolName: "call_mcp_tool",
      args: { ServerName: serverName, ToolName: "status", Arguments: {} },
      bound: true,
    })
    assert.deepEqual(statusCall.output, { decision: "allow" }, serverName)
  }

  const directSpawn = await runPreToolUse({
    toolName: "mcp_avenor_spawn",
    args: { dir: "/tmp/repo", prompt: "hi" },
    bound: true,
  })
  assert.equal(directSpawn.output.decision, "allow")
  assert.deepEqual(directSpawn.output.overwrite, {
    agy_peer_file: recordPathFor(directSpawn.home, CONV),
  })

  // Non-Avenor lazy MCP calls defer to Antigravity's permission prompt.
  const otherServer = await runPreToolUse({
    toolName: "call_mcp_tool",
    args: { ServerName: "other", ToolName: "message", Arguments: { claude_peer_file: "/x" } },
    bound: true,
  })
  assert.deepEqual(otherServer.output, { decision: "ask" })

  // Unrecognized non-lazy tool names also defer to Antigravity's permission prompt.
  const unrecognizedDirect = await runPreToolUse({
    toolName: "other_avenor_message_helper",
    args: {},
    bound: true,
  })
  assert.deepEqual(unrecognizedDirect.output, { decision: "ask" })

  // Unbound Avenor sessions are allowed without overwrite.
  const unbound = await runPreToolUse({
    toolName: "call_mcp_tool",
    args: { ServerName: "avenor", ToolName: "peers", Arguments: { action: "list" } },
    bound: false,
  })
  assert.deepEqual(unbound.output, { decision: "allow" })

  // Invalid conversation ID on an Avenor tool still allows without overwrite.
  const invalidConv = await runPreToolUse({
    toolName: "call_mcp_tool",
    args: { ServerName: "avenor", ToolName: "peers", Arguments: { action: "list" } },
    bound: false,
    conversationId: "../escape",
  })
  assert.deepEqual(invalidConv.output, { decision: "allow" })
})

test("PreToolUse refuses spoofed peer binding arguments from any host", async () => {
  for (const binding of PEER_BINDINGS) {
    for (const bound of [false, true]) {
      const lazy = await runPreToolUse({
        toolName: "call_mcp_tool",
        args: { ServerName: "avenor", ToolName: "peers", Arguments: { action: "list", [binding]: "/tmp/peers/x/y/identity.json" } },
        bound,
      })
      assert.equal(lazy.output.decision, "deny", "lazy " + binding + " bound=" + bound)

      const direct = await runPreToolUse({
        toolName: "mcp__avenor__message",
        args: { action: "tell", target: "a", message: "b", [binding]: "/tmp/peers/x/y/identity.json" },
        bound,
      })
      assert.equal(direct.output.decision, "deny", "direct " + binding + " bound=" + bound)
    }
  }

  // Spoof refusal still runs before the resume and invalid-conversationId allow paths.
  const spoofResume = await runPreToolUse({
    toolName: "call_mcp_tool",
    args: { ServerName: "avenor", ToolName: "message", Arguments: { action: "resume", target: "x", message: "go", agy_peer_file: "/tmp/x" } },
    bound: true,
  })
  assert.equal(spoofResume.output.decision, "deny")

  const spoofInvalidConv = await runPreToolUse({
    toolName: "call_mcp_tool",
    args: { ServerName: "avenor", ToolName: "peers", Arguments: { action: "list", agy_peer_file: "/tmp/x" } },
    bound: false,
    conversationId: "../escape",
  })
  assert.equal(spoofInvalidConv.output.decision, "deny")
})

test("parseAgentapiOutcome treats JSON error envelopes as failures even on exit 0", () => {
  assert.deepEqual(parseAgentapiOutcome(null, '{"response":{},"error":"rpc error: connection refused"}', ""), {
    ok: false,
    reason: "rpc error: connection refused",
  })
  assert.deepEqual(parseAgentapiOutcome(null, '{"response":{"sent":true}}', ""), {
    ok: true,
    reason: "",
  })
  assert.deepEqual(parseAgentapiOutcome(new Error("boom"), "", "failed to dial"), {
    ok: false,
    reason: "failed to dial",
  })
  assert.equal(conversationGone("rpc error: code = Unavailable desc = connect: connection refused"), true)
  assert.equal(conversationGone("conversation not found"), true)
  assert.equal(conversationGone("transient deadline exceeded"), false)
})

test("identityPlan disables launcher-owned agy children and selects attach vs register", () => {
  assert.equal(identityPlan({}).kind, "disabled")
  assert.equal(identityPlan({ AVENOR_BROKER_URL: "http://127.0.0.1:8787", AVENOR_RUNTIME_ID: "rt_1" }).kind, "disabled")
  assert.equal(identityPlan({
    AVENOR_BROKER_URL: "http://127.0.0.1:8787",
    AVENOR_RUN_ID: "rt_1",
    AVENOR_BROKER_TOKEN: "attach_tok",
  }).kind, "attach")
  assert.equal(identityPlan({ AVENOR_BROKER_URL: "http://127.0.0.1:8787", AVENOR_LABEL: "my-agy" }).kind, "register")
})

test("framePeerMessage escapes bidi and control characters in messageId", () => {
  const frame = framePeerMessage({
    fromRunId: "peer-1",
    sender: "peer-1",
    messageId: "bad\u202eid\nline",
    message: "hello",
    expectsReply: true,
  })
  assert.equal(frame.includes("\u202e"), false)
  assert.equal(frame.includes("bad\\u202eid\\nline"), true)
})

test("server and direct tool matchers recognize avenor surfaces only", () => {
  assert.equal(isAvenorServerName("avenor"), true)
  assert.equal(isAvenorServerName("avenor_avenor"), true)
  assert.equal(isAvenorServerName("plugin_avenor_avenor"), true)
  assert.equal(isAvenorServerName("other"), false)
  assert.equal(parseDirectAvenorTool("mcp_avenor_message"), "message")
  assert.equal(parseDirectAvenorTool("mcp__avenor__peers"), "peers")
  assert.equal(parseDirectAvenorTool("avenor_avenor_message"), "message")
  assert.equal(parseDirectAvenorTool("mcp_avenor_spawn"), "spawn")
  assert.equal(parseDirectAvenorTool("group"), "")
  assert.equal(parseDirectAvenorTool("mcp_avenor_status"), "")

  const hooksManifest = JSON.parse(readFileSync(new URL("../hooks.json", import.meta.url), "utf8"))
  const matcher = new RegExp(hooksManifest["avenor-peer"].PreToolUse[0].matcher)
  assert.equal(matcher.test("call_mcp_tool"), true)
  assert.equal(matcher.test("group"), false)
  for (const name of ["avenor_group", "mcp__avenor__group"]) assert.ok(matcher.test(name))
  assert.equal(matcher.test("mcp_avenor_message"), true)
  assert.equal(matcher.test("mcp_avenor_peers"), true)
  assert.equal(matcher.test("mcp_avenor_spawn"), true)
  assert.equal(matcher.test("mcp_avenor_status"), false)
})

test("SessionStart registers once with mode-0600 record and PreInvocation reuses quietly", async (t) => {
  const home = linkedWorktree(t)
  const calls = []
  const broker = await startFakeBroker((method, url, body) => {
    calls.push({ method, url, body })
    if (url === "/register") return { body: { token: "tok_minted", node: "hub" } }
    if (url === "/rename") return { body: { ok: true } }
    if (url === "/heartbeat") return { body: { ok: true } }
    if (url === "/poll-control") return { status: 401, body: { error: "stop test poller" } }
    return { status: 404, body: {} }
  })
  try {
    const first = await runSessionStart({
      home,
      env: { AVENOR_BROKER_URL: broker.url, AVENOR_LABEL: "agy-test" },
      payload: { conversationId: CONV, hookEventName: "SessionStart", cwd: home },
    })
    assert.equal(Array.isArray(first.injectSteps), true)
    assert.match(first.injectSteps[0].systemMessage.systemMessage, /agy-test` on node `hub`/)

    const record = readRecord(CONV, home)
    assert.equal(record.run_token, "tok_minted")
    assert.equal(record.node, "hub")
    assert.equal(record.label, "agy-test")
    assert.match(record.run_id, /^agy-[0-9a-f]{6}$/)
    const mode = (await stat(recordPathFor(home, CONV))).mode & 0o777
    assert.equal(mode, 0o600)

    const heartbeats = () => calls.filter((c) => c.url === "/heartbeat").map((c) => c.body)
    const activity = { run_id: record.run_id, token: "tok_minted", repo: "avenor", backend: "agy", session_id: CONV, dir: home }
    const idle = { ...activity, status: "idle", pending_permission: false }
    assert.deepEqual(heartbeats(), [idle])

    // PreInvocation reuses the live record without re-registering or repeating injectSteps.
    const second = await runSessionStart({
      home,
      env: { AVENOR_BROKER_URL: broker.url, AVENOR_LABEL: "agy-test" },
      payload: { conversationId: CONV, hookEventName: "PreInvocation", cwd: home },
    })
    assert.deepEqual(second, {})
    assert.equal(calls.filter((c) => c.url === "/register").length, 1)
    assert.deepEqual(heartbeats(), [idle, { ...activity, status: "running" }])
  } finally {
    await broker.close()
  }
})

test("SessionStart attaches with the launch's run id when a stale record is on disk", async () => {
  const home = await mkdtemp(join(tmpdir(), "agy-attach-"))
  const calls = []
  const broker = await startFakeBroker((method, url, body) => {
    calls.push({ method, url, body })
    if (url === "/heartbeat" && body.run_id === "rt_launch") return { body: { ok: true } }
    if (url === "/heartbeat") return { status: 404, body: { error: "run not found" } }
    if (url === "/attach") return { body: { run_id: "rt_launch", token: "run_own" } }
    if (url === "/poll-control") return { status: 401, body: { error: "stop test poller" } }
    return { status: 404, body: {} }
  })
  try {
    writeRecord({
      version: 1,
      session_id: CONV,
      broker_url: broker.url,
      run_id: "agy-dead01",
      run_token: "stale_token",
      label: "agy-stale",
      provisioned: false,
      created_at: Date.now(),
    }, home)

    const startup = await runSessionStart({
      home,
      env: {
        AVENOR_BROKER_URL: broker.url,
        AVENOR_RUN_ID: "rt_launch",
        AVENOR_BROKER_TOKEN: "launch_grant",
      },
      payload: { conversationId: CONV, hookEventName: "SessionStart", cwd: home },
    })

    assert.doesNotMatch(startup.injectSteps[0].systemMessage.systemMessage, /on node/)
    const attach = calls.filter((c) => c.url === "/attach")
    assert.equal(attach.length, 1, JSON.stringify(calls))
    assert.deepEqual(attach[0].body, { run_id: "rt_launch", token: "launch_grant" })

    const record = readRecord(CONV, home)
    assert.equal(record.run_id, "rt_launch")
    assert.equal(record.run_token, "run_own")
    assert.equal(record.provisioned, true)
    await runSessionStart({ home, payload: { conversationId: CONV, hookEventName: "PreInvocation", cwd: home } })
    await runStopHook({ home, payload: { conversationId: CONV, terminationReason: "USER_CANCELED" } })
    const attached = calls.filter((c) => c.url === "/heartbeat" && c.body.run_id === "rt_launch")
    assert.deepEqual(attached.map((c) => c.body), [{ run_id: "rt_launch", token: "run_own" }])
  } finally {
    await broker.close()
  }
})

test("sidecar discovers agy peers, records inbound asks, and pushes framed messages via agentapi", async () => {
  const home = await mkdtemp(join(tmpdir(), "agy-sidecar-"))
  const captureFile = join(home, "captured.json")
  const fakeAgy = join(home, "fake-agy")
  await writeFile(fakeAgy, [
    "#!/usr/bin/env node",
    'import fs from "node:fs";',
    'const args = process.argv.slice(2);',
    'if (args[1] === "send-message") {',
    `  fs.writeFileSync(${JSON.stringify(captureFile)}, JSON.stringify(args));`,
    '}',
    'process.stdout.write(JSON.stringify({ response: { delivered: true } }) + "\\n");',
  ].join("\n"), "utf8")
  await chmod(fakeAgy, 0o755)

  const askID = "av1.zzzzzz.0123456789abcdef0123456789abcdef"
  const CONV_SECOND = "conv-second-scan-signal"
  let conv1Polls = 0
  let deliveredResolve
  const delivered = new Promise((resolve) => { deliveredResolve = resolve })
  let secondScannedResolve
  const secondScanned = new Promise((resolve) => { secondScannedResolve = resolve })
  const broker = await startFakeBroker((_method, url, body) => {
    if (url === "/poll-control") {
      if (body && body.run_id === "agy-second") {
        secondScannedResolve()
        return { status: 401, body: { error: "done" } }
      }
      conv1Polls += 1
      if (conv1Polls === 1) {
        return {
          body: [{
            type: "agent_message",
            from_run_id: "claude-peer",
            sender: "claude-avenor",
            id: askID,
            payload: { id: askID, message: "what is 2+2?", expects_reply: true },
          }],
        }
      }
      deliveredResolve()
      return { status: 401, body: { error: "revoked" } }
    }
    return { status: 200, body: {} }
  })

  const sidecar = spawn(process.execPath, [SIDECAR], {
    env: cleanEnv({ AVENOR_HOME: home, AVENOR_AGY_BIN: fakeAgy, ANTIGRAVITY_LS_ADDRESS: "127.0.0.1:1" }),
    stdio: "ignore",
  })
  try {
    writeRecord({
      version: 1,
      session_id: CONV,
      broker_url: broker.url,
      run_id: "agy-live01",
      run_token: "tok_live",
      label: "agy-avenor",
    }, home)

    await Promise.race([
      delivered,
      new Promise((_, reject) => setTimeout(() => reject(new Error("sidecar delivery timed out")), 10000)),
    ])
    // Wait briefly for captureFile to be written before checking.
    const deadline = Date.now() + 5000
    let argv = null
    while (Date.now() < deadline) {
      try {
        argv = JSON.parse(await readFile(captureFile, "utf8"))
        break
      } catch {
        await new Promise((r) => setTimeout(r, 50))
      }
    }
    assert.ok(argv !== null, "agentapi send-message was not invoked")
    assert.deepEqual(argv.slice(0, 5), ["agentapi", "send-message", "--title", "Avenor peer claude-avenor", CONV])
    assert.match(argv[5], /Message from avenor peer `claude-avenor`/)
    assert.match(argv[5], /what is 2\+2\?/)
    assert.match(argv[5], new RegExp(`reply_to: "${askID}"`))

    const askRecord = JSON.parse(await readFile(join(asksDirFor(home, CONV), askID + ".json"), "utf8"))
    assert.deepEqual(askRecord, { message_id: askID, asker_run_id: "claude-peer" })

    // Signal a full subsequent scan by writing a second peer record and
    // waiting for it to poll; CONV must not respawn after its 401 refusal.
    writeRecord({
      version: 1,
      session_id: CONV_SECOND,
      broker_url: broker.url,
      run_id: "agy-second",
      run_token: "tok_second",
      label: "agy-second",
    }, home)
    await Promise.race([
      secondScanned,
      new Promise((_, reject) => setTimeout(() => reject(new Error("second scan never ran")), 10000)),
    ])
    assert.equal(conv1Polls, 2, "revoked credential must not respawn a poll loop")
  } finally {
    sidecar.kill("SIGTERM")
    await new Promise((resolve) => sidecar.on("close", resolve))
    await broker.close()
  }
})

test("checkConversationAlive separates alive, gone, and transient errors", async () => {
  const dir = await mkdtemp(join(tmpdir(), "agy-liveness-"))
  const mkBin = async (name, body) => {
    const p = join(dir, name)
    await writeFile(p, "#!/usr/bin/env node\n" + body + "\n", "utf8")
    await chmod(p, 0o755)
    return p
  }
  const okBin = await mkBin("ok", 'process.stdout.write(JSON.stringify({ response: {} }))')
  const goneBin = await mkBin("gone", 'process.stdout.write(JSON.stringify({ error: "rpc error: connection refused" }))')
  const errBin = await mkBin("err", 'process.stdout.write(JSON.stringify({ error: "rpc error: deadline exceeded" }))')

  assert.equal((await checkConversationAlive(CONV, { env: { ...process.env, AVENOR_AGY_BIN: okBin } })).status, "alive")
  assert.equal((await checkConversationAlive(CONV, { env: { ...process.env, AVENOR_AGY_BIN: goneBin } })).status, "gone")
  assert.equal((await checkConversationAlive(CONV, { env: { ...process.env, AVENOR_AGY_BIN: errBin } })).status, "error")
  assert.equal((await checkConversationAlive(CONV, { env: { ...process.env, AVENOR_AGY_BIN: join(dir, "missing-bin") } })).status, "error")
})

test("sidecar aborts in-flight poll, posts /finish, and releases poller.lock on SIGTERM", async () => {
  const home = await mkdtemp(join(tmpdir(), "agy-shutdown-"))
  let pollStartedResolve
  const pollStarted = new Promise((resolve) => { pollStartedResolve = resolve })
  let finishBody = null
  const pendingRes = []
  const server = http.createServer(async (req, res) => {
    if (req.url === "/finish") {
      let raw = ""
      for await (const chunk of req) raw += chunk
      finishBody = JSON.parse(raw)
      res.writeHead(200, { "Content-Type": "application/json" })
      res.end(JSON.stringify({ ok: true }))
      return
    }
    pollStartedResolve()
    pendingRes.push(res)
  })
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve))
  const brokerUrl = "http://127.0.0.1:" + server.address().port

  const sidecar = spawn(process.execPath, [SIDECAR], {
    env: cleanEnv({ AVENOR_HOME: home }),
    stdio: "ignore",
  })
  try {
    writeRecord({
      version: 1,
      session_id: CONV,
      broker_url: brokerUrl,
      run_id: "agy-hang01",
      run_token: "tok_hang",
      label: "agy-hang",
    }, home)

    await Promise.race([
      pollStarted,
      new Promise((_, reject) => setTimeout(() => reject(new Error("poll never started")), 10000)),
    ])
    const lockPath = join(peerDirFor(home, CONV), "poller.lock")
    await stat(lockPath)

    sidecar.kill("SIGTERM")
    await Promise.race([
      new Promise((resolve) => sidecar.on("close", resolve)),
      new Promise((_, reject) => setTimeout(() => reject(new Error("sidecar did not exit on SIGTERM")), 5000)),
    ])
    await assert.rejects(() => stat(lockPath), { code: "ENOENT" })
    assert.equal(finishBody?.status, "ended")
    assert.equal(finishBody?.run_id, "agy-hang01")
  } finally {
    for (const r of pendingRes) { try { r.end() } catch {} }
    server.close()
  }
})

test("sidecar re-checks a gone conversation after TTL and adopts it once LS recovers", async () => {
  const home = await mkdtemp(join(tmpdir(), "agy-gone-ttl-"))
  const stateFile = join(home, "ls-state.txt")
  const probeFile = join(home, "probes.log")
  await writeFile(stateFile, "gone", "utf8")
  const fakeAgy = join(home, "fake-agy")
  await writeFile(fakeAgy, [
    "#!/usr/bin/env node",
    'import fs from "node:fs";',
    `const mode = fs.readFileSync(${JSON.stringify(stateFile)}, "utf8").trim();`,
    `fs.appendFileSync(${JSON.stringify(probeFile)}, mode + "\\n");`,
    'if (mode === "gone") {',
    '  process.stdout.write(JSON.stringify({ response: {}, error: "rpc error: connection refused" }) + "\\n");',
    '} else {',
    '  process.stdout.write(JSON.stringify({ response: { alive: true } }) + "\\n");',
    '}',
  ].join("\n"), "utf8")
  await chmod(fakeAgy, 0o755)

  let polledResolve
  const polled = new Promise((resolve) => { polledResolve = resolve })
  const broker = await startFakeBroker((_method, url) => {
    if (url === "/poll-control") {
      polledResolve()
      return { status: 401, body: { error: "done" } }
    }
    return { status: 200, body: {} }
  })

  const sidecar = spawn(process.execPath, [SIDECAR], {
    env: cleanEnv({
      AVENOR_HOME: home,
      AVENOR_AGY_BIN: fakeAgy,
      ANTIGRAVITY_LS_ADDRESS: "127.0.0.1:1",
      AVENOR_AGY_GONE_RECHECK_MS: "200",
    }),
    stdio: "ignore",
  })
  try {
    writeRecord({
      version: 1,
      session_id: CONV,
      broker_url: broker.url,
      run_id: "agy-ttl01",
      run_token: "tok_ttl",
      label: "agy-ttl",
    }, home)

    // Wait for the observable "gone" probe before flipping LS back to alive.
    const probeDeadline = Date.now() + 5000
    while (Date.now() < probeDeadline) {
      try {
        const log = await readFile(probeFile, "utf8")
        if (log.includes("gone")) break
      } catch {}
      await new Promise((r) => setTimeout(r, 25))
    }
    await writeFile(stateFile, "alive", "utf8")

    await Promise.race([
      polled,
      new Promise((_, reject) => setTimeout(() => reject(new Error("sidecar never re-checked gone conversation")), 10000)),
    ])
  } finally {
    sidecar.kill("SIGTERM")
    await new Promise((resolve) => sidecar.on("close", resolve))
    await broker.close()
  }
})

test("PreInvocation drains queued peer messages with nowait and records asks when no poller holds poller.lock", async () => {
  const home = await mkdtemp(join(tmpdir(), "agy-drain-pre-"))
  const askID = "av1.hook01.0123456789abcdef0123456789abcdef"
  let queue = [
    {
      id: askID,
      type: "agent_message",
      from_run_id: "rt_worker1",
      sender: "worker-1",
      payload: {
        id: askID,
        from_run_id: "rt_worker1",
        expects_reply: true,
        message: "build finished, need sign-off",
      },
    },
  ]
  const polls = []
  const broker = await startFakeBroker((_method, url, body) => {
    if (url === "/heartbeat") return { body: { ok: true } }
    if (url === "/poll-control") {
      polls.push(body)
      const drained = queue
      queue = []
      return { headers: { "Avenor-Poll-Nowait": "1" }, body: drained }
    }
    return { status: 404, body: {} }
  })
  try {
    writeRecord({
      version: 1,
      session_id: CONV,
      broker_url: broker.url,
      run_id: "agy-drain1",
      run_token: "tok_drain",
      label: "agy-drain",
    }, home)

    // Turn start (invocationNum 0) drains queued ask and caches Avenor-Poll-Nowait: 1.
    const first = await runSessionStart({
      home,
      payload: { conversationId: CONV, hookEventName: "PreInvocation", invocationNum: 0, cwd: home },
    })
    assert.equal(polls.length, 1)
    assert.equal(polls[0].agent_only, true)
    assert.equal(polls[0].nowait, true)
    assert.equal(first.injectSteps.length, 1)
    assert.match(first.injectSteps[0].systemMessage.systemMessage, /worker-1/)
    assert.match(first.injectSteps[0].systemMessage.systemMessage, /build finished, need sign-off/)
    const askFile = JSON.parse(await readFile(join(asksDirFor(home, CONV), askID + ".json"), "utf8"))
    assert.equal(askFile.asker_run_id, "rt_worker1")

    // Mid-turn (invocationNum 2) drains immediately because nowait was advertised.
    queue.push({
      id: "tell_mid1",
      type: "agent_message",
      payload: {
        id: "tell_mid1",
        from_run_id: "rt_worker2",
        sender: "worker-2",
        message: "[avenor lifecycle: done] run worker-2",
      },
    })
    const mid = await runSessionStart({
      home,
      payload: { conversationId: CONV, hookEventName: "PreInvocation", invocationNum: 2, cwd: home },
    })
    assert.equal(polls.length, 2)
    assert.equal(mid.injectSteps.length, 1)
    assert.match(mid.injectSteps[0].systemMessage.systemMessage, /avenor lifecycle: done/)

    // When a live poller holds poller.lock, PreInvocation skips polling.
    await writeFile(join(peerDirFor(home, CONV), "poller.lock"), String(process.pid), { mode: 0o600 })
    assert.equal(isPollerActive(CONV, home), true)
    queue.push({
      id: "tell_locked",
      type: "agent_message",
      payload: { id: "tell_locked", from_run_id: "rt_worker3", sender: "worker-3", message: "sidecar owns this" },
    })
    const locked = await runSessionStart({
      home,
      payload: { conversationId: CONV, hookEventName: "PreInvocation", invocationNum: 0, cwd: home },
    })
    assert.deepEqual(locked, {})
    assert.equal(polls.length, 2)
  } finally {
    await broker.close()
  }
})

test("PreInvocation skips mid-turn polling when broker does not advertise Avenor-Poll-Nowait", async () => {
  const home = await mkdtemp(join(tmpdir(), "agy-drain-legacy-"))
  let pollCount = 0
  const broker = await startFakeBroker((_method, url) => {
    if (url === "/heartbeat") return { body: { ok: true } }
    if (url === "/poll-control") {
      pollCount += 1
      return { body: [] }
    }
    return { status: 404, body: {} }
  })
  try {
    writeRecord({
      version: 1,
      session_id: CONV,
      broker_url: broker.url,
      run_id: "agy-legacy1",
      run_token: "tok_legacy",
      label: "agy-legacy",
    }, home)

    const turnStart = await runSessionStart({
      home,
      payload: { conversationId: CONV, hookEventName: "PreInvocation", invocationNum: 0, cwd: home },
    })
    assert.deepEqual(turnStart, {})
    assert.equal(pollCount, 1)

    const midTurn = await runSessionStart({
      home,
      payload: { conversationId: CONV, hookEventName: "PreInvocation", invocationNum: 1, cwd: home },
    })
    assert.deepEqual(midTurn, {})
    assert.equal(pollCount, 1)
  } finally {
    await broker.close()
  }
})

test("Stop publishes idle on cancellation or normal end and running when queued messages continue the turn", async () => {
  const home = await mkdtemp(join(tmpdir(), "agy-stop-hook-"))
  let queue = [
    {
      id: "tell_stop1",
      type: "agent_message",
      payload: {
        id: "tell_stop1",
        from_run_id: "rt_child1",
        sender: "child-1",
        message: "[avenor lifecycle: done] run child-1",
      },
    },
  ]
  let pollCount = 0
  const heartbeats = []
  const broker = await startFakeBroker((_method, url, body) => {
    if (url === "/heartbeat") {
      heartbeats.push(body)
      return { body: { ok: true } }
    }
    if (url === "/poll-control") {
      pollCount += 1
      const drained = queue
      queue = []
      return { headers: { "Avenor-Poll-Nowait": "1" }, body: drained }
    }
    return { status: 404, body: {} }
  })
  try {
    writeRecord({
      version: 1,
      session_id: CONV,
      broker_url: broker.url,
      run_id: "agy-stop1",
      run_token: "tok_stop",
      label: "agy-stop",
      provisioned: false,
    }, home)

    // USER_CANCELED must never poll or block stopping.
    const canceled = await runStopHook({
      home,
      payload: { conversationId: CONV, hookEventName: "Stop", terminationReason: "USER_CANCELED", cwd: home },
    })
    assert.deepEqual(canceled, {})
    assert.equal(pollCount, 0)
    assert.equal(heartbeats[0].dir, home)

    // NO_TOOL_CALL drains queued message and asks the loop to continue.
    const cont = await runStopHook({
      home,
      payload: { conversationId: CONV, hookEventName: "Stop", terminationReason: "NO_TOOL_CALL" },
    })
    assert.equal(cont.decision, "continue")
    assert.match(cont.reason, /avenor lifecycle: done/)
    assert.equal(pollCount, 1)

    // Empty queue lets the turn finish normally.
    const idle = await runStopHook({
      home,
      payload: { conversationId: CONV, hookEventName: "Stop", terminationReason: "NO_TOOL_CALL" },
    })
    assert.deepEqual(idle, {})
    assert.equal(pollCount, 2)

    // Active poller.lock causes Stop to skip polling.
    await writeFile(join(peerDirFor(home, CONV), "poller.lock"), String(process.pid), { mode: 0o600 })
    const locked = await runStopHook({
      home,
      payload: { conversationId: CONV, hookEventName: "Stop", terminationReason: "NO_TOOL_CALL" },
    })
    assert.deepEqual(locked, {})
    assert.equal(pollCount, 2)
    assert.deepEqual(heartbeats.map((body) => body.status), ["idle", "running", "idle", "idle"])
  } finally {
    await broker.close()
  }
})

test("watch.mjs --detach validates LS env, starts idempotently, pushes messages, and exits when conversation ends", async () => {
  const home = await mkdtemp(join(tmpdir(), "agy-watch-"))
  const stateFile = join(home, "ls-state.txt")
  const deliveredFile = join(home, "delivered.jsonl")
  await writeFile(stateFile, "alive", "utf8")

  // Missing ANTIGRAVITY_LS_ADDRESS / CSRF fails fast.
  const noEnv = await runWatch({ home, env: {}, args: ["--detach"] })
  assert.equal(noEnv.code, 1)
  assert.match(noEnv.stderr, /ANTIGRAVITY_LS_ADDRESS/)

  const fakeAgy = join(home, "fake-agy")
  await writeFile(fakeAgy, [
    "#!/usr/bin/env node",
    'import fs from "node:fs";',
    `const mode = fs.readFileSync(${JSON.stringify(stateFile)}, "utf8").trim();`,
    'const cmd = process.argv[3];',
    'if (mode === "gone") {',
    '  process.stdout.write(JSON.stringify({ response: {}, error: "rpc error: connection refused" }) + "\\n");',
    '  process.exit(0);',
    '}',
    'if (cmd === "send-message") {',
    `  fs.appendFileSync(${JSON.stringify(deliveredFile)}, JSON.stringify(process.argv.slice(2)) + "\\n");`,
    '}',
    'process.stdout.write(JSON.stringify({ response: { ok: true } }) + "\\n");',
  ].join("\n"), "utf8")
  await chmod(fakeAgy, 0o755)

  let sentOnce = false
  let finishedResolve
  const finished = new Promise((resolve) => { finishedResolve = resolve })
  const broker = await startFakeBroker((_method, url) => {
    if (url === "/poll-control") {
      if (!sentOnce) {
        sentOnce = true
        return {
          body: [{
            id: "tell_watch1",
            type: "agent_message",
            payload: { id: "tell_watch1", from_run_id: "rt_spawn", sender: "spawn-1", message: "child complete" },
          }],
        }
      }
      return { body: [] }
    }
    if (url === "/finish") {
      finishedResolve()
      return { body: { ok: true } }
    }
    return { status: 200, body: {} }
  })

  let watcherPid = 0
  try {
    writeRecord({
      version: 1,
      session_id: CONV,
      broker_url: broker.url,
      run_id: "agy-watch1",
      run_token: "tok_watch",
      label: "agy-watch",
    }, home)

    const env = {
      AVENOR_AGY_BIN: fakeAgy,
      ANTIGRAVITY_LS_ADDRESS: "127.0.0.1:1",
      ANTIGRAVITY_CSRF_TOKEN: "csrf-test",
      ANTIGRAVITY_CONVERSATION_ID: CONV,
      AVENOR_AGY_SCAN_INTERVAL_MS: "50",
      AVENOR_AGY_LIVENESS_INTERVAL_MS: "100",
    }

    const started = await runWatch({ home, env, args: ["--detach"] })
    assert.equal(started.code, 0, started.stderr)
    assert.match(started.stdout, /started/)
    watcherPid = pollerPid(CONV, home)
    assert.ok(watcherPid > 0)

    // Second invocation is an idempotent no-op.
    const second = await runWatch({ home, env, args: ["--detach"] })
    assert.equal(second.code, 0)
    assert.match(second.stdout, /already running/)

    // Wait for message delivery through fake agy agentapi.
    const deliverDeadline = Date.now() + 5000
    let delivered = ""
    while (Date.now() < deliverDeadline) {
      try {
        delivered = await readFile(deliveredFile, "utf8")
        if (delivered.includes("child complete")) break
      } catch {}
      await new Promise((r) => setTimeout(r, 25))
    }
    assert.match(delivered, /child complete/)

    // Mark the LS gone: --exit-when-gone must finish the run, release poller.lock, and exit.
    await writeFile(stateFile, "gone", "utf8")
    await Promise.race([
      finished,
      new Promise((_, reject) => setTimeout(() => reject(new Error("watcher did not call /finish on gone LS")), 5000)),
    ])
    const exitDeadline = Date.now() + 5000
    while (Date.now() < exitDeadline) {
      if (pollerPid(CONV, home) === 0) break
      await new Promise((r) => setTimeout(r, 25))
    }
    assert.equal(pollerPid(CONV, home), 0)
    watcherPid = 0
  } finally {
    if (watcherPid > 0) {
      try { process.kill(watcherPid, "SIGTERM") } catch {}
    }
    await broker.close()
  }
})
