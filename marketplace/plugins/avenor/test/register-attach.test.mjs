// The attach response is simulated; broker grant semantics are tested in Go.

import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import test from "node:test";

const PLUGIN = fileURLToPath(new URL("..", import.meta.url));

async function attach(listing, wait, send) {
  const posts = [];
  const logs = []
  const hooks = {}
  const env = {
    AVENOR_BROKER_URL: "http://broker.test",
    AVENOR_RUN_ID: "rt_child",
    AVENOR_BROKER_TOKEN: "launch-grant",
    AVENOR_LABEL: "child-a",
  }
  const d = {
    env: { get: async (name) => env[name] },
    session: { version: async () => ({ version: "2.1.311", base: "2.1.311" }) },
    clock: {
      now: async () => Date.now(),
      // Suspend the polling loop without keeping the process alive.
      sleep: () => new Promise(() => {}),
    },
    ui: { log: async (line) => logs.push(line) },
    http: {
      fetch: async (url, init = {}) => {
        const path = String(url).slice(env.AVENOR_BROKER_URL.length)
        if (init.method === "POST") {
          posts.push({ path, body: init.body === undefined ? null : JSON.parse(init.body) })
        }
        if (path === "/attach") {
          return { status: 200, ok: true, headers: {}, text: JSON.stringify({ run_id: "rt_child", token: "run-own" }) }
        }
        if ((path === "/sessions" || path === "/sessions?target=lead" || path === "/sessions?preflight=1") && listing) {
          return { status: 200, ok: true, headers: {}, text: JSON.stringify(listing) }
        }
        if (path === "/wait_reply" && wait) return wait()
        if (path === "/send" && send) return send()
        if (path === "/send" && listing) {
          return { status: 200, ok: true, headers: {}, text: JSON.stringify({ queued: true }) }
        }
        return { status: 401, ok: false, headers: {}, text: "unauthorized" }
      },
    },
    tool: { register: async () => { throw new Error("no tool registration expected") } },
  }

  // A query string gives the fixture its own module instance: the layer's
  // state (broker, armed flag, poll loop) is module-scoped.
  const mod = await import(PLUGIN + "/hooks/register.js?attach-fixture=" + Boolean(listing) + Boolean(wait) + Boolean(send))
  await mod.register((event, matcher, hook) => {
    if (matcher?.tool === "mcp__avenor__message") hooks.message = hook
    hooks[event] = typeof matcher === "function" ? matcher : hook
  })
  await hooks["session.start"](d, { cwd: "/tmp", isInteractive: true })
  // One macrotask so the poll loop's first request has landed before the
  // assertions read the ledger.
  await new Promise((resolve) => setImmediate(resolve))
  return { hooks, posts, logs, d }
}

test("ask reports busy delivery only when the broker confirms it", async () => {
  let response
  const { hooks, posts, d } = await attach({ generation: "g", sessions: [
    { run_id: "hub", label: "lead" },
  ] }, () => response)
  for (const outcome of ["sent", "replied", "timed-out"]) {
    const timeout = outcome === "timed-out"
    response = { status: timeout ? 504 : 200, ok: !timeout, headers: {}, text: JSON.stringify({
      outcome, ...(timeout ? { picked_up: false, target_status: "idle" } : { payload: { message: "ok" } }),
    }) }
    const result = JSON.parse((await hooks.message(d, {
      action: "ask", target: "lead", message: "hi", return_if_busy: true, timeout_ms: 5000,
    })).result)
    assert.equal(posts.at(-1).body.return_if_busy, true)
    assert.equal(posts.at(-1).body.timeout_ms, 5000)
    assert.equal(result.outcome, outcome)
    if (timeout) {
      assert.equal(result.picked_up, false)
      assert.equal(result.target_status, "idle")
      assert.match(result.text, /not picked up.*idle/)
    } else if (outcome === "sent") assert.match(result.text, /busy.*message.*withdraw/)
    else assert.equal(result.reply, "ok")
  }
})

test("a successful attach joins as the run and writes no name", async () => {
  const { posts, logs } = await attach()
  assert.deepEqual(posts.map((p) => p.path), ["/attach", "/poll-control"], JSON.stringify(posts))
  assert.deepEqual(posts[0].body, { run_id: "rt_child", token: "launch-grant" })
  assert.deepEqual(posts[1].body, { run_id: "rt_child", token: "run-own", agent_only: true })
  assert.ok(logs.join("\n").includes("peer layer on (provisioned run rt_child"), logs.join("\n"))
  assert.ok(posts.every((p) => p.path !== "/rename" && p.path !== "/session_name"))
  assert.equal(JSON.stringify(posts).includes("child-a"), false, JSON.stringify(posts))
})

test("parent uses the attached run's own edge and refuses missing and hidden parents", async () => {
  const caller = { conversation_id: "child", run_ids: ["rt_child"] }
  const listing = { generation: "g", conversations: [caller,
    { conversation_id: "host", tell_target: "hub", label: "lead" },
    { conversation_id: "other", tell_target: "wrong", label: "parent" },
  ] }
  const { hooks, posts, d } = await attach(listing)
  const tell = async () => JSON.parse((await hooks.message(d, { action: "tell", target: "parent", message: "hi" })).result)
  assert.equal((await tell()).code, "no_parent")
  caller.has_parent = true
  assert.equal((await tell()).code, "target_unavailable")
  caller.run_ids.push("another")
  caller.parent_conversation_id = "other"
  caller.spawn_parents = { rt_child: { conversation_id: "host" } }
  assert.equal((await tell()).outcome, "sent")
  listing.peers_error = "hub offline"
  assert.equal((await tell()).code, "refused")
  caller.spawn_parents.rt_child.local = true
  assert.equal((await tell()).outcome, "sent")
  assert.deepEqual(posts.filter(p => p.path === "/send").map(p => p.body.to_run_id), ["hub", "hub"])
})

test("operator is sent without a listing row and names why it was refused", async () => {
  let response
  // The listing is a linked branch's: partial, with no operator row.
  const { hooks, posts, d } = await attach({ generation: "g", sessions: [], peers_error: "hub offline" }, undefined, () => response)
  const call = async (action, extra) =>
    JSON.parse((await hooks.message(d, { action, target: "operator", message: "hi", ...extra })).result)
  response = { status: 200, ok: true, headers: {}, text: JSON.stringify({ queued: true }) }
  assert.equal((await call("tell")).outcome, "sent")
  assert.equal(posts.at(-1).body.to_run_id, "operator")
  assert.equal(posts.at(-1).body.generation, "g")
  assert.deepEqual(await hooks["session.send"](d, { to: "avenor:operator", text: "hi" }), { isDelivered: true })

  const sends = posts.length
  assert.equal((await call("tell", { node: "here" })).code, "invalid_request")
  assert.equal(posts.length, sends)

  for (const [code, status, want] of [["target-unavailable", 404, /no operator inbox is reachable/], ["fence-capacity", 503, /is full/]]) {
    response = { status, ok: false, headers: {}, text: JSON.stringify({ code, outcome: "not-sent" }) }
    for (const action of ["tell", "ask"]) {
      const refused = await call(action)
      assert.equal(refused.code, "target_unavailable")
      assert.match(refused.text, want)
    }
    assert.match((await hooks["session.send"](d, { to: "avenor:operator", text: "hi" })).reason, want)
  }
})
