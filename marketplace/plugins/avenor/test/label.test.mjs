// The Claude plugin's copy of the default-label derivation, driven over the
// shared fixture the Go and TypeScript derivations answer to.

import assert from "node:assert/strict"
import { readFileSync } from "node:fs"
import { fileURLToPath } from "node:url"
import test from "node:test"

import { defaultHostLabel, labelUsable, repoNameFromGitCommonDir, sanitizeSessionLabel, takenLabelsFromBody } from "../hooks/label.js"

const rule = JSON.parse(readFileSync(fileURLToPath(new URL("../../../../schemas/session-name-rule.json", import.meta.url)), "utf8"))

for (const c of rule.sanitizeCases) {
  test("sanitizes: " + c.name, () => {
    assert.equal(sanitizeSessionLabel(c.input), c.label)
  })
}

for (const c of rule.hostLabelCases) {
  test("host label: " + c.name, () => {
    const taken = c.taken === null ? null : new Set(c.taken)
    assert.equal(defaultHostLabel({ ...c, taken }), c.label)
  })
}

for (const c of rule.repoCases) {
  test("repo name: " + c.name, () => {
    assert.equal(repoNameFromGitCommonDir(c.dir, c.commonDir), c.repo)
  })
}

test("repo name handles Windows backslash paths", () => {
  assert.equal(repoNameFromGitCommonDir("C:\\work\\avenor", ".git"), "avenor")
  assert.equal(repoNameFromGitCommonDir("C:\\work\\_wt\\slug", "C:\\work\\avenor\\.git"), "avenor")
  assert.equal(repoNameFromGitCommonDir("C:\\work\\_wt\\slug", "..\\..\\avenor\\.git"), "avenor")
  assert.equal(repoNameFromGitCommonDir("C:\\", ".git"), "")
})

test("the name rule agrees with the fixture's accepts and refusals", () => {
  for (const c of rule.cases) {
    assert.equal(labelUsable(c.input), c.valid, c.name)
  }
})

test("label collisions include local and unknown peers but not other nodes", () => {
  const conversations = [
    { run_ids: ["self"], node_id: "a", node: "grace", label: "own" },
    { node_id: "a", label: "local" },
    { node_id: "b", node: "grace", label: "remote" },
    { node: "Grace", label: "local by name" },
    { node: "rocky", label: "remote by name" },
    { label: "unknown" },
  ]
  assert.deepEqual(takenLabelsFromBody({ conversations }, "self"), new Set(["local", "local by name", "unknown"]))
  assert.equal(takenLabelsFromBody({ conversations, peers_error: "partial" }, "self"), null)
})

test("legacy label collisions exclude the calling session", () => {
  const sessions = [{ run_id: "self", label: "own" }, { run_id: "peer", label: "taken" }]
  assert.deepEqual(takenLabelsFromBody({ sessions }, "self"), new Set(["taken"]))
})
