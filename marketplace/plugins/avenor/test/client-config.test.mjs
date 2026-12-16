// Node config fallback for the command-hook peer layers.

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

import { identityPlanFor, readClientConfig, registerOrAttachFor } from '../hooks/peer-common.mjs'

function writeClientConfig(home, cfg) {
  const dir = path.join(home, '.config', 'avenor')
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 })
  fs.writeFileSync(path.join(dir, 'client.json'), JSON.stringify(cfg), { mode: 0o600 })
}

test('readClientConfig: reads broker_url and node_token from the node profile', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'avenor-client-'))
  try {
    writeClientConfig(home, { schema: 'avenor.client.v1', broker_url: 'http://hub:8787', node_token: 'node-tok', label: 'box' })
    const got = readClientConfig({ HOME: home })
    assert.equal(got?.broker_url, 'http://hub:8787')
    assert.equal(got?.node_token, 'node-tok')
    assert.equal(got?.label, 'box')
    assert.equal(readClientConfig({ HOME: '' }), null)
  } finally {
    fs.rmSync(home, { recursive: true, force: true })
  }
})

test('identityPlanFor: falls back to node config only without child identity env', () => {
  const clientConfig = { broker_url: 'http://hub:8787', node_token: 'node-tok' }
  const plan = identityPlanFor({}, { clientConfig })
  assert.equal(plan.kind, 'register')
  assert.equal(plan.url, 'http://hub:8787')
  assert.equal(plan.nodeToken, 'node-tok')

  const attach = identityPlanFor({
    AVENOR_BROKER_URL: 'http://branch:1',
    AVENOR_RUN_ID: 'rt_1',
    AVENOR_BROKER_TOKEN: 'tok',
  }, { clientConfig })
  assert.equal(attach.kind, 'attach')
  assert.equal(attach.url, 'http://branch:1')

  const childRuntime = identityPlanFor({ AVENOR_RUNTIME_ID: 'rt_1' }, { clientConfig, runtimeDisabledReason: 'child' })
  assert.equal(childRuntime.kind, 'disabled')
  assert.equal(childRuntime.reason, 'child')

  const envURL = identityPlanFor({ AVENOR_BROKER_URL: 'http://other:2', AVENOR_NODE_TOKEN: 'env-tok' }, { clientConfig })
  assert.equal(envURL.url, 'http://other:2')
  assert.equal(envURL.nodeToken, 'env-tok')

  const sameURL = identityPlanFor({ AVENOR_BROKER_URL: 'http://hub:8787/' }, { clientConfig })
  assert.equal(sameURL.url, 'http://hub:8787/')
  assert.equal(sameURL.nodeToken, 'node-tok')

  const aliasURL = identityPlanFor({ AVENOR_BROKER_URL: 'http://127.0.0.1:8787' }, {
    clientConfig: { broker_url: 'http://localhost:8787', node_token: 'local-tok' },
  })
  assert.equal(aliasURL.nodeToken, 'local-tok')
})

test('registerOrAttachFor: sends node_token on self-registration', async () => {
  const seen = []
  const fetchPost = async (_url, _route, body) => {
    seen.push(body)
    return { ok: true, status: 200, body: { run_id: body.run_id, token: 'run-tok' } }
  }
  const result = await registerOrAttachFor('codex', {
    kind: 'register',
    url: 'http://hub:8787',
    runID: '',
    label: '',
    nodeToken: 'node-tok',
    provisioned: false,
  }, fetchPost)
  assert.equal(result.run_token, 'run-tok')
  assert.equal(seen.length, 1)
  assert.equal(seen[0].node_token, 'node-tok')
})
