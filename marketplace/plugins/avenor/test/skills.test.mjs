import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

for (const host of ['claude', 'codex', 'antigravity']) {
  test(`${host} plugin resolves the bundled Avenor skills`, () => {
    const root = new URL('../', import.meta.url);
    const manifest = JSON.parse(readFileSync(new URL(`.${host}-plugin/plugin.json`, root), 'utf8'));
    const skills = new URL(manifest.skills ?? 'skills/', root);
    for (const name of ['avenor-orchestrate', 'avenor-workflow', 'avenor-groups']) {
      const source = readFileSync(new URL(`${name}/SKILL.md`, skills), 'utf8');
      assert.match(source, new RegExp(`^---\\nname: ${name}\\ndescription: .+\\n---`));
    }
  });
}
