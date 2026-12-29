import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';

import {
  applyLockstepVersion,
  buildReleasePlan,
  bumpSemver,
  classifyCommit,
  classifyFile,
  maxSemver,
  recommendBump,
  renderChangelog,
  summarizeSurfaces,
} from './release-plan.mjs';

function makeTempRepo() {
  const dir = mkdtempSync(join(tmpdir(), 'avenor-release-plan-'));
  const git = (args) =>
    execFileSync('git', args, {
      cwd: dir,
      env: {
        ...process.env,
        GIT_AUTHOR_NAME: 'Test',
        GIT_AUTHOR_EMAIL: 'test@example.com',
        GIT_COMMITTER_NAME: 'Test',
        GIT_COMMITTER_EMAIL: 'test@example.com',
      },
      encoding: 'utf8',
    });

  git(['init', '-b', 'main']);
  mkdirSync(join(dir, 'packages/core/src'), { recursive: true });
  mkdirSync(join(dir, 'packages/opencode/src'), { recursive: true });
  mkdirSync(join(dir, 'marketplace/plugins/avenor/.claude-plugin'), { recursive: true });
  mkdirSync(join(dir, 'marketplace/plugins/avenor/.codex-plugin'), { recursive: true });
  mkdirSync(join(dir, 'marketplace/plugins/avenor/.antigravity-plugin'), { recursive: true });
  mkdirSync(join(dir, '.claude-plugin'), { recursive: true });
  mkdirSync(join(dir, 'cmd/avenor'), { recursive: true });

  writeFileSync(join(dir, 'packages/core/package.json'), JSON.stringify({ name: '@dougbots/avenor-core', version: '0.36.0' }, null, 2) + '\n');
  writeFileSync(join(dir, 'packages/opencode/package.json'), JSON.stringify({ name: '@dougbots/avenor-opencode', version: '0.36.0' }, null, 2) + '\n');
  for (const host of ['claude', 'codex', 'antigravity']) {
    writeFileSync(
      join(dir, `marketplace/plugins/avenor/.${host}-plugin/plugin.json`),
      JSON.stringify({ name: 'avenor', version: '0.25.0' }, null, 2) + '\n'
    );
  }
  writeFileSync(
    join(dir, '.claude-plugin/marketplace.json'),
    JSON.stringify({ name: 'avenor', plugins: [{ name: 'avenor', version: '0.25.0' }] }, null, 2) + '\n'
  );
  writeFileSync(join(dir, 'cmd/avenor/main.go'), 'package main\n');

  git(['add', '.']);
  git(['commit', '-m', 'Initial commit']);
  git(['tag', 'v0.62.0']);
  return { dir, git };
}

describe('release-plan', () => {
  it('picks max semver across divergent Go tag, JS packages, and plugin manifests', () => {
    const best = maxSemver(['v0.62.0', '0.36.0', '0.25.0']);
    assert.deepEqual(best, { major: 0, minor: 62, patch: 0 });
    assert.deepEqual(bumpSemver(best, 'minor'), { major: 0, minor: 63, patch: 0 });
    assert.deepEqual(bumpSemver(best, 'patch'), { major: 0, minor: 62, patch: 1 });
  });

  it('classifies emoji and conventional commits and ignores version bumps', () => {
    assert.equal(classifyCommit('✨ Add Scoop support (#900)'), 'feature');
    assert.equal(classifyCommit('🪟 Support Windows CLI (#881)'), 'feature');
    assert.equal(classifyCommit('🐛 Fix socket leak (#890)'), 'fix');
    assert.equal(classifyCommit('🛡️ Harden owner check (#891)'), 'fix');
    assert.equal(classifyCommit('🛡 Harden owner check (#892)'), 'fix');
    assert.equal(classifyCommit('♻️ Refactor release script'), 'maintenance');
    assert.equal(classifyCommit('feat(cli): add flag'), 'feature');
    assert.equal(classifyCommit('fix: handle timeout'), 'fix');
    assert.equal(classifyCommit('🐪 packages bump: v0.36.0 (#883)'), 'bump');
    assert.equal(classifyCommit('🚀 release: v0.63.0 (#884)'), 'bump');
  });

  it('distinguishes JS runtime changes from test-only changes', () => {
    assert.equal(classifyFile('packages/core/src/client.ts'), 'js');
    assert.equal(classifyFile('packages/core/src/client.test.ts'), 'js-test');
    assert.equal(classifyFile('packages/core/test/fixtures/fake.ts'), 'js-test');
    assert.equal(classifyFile('cmd/avenor/main.go'), 'go');
    assert.equal(classifyFile('marketplace/plugins/avenor/skills/foo/SKILL.md'), 'plugin');

    const surfaces = summarizeSurfaces([
      { kind: 'fix', files: ['packages/opencode/src/plugin.test.ts'] },
    ]);
    assert.equal(surfaces.js, false);
    assert.equal(surfaces.jsTestOnly, true);
  });

  it('recommends minor for features touching runtime surfaces and patch for fixes or CI-only features', () => {
    const featCommits = [{ kind: 'feature', files: ['cmd/avenor/main.go'] }];
    assert.equal(recommendBump(featCommits, summarizeSurfaces(featCommits), false), 'minor');

    const ciFeatCommits = [{ kind: 'feature', files: ['.github/workflows/release.yml'] }];
    assert.equal(recommendBump(ciFeatCommits, summarizeSurfaces(ciFeatCommits), false), 'patch');

    const fixCommits = [{ kind: 'fix', files: ['packages/core/src/client.ts'] }];
    assert.equal(recommendBump(fixCommits, summarizeSurfaces(fixCommits), false), 'patch');
  });

  it('builds a lockstep plan from a git repo and applies the version to all manifests', () => {
    const { dir, git } = makeTempRepo();
    try {
      writeFileSync(join(dir, 'packages/core/src/client.ts'), 'export const x = 1;\n');
      git(['add', '.']);
      git(['commit', '-m', '✨ Add reconnect hook (#885)']);

      writeFileSync(join(dir, 'cmd/avenor/main.go'), 'package main\n// fixed\n');
      git(['add', '.']);
      git(['commit', '-m', '🐛 Fix shutdown race (#886)']);

      const plan = buildReleasePlan(dir, { bump: 'auto' });
      assert.equal(plan.baseVersion, '0.62.0');
      assert.equal(plan.versionSkewed, true);
      assert.equal(plan.recommendedBump, 'minor');
      assert.equal(plan.nextVersion, '0.63.0');
      assert.equal(plan.nextTag, 'v0.63.0');
      assert.equal(plan.surfaces.go, true);
      assert.equal(plan.surfaces.js, true);
      assert.deepEqual(plan.surfaces.jsPackages, ['core']);
      assert.equal(plan.surfaces.plugin, false);
      assert.match(plan.changelog, /### Features[\s\S]*Add reconnect hook/);
      assert.match(plan.changelog, /### Bug Fixes[\s\S]*Fix shutdown race/);

      const updated = applyLockstepVersion(dir, plan.nextVersion);
      assert.equal(updated.length, 6);
      assert.equal(JSON.parse(readFileSync(join(dir, 'packages/core/package.json'), 'utf8')).version, '0.63.0');
      assert.equal(JSON.parse(readFileSync(join(dir, 'packages/opencode/package.json'), 'utf8')).version, '0.63.0');
      assert.equal(
        JSON.parse(readFileSync(join(dir, 'marketplace/plugins/avenor/.claude-plugin/plugin.json'), 'utf8')).version,
        '0.63.0'
      );
      assert.equal(
        JSON.parse(readFileSync(join(dir, '.claude-plugin/marketplace.json'), 'utf8')).plugins[0].version,
        '0.63.0'
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('renders a clean fallback changelog when unifying versions with no code commits', () => {
    const body = renderChangelog([], '0.62.1');
    assert.match(body, /^## v0\.62\.1/);
    assert.match(body, /Align lockstep versions/);
  });

  it('rejects malformed explicit --version overrides with a clear error', () => {
    const { dir } = makeTempRepo();
    try {
      assert.throws(
        () => buildReleasePlan(dir, { version: '1.2' }),
        /refusing invalid semver: 1\.2/
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
