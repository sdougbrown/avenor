#!/usr/bin/env node
import { execFileSync } from 'node:child_process';
import { existsSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const SEMVER_RE = /^v?(\d+)\.(\d+)\.(\d+)$/;

const PLUGIN_MANIFEST_PATHS = [
  'marketplace/plugins/avenor/.claude-plugin/plugin.json',
  'marketplace/plugins/avenor/.codex-plugin/plugin.json',
  'marketplace/plugins/avenor/.antigravity-plugin/plugin.json',
];
const MARKETPLACE_MANIFEST_PATH = '.claude-plugin/marketplace.json';

const FEATURE_EMOJIS = new Set(['✨', '🪟', '🚀', '➕', '🎉', '🔥', '⚡', '🌟', '🆕', '🧩']);
const FIX_EMOJIS = new Set(['🐛', '🔒', '🚑', '🩹', '🛡']);
const BUMP_SUBJECT_RE = /^(?:🐪|🔖|🚀)\s*(?:bump:|packages bump:|plugin bump:|release:)/i;

export function parseSemver(raw) {
  if (typeof raw !== 'string') return null;
  const match = raw.trim().match(SEMVER_RE);
  if (!match) return null;
  return {
    major: Number(match[1]),
    minor: Number(match[2]),
    patch: Number(match[3]),
  };
}

export function formatSemver(v) {
  return `${v.major}.${v.minor}.${v.patch}`;
}

export function compareSemver(a, b) {
  if (a.major !== b.major) return a.major - b.major;
  if (a.minor !== b.minor) return a.minor - b.minor;
  return a.patch - b.patch;
}

export function maxSemver(versions) {
  let best = null;
  for (const raw of versions) {
    const parsed = typeof raw === 'string' ? parseSemver(raw) : raw;
    if (!parsed) continue;
    if (!best || compareSemver(parsed, best) > 0) {
      best = parsed;
    }
  }
  return best;
}

export function bumpSemver(version, kind) {
  const v = typeof version === 'string' ? parseSemver(version) : version;
  if (!v) {
    throw new Error(`invalid semver: ${version}`);
  }
  if (kind === 'minor') {
    return { major: v.major, minor: v.minor + 1, patch: 0 };
  }
  if (kind === 'patch') {
    return { major: v.major, minor: v.minor, patch: v.patch + 1 };
  }
  if (kind === 'none') {
    return { ...v };
  }
  throw new Error(`unsupported bump kind: ${kind}`);
}

export function isBumpCommit(subject) {
  return BUMP_SUBJECT_RE.test(subject.trim());
}

function leadingEmoji(subject) {
  const trimmed = subject.trim();
  const [first] = trimmed.split(/\s+/, 1);
  if (!first) return '';
  // Strip variation selector-16 so e.g. 🛡️ matches 🛡 reliably.
  return first.replace(/\uFE0F/g, '');
}

export function classifyCommit(subject) {
  const trimmed = subject.trim();
  if (isBumpCommit(trimmed)) {
    return 'bump';
  }
  const token = leadingEmoji(trimmed);
  if (FEATURE_EMOJIS.has(token)) {
    return 'feature';
  }
  if (FIX_EMOJIS.has(token)) {
    return 'fix';
  }
  // Conventional commit fallback (with or without leading emoji).
  const stripped = trimmed.replace(/^[^\p{L}\p{N}]+/u, '');
  if (/^feat(?:\([^)]*\))?!?:/i.test(stripped)) {
    return 'feature';
  }
  if (/^fix(?:\([^)]*\))?!?:/i.test(stripped)) {
    return 'fix';
  }
  return 'maintenance';
}

export function classifyFile(filePath) {
  const p = filePath.replace(/\\/g, '/');
  if (
    p.startsWith('cmd/') ||
    p.startsWith('internal/') ||
    p.startsWith('client/') ||
    p === 'go.mod' ||
    p === 'go.sum'
  ) {
    return 'go';
  }
  if (p.startsWith('schemas/')) {
    return 'schemas';
  }
  if (p.startsWith('packages/')) {
    if (/(?:^|\/)(?:[^/]+\.test\.[^/]+|test\/)/.test(p)) {
      return 'js-test';
    }
    return 'js';
  }
  if (p.startsWith('marketplace/') || p.startsWith('.claude-plugin/')) {
    return 'plugin';
  }
  if (p.startsWith('docs/') || p === 'README.md' || p.endsWith('.md')) {
    return 'docs';
  }
  if (
    p.startsWith('.github/') ||
    p.startsWith('scripts/') ||
    p === '.goreleaser.yaml' ||
    p === 'mise.toml'
  ) {
    return 'ci';
  }
  return 'other';
}

export function summarizeSurfaces(commits) {
  const counts = {
    go: 0,
    js: 0,
    'js-test': 0,
    plugin: 0,
    docs: 0,
    ci: 0,
    other: 0,
  };
  const jsPackages = new Set();

  for (const commit of commits) {
    if (commit.kind === 'bump') continue;
    const touched = new Set();
    for (const file of commit.files) {
      const surface = classifyFile(file);
      if (surface === 'schemas') {
        touched.add('go');
        touched.add('js');
      } else {
        touched.add(surface);
      }
      if (surface === 'js') {
        const parts = file.replace(/\\/g, '/').split('/');
        if (parts[0] === 'packages' && parts[1]) {
          jsPackages.add(parts[1]);
        }
      }
    }
    for (const s of touched) {
      counts[s] = (counts[s] || 0) + 1;
    }
  }

  return {
    go: counts.go > 0,
    js: counts.js > 0,
    jsTestOnly: counts.js === 0 && counts['js-test'] > 0,
    plugin: counts.plugin > 0,
    docs: counts.docs > 0,
    ci: counts.ci > 0,
    jsPackages: [...jsPackages].sort(),
    counts,
  };
}

export function recommendBump(commits, surfaces, versionSkewed) {
  const meaningful = commits.filter((c) => c.kind !== 'bump');
  if (meaningful.length === 0) {
    return versionSkewed ? 'patch' : 'none';
  }
  const hasFeature = meaningful.some((c) => c.kind === 'feature');
  if (hasFeature && (surfaces.go || surfaces.js || surfaces.plugin)) {
    return 'minor';
  }
  return 'patch';
}

export function renderChangelog(commits, nextVersion) {
  const meaningful = commits.filter((c) => c.kind !== 'bump');
  const groups = [
    { key: 'feature', title: 'Features', items: [] },
    { key: 'fix', title: 'Bug Fixes', items: [] },
    { key: 'maintenance', title: 'Maintenance & Docs', items: [] },
  ];
  const byKey = Object.fromEntries(groups.map((g) => [g.key, g]));

  for (const commit of meaningful) {
    const bucket = byKey[commit.kind] || byKey.maintenance;
    bucket.items.push(`- ${commit.subject} (\`${commit.shortSha}\`)`);
  }

  const lines = [`## v${nextVersion}`, ''];
  let wroteAny = false;
  for (const group of groups) {
    if (group.items.length === 0) continue;
    wroteAny = true;
    lines.push(`### ${group.title}`, '', ...group.items, '');
  }
  if (!wroteAny) {
    lines.push('- Align lockstep versions across Go CLI, JS packages, and marketplace plugin.', '');
  }
  return lines.join('\n').trimEnd() + '\n';
}

function runGit(cwd, args) {
  return execFileSync('git', args, {
    cwd,
    encoding: 'utf8',
    maxBuffer: 16 * 1024 * 1024,
  }).trim();
}

export function findLatestTag(cwd) {
  const out = runGit(cwd, ['tag', '--list', 'v*.*.*', '--sort=-v:refname']);
  if (!out) return null;
  for (const line of out.split(/\r?\n/)) {
    const tag = line.trim();
    if (parseSemver(tag)) {
      return tag;
    }
  }
  return null;
}

export function readCurrentVersions(cwd) {
  const tag = findLatestTag(cwd);
  const corePkgPath = join(cwd, 'packages/core/package.json');
  const pluginPath = join(cwd, PLUGIN_MANIFEST_PATHS[0]);
  const js = existsSync(corePkgPath)
    ? JSON.parse(readFileSync(corePkgPath, 'utf8')).version ?? null
    : null;
  const plugin = existsSync(pluginPath)
    ? JSON.parse(readFileSync(pluginPath, 'utf8')).version ?? null
    : null;
  return {
    tag: tag ? tag.replace(/^v/, '') : null,
    tagRef: tag,
    js,
    plugin,
  };
}

export function collectCommits(cwd, sinceRef, toRef = 'HEAD') {
  const range = sinceRef ? `${sinceRef}..${toRef}` : toRef;
  const raw = runGit(cwd, [
    'log',
    range,
    '--no-merges',
    '--format=COMMIT%x1f%H%x1f%h%x1f%s',
    '--name-only',
  ]);
  if (!raw) return [];

  const commits = [];
  let current = null;
  for (const line of raw.split(/\r?\n/)) {
    if (line.startsWith('COMMIT\x1f')) {
      const [, sha, shortSha, subject] = line.split('\x1f');
      current = {
        sha,
        shortSha,
        subject,
        kind: classifyCommit(subject),
        files: [],
      };
      commits.push(current);
    } else if (current && line.trim()) {
      current.files.push(line.trim());
    }
  }
  return commits;
}

export function applyLockstepVersion(cwd, version) {
  if (!parseSemver(version)) {
    throw new Error(`refusing to apply invalid semver: ${version}`);
  }
  const updated = [];
  const packagesDir = join(cwd, 'packages');
  if (existsSync(packagesDir)) {
    for (const entry of readdirSync(packagesDir, { withFileTypes: true })) {
      if (!entry.isDirectory()) continue;
      const pkgPath = join(packagesDir, entry.name, 'package.json');
      if (!existsSync(pkgPath)) continue;
      const pkg = JSON.parse(readFileSync(pkgPath, 'utf8'));
      pkg.version = version;
      writeFileSync(pkgPath, JSON.stringify(pkg, null, 2) + '\n');
      updated.push(`packages/${entry.name}/package.json`);
    }
  }

  for (const rel of PLUGIN_MANIFEST_PATHS) {
    const abs = join(cwd, rel);
    if (!existsSync(abs)) continue;
    const manifest = JSON.parse(readFileSync(abs, 'utf8'));
    manifest.version = version;
    writeFileSync(abs, JSON.stringify(manifest, null, 2) + '\n');
    updated.push(rel);
  }

  const marketplaceAbs = join(cwd, MARKETPLACE_MANIFEST_PATH);
  if (existsSync(marketplaceAbs)) {
    const marketplace = JSON.parse(readFileSync(marketplaceAbs, 'utf8'));
    if (Array.isArray(marketplace.plugins)) {
      for (const plugin of marketplace.plugins) {
        plugin.version = version;
      }
      writeFileSync(marketplaceAbs, JSON.stringify(marketplace, null, 2) + '\n');
      updated.push(MARKETPLACE_MANIFEST_PATH);
    }
  }

  return updated.sort();
}

export function buildReleasePlan(cwd, options = {}) {
  const current = readCurrentVersions(cwd);
  const sinceRef = options.since ?? current.tagRef;
  const toRef = options.to ?? 'HEAD';
  const baseSemver = maxSemver([current.tag, current.js, current.plugin]) ?? {
    major: 0,
    minor: 0,
    patch: 0,
  };
  const baseVersion = formatSemver(baseSemver);
  const versionSkewed =
    (current.js !== null && current.js !== baseVersion) ||
    (current.plugin !== null && current.plugin !== baseVersion);

  const commits = collectCommits(cwd, sinceRef, toRef);
  const surfaces = summarizeSurfaces(commits);
  const recommendedBump = recommendBump(commits, surfaces, versionSkewed);

  let bump = options.bump ?? 'auto';
  if (bump === 'auto') {
    bump = recommendedBump === 'none' ? 'patch' : recommendedBump;
  }

  let nextVersion;
  if (options.version) {
    const parsed = parseSemver(options.version);
    if (!parsed) {
      throw new Error(`refusing invalid semver: ${options.version}`);
    }
    nextVersion = formatSemver(parsed);
  } else {
    nextVersion = formatSemver(bumpSemver(baseSemver, bump));
  }

  const changelog = renderChangelog(commits, nextVersion);

  return {
    sinceRef,
    toRef,
    current,
    baseVersion,
    versionSkewed,
    recommendedBump,
    selectedBump: options.version ? 'explicit' : bump,
    nextVersion,
    nextTag: `v${nextVersion}`,
    commitCount: commits.filter((c) => c.kind !== 'bump').length,
    surfaces,
    commits,
    changelog,
  };
}

function formatHuman(plan, updatedFiles) {
  const lines = [
    `Current versions:`,
    `  Go tag:   ${plan.current.tag ? 'v' + plan.current.tag : '(none)'}`,
    `  JS pkgs:  ${plan.current.js ? 'v' + plan.current.js : '(none)'}`,
    `  Plugin:   ${plan.current.plugin ? 'v' + plan.current.plugin : '(none)'}`,
    `  Lockstep base: v${plan.baseVersion}${plan.versionSkewed ? ' (will unify skewed manifests)' : ''}`,
    '',
    `Changes since ${plan.sinceRef ?? 'start'} (${plan.commitCount} commit(s)):`,
    `  Go CLI/libs: ${plan.surfaces.go ? 'yes' : 'no'}`,
    `  JS packages: ${plan.surfaces.js ? `yes (${plan.surfaces.jsPackages.join(', ')})` : plan.surfaces.jsTestOnly ? 'tests only' : 'no'}`,
    `  Plugin:      ${plan.surfaces.plugin ? 'yes' : 'no'}`,
    `  Docs / CI:   ${plan.surfaces.docs || plan.surfaces.ci ? 'yes' : 'no'}`,
    '',
    `Recommended bump: ${plan.recommendedBump}`,
    `Selected version: v${plan.nextVersion} (${plan.selectedBump})`,
    '',
    plan.changelog.trimEnd(),
  ];
  if (updatedFiles && updatedFiles.length > 0) {
    lines.push('', `Updated ${updatedFiles.length} manifest(s):`, ...updatedFiles.map((f) => `  - ${f}`));
  }
  return lines.join('\n') + '\n';
}

function parseArgs(argv) {
  const opts = {
    bump: 'auto',
    json: false,
    changelogOnly: false,
    apply: false,
    cwd: process.cwd(),
  };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--json') {
      opts.json = true;
    } else if (arg === '--changelog-only') {
      opts.changelogOnly = true;
    } else if (arg === '--apply') {
      opts.apply = true;
    } else if (arg === '--bump') {
      opts.bump = argv[++i];
    } else if (arg === '--version') {
      opts.version = argv[++i];
    } else if (arg === '--since') {
      opts.since = argv[++i];
    } else if (arg === '--to') {
      opts.to = argv[++i];
    } else if (arg === '--cwd') {
      opts.cwd = resolve(argv[++i]);
    } else if (arg === '-h' || arg === '--help') {
      opts.help = true;
    } else {
      throw new Error(`unknown argument: ${arg}`);
    }
  }
  return opts;
}

function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.help) {
    process.stdout.write(
      'Usage: node scripts/release-plan.mjs [--bump auto|minor|patch] [--version X.Y.Z] [--since <ref>] [--to <ref>] [--apply] [--json] [--changelog-only]\n'
    );
    return;
  }

  const plan = buildReleasePlan(opts.cwd, opts);
  let updatedFiles = [];
  if (opts.apply) {
    updatedFiles = applyLockstepVersion(opts.cwd, plan.nextVersion);
  }

  if (opts.json) {
    process.stdout.write(JSON.stringify({ ...plan, updatedFiles }, null, 2) + '\n');
  } else if (opts.changelogOnly) {
    process.stdout.write(plan.changelog);
  } else {
    process.stdout.write(formatHuman(plan, updatedFiles));
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  main();
}
