import { execFileSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

export function testWorktree() {
  const root = mkdtempSync(join(tmpdir(), 'peer-git-'))
  const main = join(root, 'avenor')
  const cwd = join(root, 'unrelated-slug')
  execFileSync('git', ['init', '-q', main])
  execFileSync('git', ['-C', main, '-c', 'user.name=test', '-c', 'user.email=test@example.org', 'commit', '-qm', 'seed', '--allow-empty'])
  execFileSync('git', ['-C', main, 'worktree', 'add', '-q', '--detach', cwd])
  return { main, cwd, root, cleanup: () => rmSync(root, { recursive: true, force: true }) }
}
