import { spawnSync } from 'node:child_process'
import * as fs from 'node:fs'
import * as os from 'node:os'
import * as path from 'node:path'

let cachedWindowsBin: string | null = null

/**
 * Return an executable path for the fake avenor supervisor fixture.
 *
 * Unix executes the TypeScript fixture directly through its `#!/usr/bin/env bun`
 * shebang. Windows `CreateProcess` cannot spawn shebang scripts directly, so
 * compile the fixture once into a cached native executable with Bun.
 */
export function resolveFakeAvenorBinary(): string {
  const scriptPath = path.resolve(import.meta.dir, 'fake-avenor.ts')
  if (process.platform !== 'win32') {
    return scriptPath
  }
  if (cachedWindowsBin && fs.existsSync(cachedWindowsBin)) {
    return cachedWindowsBin
  }
  const outPath = path.join(os.tmpdir(), 'avenor-test-fake-avenor.exe')
  const srcMtime = Math.max(
    fs.statSync(scriptPath).mtimeMs,
    fs.statSync(path.resolve(import.meta.dir, 'owner-gate.ts')).mtimeMs,
  )
  const needsBuild = !fs.existsSync(outPath) || fs.statSync(outPath).mtimeMs < srcMtime
  if (needsBuild) {
    const tmpOut = `${outPath}.${process.pid}.${Date.now()}.exe`
    const res = spawnSync(process.execPath, ['build', '--compile', scriptPath, '--outfile', tmpOut], {
      stdio: 'pipe',
      encoding: 'utf8',
    })
    if (res.status !== 0) {
      throw new Error(`failed to compile fake-avenor.ts for Windows tests: ${res.stderr || res.stdout}`)
    }
    try {
      fs.renameSync(tmpOut, outPath)
    } catch {
      if (fs.existsSync(outPath)) {
        try {
          fs.unlinkSync(tmpOut)
        } catch {}
      } else {
        throw new Error(`failed to move compiled fake-avenor binary to ${outPath}`)
      }
    }
  }
  cachedWindowsBin = outPath
  return outPath
}
