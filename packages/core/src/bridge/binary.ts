import { execFileSync } from 'node:child_process'
import * as fs from 'node:fs'
import * as os from 'node:os'
import * as path from 'node:path'
import { installerBinaryPath } from '../install-path.js'

const windows = process.platform === 'win32'
const executable = windows ? 'avenor.exe' : 'avenor'

export function findAvenorBinary(): string {
  const envBin = process.env.AVENOR_BIN
  if (envBin) {
    try {
      fs.accessSync(envBin, fs.constants.X_OK)
      return envBin
    } catch {
      throw new Error(`AVENOR_BIN path not executable: ${envBin}`)
    }
  }

  try {
    const binPath = execFileSync(windows ? 'where' : 'which', [executable], {
      encoding: 'utf-8', env: process.env, stdio: ['ignore', 'pipe', 'ignore'],
    }).trim().split(/\r?\n/)[0]
    if (binPath) {
      fs.accessSync(binPath, fs.constants.X_OK)
      return binPath
    }
  } catch {
    // which failed or returned empty
  }

  try {
    const installPath = installerBinaryPath() + (windows ? '.exe' : '')
    fs.accessSync(installPath, fs.constants.X_OK)
    return installPath
  } catch {
    // installer-managed binary not found
  }

  const homeBin = path.join(os.homedir(), '.botfiles', 'bin', executable)
  try {
    fs.accessSync(homeBin, fs.constants.X_OK)
    return homeBin
  } catch {
    // not found
  }

  throw new Error(
    'avenor binary not found. Install it with ' +
      '`curl -fsSL https://avenor.douggo.com/install.sh | sh`, set ' +
      "AVENOR_BIN=/path/to/avenor, or ensure 'avenor' is on PATH.",
  )
}
