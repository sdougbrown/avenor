#!/usr/bin/env node
import { runBridgeCli } from './index.js'

try {
  process.exit(await runBridgeCli(process.argv.slice(2)))
} catch (err) {
  console.error(err instanceof Error ? err.message : String(err))
  process.exit(1)
}
