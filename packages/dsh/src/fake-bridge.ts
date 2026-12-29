import type { BridgeNotification } from '@dougbots/avenor-core'
import type { DshBridge } from './messaging.js'

export function fakeBridge() {
  const calls: unknown[] = []
  let notify: ((n: BridgeNotification) => void) | undefined
  const bridge: DshBridge = {
    async start() {
      calls.push('start')
      return { protocol_version: 1, mode: 'host', host: 'dsh' }
    },
    async sessionBind(params) {
      calls.push(params)
      return { run_id: 'bound', label: 'parent' }
    },
    async sessionInbound(id, active) { calls.push([id, active]) },
    onNotification(listener) {
      notify = listener
      return () => { notify = undefined }
    },
    async toolCall(tool, args, opts) {
      calls.push([tool, args, opts])
      return { text: 'canonical text', structured: { outcome: 'sent' }, is_error: false }
    },
    async close() { calls.push('close') },
  }
  return { bridge, calls, emit: (n: BridgeNotification) => notify?.(n) }
}
