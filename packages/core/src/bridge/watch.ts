import type { BridgeClient } from './client.js'
import type { BridgeNotification, BridgeRunClosedNotification, BridgeRunSnapshot, BridgeRunWatchParams } from './protocol.js'

export async function openRunWatch(
  bridge: Pick<BridgeClient, 'runWatch' | 'runUnwatch' | 'onNotification'>,
  params: BridgeRunWatchParams,
  observer: {
    latestSeq?: number
    snapshot(value: BridgeRunSnapshot): void
    closed(value: BridgeRunClosedNotification['params']): void
  },
) {
  let watchId: string | undefined
  let closed = false
  let latest = observer.latestSeq
  const buffered: BridgeNotification[] = []
  function apply(value: BridgeRunSnapshot) {
    if (latest !== undefined && value.latest_seq !== undefined && value.latest_seq < latest && !value.ended) return
    latest = value.latest_seq ?? latest
    observer.snapshot(value)
  }
  function receive(event: BridgeNotification) {
    if (closed || (event.method !== 'run.snapshot' && event.method !== 'run.closed')) return
    if (event.params.run_id !== params.run_id) return
    if (!watchId) {
      buffered.push(event)
      return
    }
    if (event.params.watch_id !== watchId) return
    if (event.method === 'run.snapshot') return apply(event.params.snapshot)
    closed = true
    unsubscribe()
    if (event.params.final_snapshot) apply(event.params.final_snapshot)
    observer.closed(event.params)
  }
  const unsubscribe = bridge.onNotification(receive)
  async function close() {
    if (closed) return
    closed = true
    unsubscribe()
    if (watchId) await bridge.runUnwatch(watchId).catch(() => {})
  }
  try {
    const result = await bridge.runWatch(params)
    watchId = result.watch_id
    if (result.snapshot) apply(result.snapshot)
    // The reply and first notifications can arrive in one stdout chunk.
    for (const event of buffered.splice(0)) receive(event)
    return { watchId, get closed() { return closed }, close }
  } catch (error) {
    await close()
    throw error
  }
}
