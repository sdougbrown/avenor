/** @jsxImportSource @opentui/solid */
import { Plugin, usePlugin } from '@opencode/plugin/tui'
import type { PanelInput } from '@opencode/plugin/tui/context'
import { createEffect, createMemo, createSignal, Index, onCleanup, Show } from 'solid-js'
import { AvenorPanel, type PanelSnapshot } from './panel-rpc.js'

function Runs(props: { panel: PanelInput; sessionID: string }) {
  const context = usePlugin()
  const rpc = context.client.rpc(AvenorPanel)
  const [runId, select] = createSignal<string>()
  const [snapshot, setSnapshot] = createSignal<PanelSnapshot>()
  const [unavailable, setUnavailable] = createSignal(false)
  const selected = createMemo(() => {
    const runs = snapshot()?.runs ?? []
    return runId() ? runs.find(run => run.runId === runId()) : runs.length === 1 ? runs[0] : undefined
  })
  async function chooseRun() {
    const runs = snapshot()?.runs ?? []
    if (!runs.length) return
    const choice = await context.ui.dialog.select({
      title: 'Avenor Runs',
      current: selected()?.runId,
      options: runs.map(run => ({ title: run.label, value: run.runId, description: `${run.status} · ${run.runId}` })),
    })
    if (choice && choice !== selected()?.runId) {
      setSnapshot(previous => previous && { ...previous, transcript: [] })
      select(choice)
    }
  }

  createEffect(() => {
    const sessionID = props.sessionID
    const selection = runId()
    const stopped = new AbortController()
    let timer: ReturnType<typeof setTimeout> | undefined
    async function refresh() {
      try {
        const next = await rpc.snapshot({ sessionID, ...(selection && { runId: selection }) }, {
          signal: AbortSignal.any([stopped.signal, AbortSignal.timeout(5_000)]),
          location: context.location,
        }) as PanelSnapshot
        if (stopped.signal.aborted) return
        setSnapshot(next)
        setUnavailable(false)
        if (selection && !next.runs.some(run => run.runId === selection)) select(undefined)
        else if (!selection && next.runs.length === 1) select(next.runs[0].runId)
      } catch {
        if (!stopped.signal.aborted) setUnavailable(true)
      } finally {
        if (!stopped.signal.aborted) timer = setTimeout(() => void refresh(), 750)
      }
    }
    onCleanup(() => {
      stopped.abort()
      clearTimeout(timer)
    })
    void refresh()
  })

  context.keymap.layer(() => ({
    commands: [
      { id: 'dougbots.avenor.choose', bind: 'r', run: chooseRun },
      { id: 'dougbots.avenor.fullscreen', bind: 'f', run: props.panel.toggleFullscreen },
      { id: 'dougbots.avenor.close', bind: 'escape', run: props.panel.close },
    ],
  }))

  return (
    <box flexDirection="column" flexGrow={1} paddingX={1}>
      <text fg={context.theme.text.base}>Avenor Runs</text>
      <text fg={context.theme.text.muted} onMouseDown={() => void chooseRun()}>r Pick run · f Full screen · Esc Close</text>
      <Show when={unavailable()}>
        <text fg={context.theme.text.muted}>Could not refresh runs. Retrying…</text>
      </Show>
      <Show when={selected()} fallback={
        <text fg={context.theme.text.muted}>
          {!snapshot() ? (unavailable() ? '' : 'Loading runs…') : snapshot()?.runs.length ? 'Press r to pick a run.' : 'No Avenor runs in this session.'}
        </text>
      }>
        {run => <>
          <text fg={context.theme.text.base}>{run().label} · {run().status}</text>
          <Show when={run().runId} keyed>
            <scrollbox flexGrow={1} minHeight={0} stickyScroll stickyStart="bottom" focused={props.panel.focused}>
              <Show when={snapshot()?.transcript.length} fallback={<text fg={context.theme.text.muted}>No transcript yet.</text>}>
                <Index each={snapshot()?.transcript}>{entry => (
                  <box flexDirection="column" marginTop={1}>
                    <text fg={context.theme.text.muted}>{entry().kind}</text>
                    <text fg={context.theme.text.base} wrapMode="word" selectable>{entry().text}</text>
                  </box>
                )}</Index>
              </Show>
            </scrollbox>
          </Show>
        </>}
      </Show>
    </box>
  )
}

export default Plugin.define({
  id: 'dougbots.avenor.tui',
  setup(context) {
    const disposePanel = context.ui.slot({
      append: 'session.panel',
      render: panel => (
        <Show when={panel.name === AvenorPanel.id && panel.sessionID} keyed>
          {sessionID => <Runs panel={panel} sessionID={sessionID} />}
        </Show>
      ),
    })
    const disposeApp = context.ui.slot({
      append: 'app',
      render: () => {
        context.keymap.layer(() => ({
          mode: 'global',
          commands: [{
            id: 'dougbots.avenor.open',
            title: 'Open Avenor Runs',
            palette: true,
            slash: { name: 'avenor' },
            enabled: () => context.ui.router.current().type === 'session',
            run: () => { context.ui.panel.open(AvenorPanel.id) },
          }],
        }))
        return null
      },
    })
    return () => {
      disposeApp()
      disposePanel()
    }
  },
})
