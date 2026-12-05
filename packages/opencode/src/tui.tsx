// The host's Solid runtime is reached through OpenCode's loader virtual
// modules, not bare specifiers. A bare `solid-js` import from the installed
// package binds this file to a second Solid instance whose updates the
// renderer never observes, so the panel paints once and freezes
// (anomalyco/opencode#39986, #48883, #62289). JSX syntax would regenerate a
// bare jsx-runtime import inside the loader's blind spot, so the tree below
// calls `jsx` directly with accessor props, the shape the Solid transform
// emits for local plugins.
//
// This file ships unbuilt (package.json `files` lists it raw; nothing here
// compiles or tests it). Do not re-add JSX syntax or bare
// `solid-js` / `@opentui/*` imports — no local check would fail, but the
// installed panel would freeze again.
import { createEffect, createMemo, createSignal, Index, onCleanup, Show } from 'opentui:runtime-module:solid-js'
import { Fragment, jsx, jsxs } from 'opentui:runtime-module:%40opentui%2Fsolid%2Fjsx-runtime'
import { Plugin, usePlugin } from 'opentui:runtime-module:%40opencode%2Fplugin%2Ftui'
import type { PanelInput } from '@opencode/plugin/tui/context'
import { AvenorPanel, type PanelRun, type PanelSnapshot, type PanelTranscript } from './panel-rpc.js'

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

  return jsx('box', {
    flexDirection: 'column',
    flexGrow: 1,
    paddingX: 1,
    get children() {
      return [
        jsx('text', { fg: context.theme.text.base, children: 'Avenor Runs' }),
        jsx('text', {
          fg: context.theme.text.muted,
          onMouseDown: () => void chooseRun(),
          children: 'r Pick run · f Full screen · Esc Close',
        }),
        jsx(Show, {
          get when() { return unavailable() },
          get children() {
            return jsx('text', { fg: context.theme.text.muted, children: 'Could not refresh runs. Retrying…' })
          },
        }),
        jsx(Show, {
          get when() { return selected() },
          get fallback() {
            return jsx('text', {
              fg: context.theme.text.muted,
              get children() {
                return !snapshot()
                  ? (unavailable() ? '' : 'Loading runs…')
                  : snapshot()?.runs.length ? 'Press r to pick a run.' : 'No Avenor runs in this session.'
              },
            })
          },
          children: (run: () => PanelRun) => jsxs(Fragment, {
            get children() {
              return [
                jsx('text', {
                  fg: context.theme.text.base,
                  get children() { return `${run().label} · ${run().status}` },
                }),
                jsx(Show, {
                  get when() { return run().runId },
                  keyed: true,
                  get children() {
                    return jsx('scrollbox', {
                      flexGrow: 1,
                      minHeight: 0,
                      stickyScroll: true,
                      stickyStart: 'bottom',
                      get focused() { return props.panel.focused },
                      get children() {
                        return jsx(Show, {
                          get when() { return snapshot()?.transcript.length },
                          get fallback() {
                            return jsx('text', { fg: context.theme.text.muted, children: 'No transcript yet.' })
                          },
                          get children() {
                            return jsx(Index, {
                              get each() { return snapshot()?.transcript },
                              children: (entry: () => PanelTranscript[number]) => jsx('box', {
                                flexDirection: 'column',
                                marginTop: 1,
                                get children() {
                                  return [
                                    jsx('text', {
                                      fg: context.theme.text.muted,
                                      get children() { return entry().kind },
                                    }),
                                    jsx('text', {
                                      fg: context.theme.text.base,
                                      wrapMode: 'word',
                                      selectable: true,
                                      get children() { return entry().text },
                                    }),
                                  ]
                                },
                              }),
                            })
                          },
                        })
                      },
                    })
                  },
                }),
              ]
            },
          }),
        }),
      ]
    },
  })
}

export default Plugin.define({
  id: 'dougbots.avenor.tui',
  setup(context) {
    const disposePanel = context.ui.slot({
      append: 'session.panel',
      render: panel => jsx(Show, {
        get when() { return panel.name === AvenorPanel.id && panel.sessionID },
        keyed: true,
        children: (sessionID: string) => jsx(Runs, { panel, sessionID }),
      }),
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
