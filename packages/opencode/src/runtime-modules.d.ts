/**
 * The runtime modules OpenCode's terminal UI (TUI) loader injects for plugin
 * code. tui.tsx imports the host's Solid runtime through these ids; see the
 * note there for why bare specifiers cannot be used from an installed
 * package.
 *
 * `jsx` is typed loosely (per-call props are unchecked, like the string-tag
 * JSX it replaces); it still returns the renderer's JSX.Element so slot
 * renders and component returns keep their expected shape.
 */
declare module 'opentui:runtime-module:solid-js' {
  export * from 'solid-js'
}

declare module 'opentui:runtime-module:%40opentui%2Fsolid%2Fjsx-runtime' {
  import type { JSX as SolidJSX } from 'solid-js'

  export function jsx(type: any, props?: Record<string, any> | null): SolidJSX.Element
  export const jsxs: typeof jsx
  export function Fragment(props: { children?: SolidJSX.Element }): SolidJSX.Element
}

declare module 'opentui:runtime-module:%40opencode%2Fplugin%2Ftui' {
  export * from '@opencode/plugin/tui'
}
