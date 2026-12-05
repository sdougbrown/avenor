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
  import type { JSX } from '@opentui/solid/jsx-runtime'

  // The element map is open (any string matches its index signature) and a
  // permissive overload would swallow excess-property failures, so component
  // calls take a plain props record while string tags are closed to the tags
  // this file uses. A typo'd tag or intrinsic prop now fails typecheck; only
  // props passed to components stay unchecked.
  type IntrinsicTag = 'box' | 'text' | 'scrollbox'
  export function jsx<K extends IntrinsicTag>(type: K, props: JSX.IntrinsicElements[K]): JSX.Element
  export function jsx(type: (...args: any[]) => any, props: Record<string, any>): JSX.Element
  export const jsxs: typeof jsx
  export function Fragment(props: { children?: JSX.Element }): JSX.Element
}

declare module 'opentui:runtime-module:%40opencode%2Fplugin%2Ftui' {
  export * from '@opencode/plugin/tui'
}
