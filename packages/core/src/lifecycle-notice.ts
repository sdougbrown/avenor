// The lifecycle notice the supervisor pushes to a spawning parent's broker
// inbox (internal/stable/lifecycle_notify.go formatParentLifecycleNotice).
// Both host surfaces (pi, opencode) gate on the same prose prefix the Go
// formatter writes, so the parser lives here once and is pinned to the Go
// format by schemas/lifecycle_notice.conformance.json: a reworded prefix or
// status vocabulary fails the Go test and the TS test together.

export const LIFECYCLE_PREFIX = '[avenor lifecycle: '

/** Header line: the label as Go %q-quoted it, then the child run id. */
const HEADER_RE = /^ run "(?:[^"\\]|\\.)*" \(([^)]+)\)/

export interface LifecycleNotice {
  /** The transition the supervisor reports, verbatim from the header. */
  status: string
  /** The child run id the header names — the id a consumer resolves the
   * tracked run by, since the broker stamps the row with the child's own
   * identity and a consumer cannot know which of its run ids it maps to. */
  childId: string
  /** Everything the notice carries after its header line, verbatim: the
   * child's result in the body the supervisor wrote it, already clipped to a
   * whole result or to a labelled tail, with the result hint when one
   * applies. Empty when the notice carries no body. */
  body: string
}

/**
 * Parse one pushed lifecycle notice. Undefined when the text does not open
 * with the reserved prefix or the header does not name a child run — a
 * consumer treats undefined as an ordinary peer message and delivers it
 * verbatim.
 */
export function parseLifecycleNotice(text: string): LifecycleNotice | undefined {
  if (!text.startsWith(LIFECYCLE_PREFIX)) return undefined
  const end = text.indexOf(']', LIFECYCLE_PREFIX.length)
  if (end === -1) return undefined
  const status = text.slice(LIFECYCLE_PREFIX.length, end)
  const rest = text.slice(end + 1)
  // The label is Go %q-quoted, so interior quotes arrive escaped and the
  // quoted run must allow escape pairs; a bare [^"]* would stop at the first
  // escaped quote and unparse a perfectly well-formed notice.
  const header = HEADER_RE.exec(rest)
  if (!header) return undefined
  const lineEnd = rest.indexOf('\n')
  const body = lineEnd === -1 ? '' : rest.slice(lineEnd + 1)
  return { status, childId: header[1], body }
}

/**
 * A fence no line of text can close: longer than the longest run of backticks
 * in it, and never shorter than the three that open a fenced block. A host
 * renders a child's own words between two of these, so a code fence the child
 * wrote stays inside the block instead of ending it.
 */
export function codeFence(text: string): string {
  let longest = 0
  for (const run of text.match(/`+/g) ?? []) longest = Math.max(longest, run.length)
  return '`'.repeat(Math.max(3, longest + 1))
}
