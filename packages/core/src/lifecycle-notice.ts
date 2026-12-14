// The lifecycle notice the supervisor pushes to a spawning parent's broker
// inbox (internal/stable/lifecycle_notify.go formatParentLifecycleNotice).
// Both host surfaces (pi, opencode) gate on the same prose prefix the Go
// formatter writes, so the parser lives here once and is pinned to the Go
// format by schemas/lifecycle_notice.conformance.json: a reworded prefix or
// status vocabulary fails the Go test and the TS test together.

export const LIFECYCLE_PREFIX = '[avenor lifecycle: '

export interface LifecycleNotice {
  /** The transition the supervisor reports, verbatim from the header. */
  status: string
  /** The child run id the header names — the id a consumer resolves the
   * tracked run by, since the broker stamps the row with the child's own
   * identity and a consumer cannot know which of its run ids it maps to. */
  childId: string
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
  // The label is Go %q-quoted, so interior quotes arrive escaped and the
  // quoted run must allow escape pairs; a bare [^"]* would stop at the first
  // escaped quote and unparse a perfectly well-formed notice.
  const header = /^ run "(?:[^"\\]|\\.)*" \(([^)]+)\)/.exec(text.slice(end + 1))
  if (!header) return undefined
  return { status, childId: header[1] }
}
