// The default display label for a session that no person has named:
// "<agent>-<repo>", with a short run-id tail where the name alone
// cannot be trusted to be unique. The sanitizing mirrors
// internal/stable/sessiondefault.go; schemas/session-name-rule.json pins it
// to the same answers, and its hostLabelCases pin this derivation.

const MAX_NAME_RUNES = 64

// Claude hooks cannot import node:path. Resolve Git's relative common dir
// against the session root before choosing the main checkout's name.
export function repoNameFromGitCommonDir(dir, commonDir) {
  if (!dir || !commonDir) return ""
  const normDir = dir.replace(/\\/g, "/")
  const normCommon = commonDir.replace(/\\/g, "/")
  const isAbs = normCommon.startsWith("/") || /^[A-Za-z]:\//.test(normCommon)
  const full = isAbs ? normCommon : normDir + "/" + normCommon
  const parts = []
  for (const part of full.split("/")) {
    if (part === "..") parts.pop()
    else if (part && part !== ".") parts.push(part)
  }
  const base = parts.pop() || ""
  const name = base === ".git" ? parts.pop() || "" : base.replace(/\.git$/, "")
  if (!name || name === "." || name === ".." || /^[A-Za-z]:$/.test(name) || /[\0\r\n]/.test(name)) return ""
  return encodeURIComponent(name).replace(/%../g, "x").length <= 256 ? name : ""
}
const TAIL_RUNES = 6
const RESERVED = ["self", "parent", "supervisor"]
const DISALLOWED = /[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/gu

function boundedRunes(text, limit) {
  return Array.from(text).slice(0, limit).join("")
}

/** A derived label cut down to what the session name rule accepts. */
export function sanitizeSessionLabel(label) {
  const separated = label.replace(DISALLOWED, "").replace(/[/\\\s]+/gu, "-").replace(/-{2,}/g, "-")
  return boundedRunes(separated, MAX_NAME_RUNES).replace(/^-+|-+$/g, "")
}

/** Whether a name reads as the operator's, as Go's messaging.ReadsAsOperator decides. */
function readsAsOperator(name) {
  return /^operator$/iu.test(name.replace(/^@+/, "").split("@")[0].replace(/[^\p{L}\p{Nd}]/gu, ""))
}

/** Whether a sanitized label may stand as a display name. */
export function labelUsable(label) {
  const runes = Array.from(label).length
  return runes > 0 && runes <= MAX_NAME_RUNES && !RESERVED.includes(label) && !readsAsOperator(label) && label.replace(DISALLOWED, "") === label
}

/** The base name of a path, ignoring trailing separators. */
export function baseName(path) {
  const parts = path.split(/[/\\]+/).filter((part) => part !== "")
  return parts.length === 0 ? "" : parts[parts.length - 1]
}

/** Unknown node metadata cannot rule out a label collision. */
export function takenLabelsFromBody(body, excludeRunId) {
  if (body === null || typeof body !== "object" || typeof body.peers_error === "string") return null
  const taken = new Set()
  if (Array.isArray(body.conversations)) {
    const own = (row) => row && (row.conversation_id === excludeRunId || (Array.isArray(row.run_ids) && row.run_ids.includes(excludeRunId)))
    const caller = body.conversations.find(own)
    for (const row of body.conversations) {
      if (!row || typeof row.label !== "string" || own(row)) continue
      const different = caller && caller.node_id && row.node_id
        ? caller.node_id !== row.node_id
        : caller && caller.node && row.node && caller.node.toLowerCase() !== row.node.toLowerCase()
      if (!different) taken.add(row.label)
    }
  } else if (Array.isArray(body.sessions)) {
    for (const row of body.sessions) {
      if (row && row.run_id !== excludeRunId && typeof row.label === "string") taken.add(row.label)
    }
  } else {
    return null
  }
  return taken
}

/** The last characters of a run id that tell it from another run's. */
export function runTail(runId) {
  return runId.replace(/[^A-Za-z0-9]/g, "").slice(-TAIL_RUNES)
}

function withTail(base, tail) {
  if (tail === "") {
    return base
  }
  const stem = boundedRunes(base, MAX_NAME_RUNES - 1 - tail.length).replace(/-+$/, "")
  return stem === "" ? "" : stem + "-" + tail
}

/**
 * The default label for a session of agent `host` in `dir`:
 * "<host>-<repo>". A linked worktree uses its own directory name.
 * The run-id tail is added
 * when there is no repo to name (the directory stands in), when another peer
 * holds the label, and when the listing could not be read (`taken` null).
 * Empty means nothing usable derives and the run keeps its minted id.
 */
export function defaultHostLabel({ host, dir, toplevel, runId, taken }) {
  const repo = toplevel === "" ? "" : sanitizeSessionLabel(baseName(toplevel))
  const work = repo !== "" ? repo : sanitizeSessionLabel(baseName(dir))
  if (work === "") {
    return ""
  }
  const base = sanitizeSessionLabel(host + "-" + work)
  const crowded = repo === "" || taken === null || taken.has(base)
  const label = crowded ? withTail(base, runTail(runId)) : base
  return labelUsable(label) ? label : ""
}
