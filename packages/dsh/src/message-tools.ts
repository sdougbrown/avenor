// Copied from the repo's schemas/*.flat.json, which stay the single source for
// every surface; a test fails if the copy drifts.
import messageSchema from './schemas/message.input.flat.json'
import peersSchema from './schemas/peers.input.flat.json'
import type { ToolDefinitionLike, ToolExecContext } from './answer-tool.js'
import { renderTextOrDump, toolOutputSchema } from './answer-tool.js'
import type { MessagingSurface } from './messaging.js'
import { renderPeerList, renderPeerMatches } from '@dougbots/avenor-core'

export const MESSAGE_TOOL_NAME = 'avenor_message'
export const PEERS_TOOL_NAME = 'avenor_peers'

/** The caller's DSH session; the bound conversation is selected by it. */
export function sessionIdOf(exec: ToolExecContext | undefined): string | undefined {
  return exec?.agent?.session?.id
}

function renderValue(value: unknown) {
  const record = (value ?? {}) as { text?: unknown; outcome?: unknown }
  if (!(typeof record.text === 'string' && record.text !== '') && typeof record.outcome === 'string') {
    return [{ type: 'text' as const, text: `message ${record.outcome}` }]
  }
  return renderTextOrDump(value)
}

/**
 * The peers tool's renderer, mirroring the MCP surface's `peersText`: a
 * successful `list` result carries an empty `text` and no `outcome`
 * (message.ts), so it composes the shared renderPeerList block; a lost listing
 * keeps its outcome text ahead of the (empty) list block, and rename/last
 * results keep their routed text. The generic text/outcome/dump fallback above
 * is never reachable for a listing.
 */
function renderPeersValue(value: unknown) {
  const record = (value ?? {}) as {
    text?: unknown
    outcome?: unknown
    action?: unknown
    peers?: unknown
    matched_on?: unknown
    search?: unknown
  }
  if (record.action === 'list' && Array.isArray(record.peers)) {
    const listText = [record.text, renderPeerList(record.peers)]
      .filter(part => typeof part === 'string' && part !== '')
      .join('\n\n')
    return [{ type: 'text' as const, text: listText }]
  }
  if (record.action === 'search' && Array.isArray(record.peers)) {
    const search = (record.search ?? {}) as { query?: unknown; repo?: unknown; harness?: unknown; node?: unknown }
    const matchedOn = (record.matched_on ?? {}) as Record<string, string>
    const searchText = [
      record.text,
      renderPeerMatches(
        record.peers,
        matchedOn,
        typeof search.query === 'string' ? search.query : '',
        typeof search.repo === 'string' ? search.repo : '',
        typeof search.harness === 'string' ? search.harness : '',
        typeof search.node === 'string' ? search.node : '',
      ),
    ]
      .filter(part => typeof part === 'string' && part !== '')
      .join('\n\n')
    return [{ type: 'text' as const, text: searchText }]
  }
  return renderValue(value)
}

/**
 * The message tool's parameters are the flat schema the MCP surfaces publish,
 * not a hand-written copy: one field list for every surface, so a renamed field
 * cannot drift between them.
 */
export function messageToolDefinition(surface: MessagingSurface): ToolDefinitionLike {
  return {
    name: MESSAGE_TOOL_NAME,
    description:
      'Send and answer messages between Avenor runs: tell, ask, reply, resume, withdraw, or ' +
      'answer a control message. Targets resolve against the peer listing; a delegated child ' +
      'that was spawned with messaging enabled can address this harness as "supervisor".',
    parameters: messageSchema as unknown as ToolDefinitionLike['parameters'],
    output: { schema: toolOutputSchema, render: (_args, value) => renderValue(value) },
    execute: async (args, exec) => surface.message(args, sessionIdOf(exec)),
  }
}

export function peersToolDefinition(surface: MessagingSurface): ToolDefinitionLike {
  return {
    name: PEERS_TOOL_NAME,
    description:
      'List connected Avenor runs, rename a run label, read a peer\'s last agent message, publish this session\'s working-on blurb, or search peers by keyword.',
    parameters: peersSchema as unknown as ToolDefinitionLike['parameters'],
    output: { schema: toolOutputSchema, render: (_args, value) => renderPeersValue(value) },
    execute: async (args, exec) => surface.peers(args, sessionIdOf(exec)),
  }
}
