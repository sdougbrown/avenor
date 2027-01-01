import { defineConfig, type MarkdownIt } from 'vitepress'
import { escapedLinkUrl } from './escaped-links'

// Links that escape the docs source root (e.g. `../templates/foo/README.md`)
// are dead by construction — VitePress only serves pages under docs/. The
// rewrite logic lives in escaped-links.ts; see that module for details.

function rewriteEscapedLinks(md: MarkdownIt) {
  md.core.ruler.after('inline', 'rewrite-escaped-links', (state) => {
    const relativePath = state.env.relativePath as string | undefined
    if (!relativePath) return false
    for (const token of state.tokens) {
      for (const child of token.children ?? []) {
        if (child.type !== 'link_open') continue
        const href = child.attrGet('href')
        if (!href || !href.startsWith('../')) continue
        const url = escapedLinkUrl(relativePath, href)
        if (url === null) continue
        child.attrSet('href', url)
      }
    }
    return false
  })
}

const guides = [
  {
    text: 'Send work out',
    items: [
      { text: 'Loop', link: '/loop' },
      { text: 'Team', link: '/team' },
      { text: 'Keep a stable running', link: '/stable' },
    ],
  },
  {
    text: 'Coordinate existing sessions',
    items: [
      { text: 'Enroll a node', link: '/messaging#enrolling-a-node' },
      { text: 'Peer groups and handoffs', link: '/groups' },
    ],
  },
  {
    text: 'Automate a review',
    items: [
      { text: 'Durable workflows', link: '/workflow' },
      { text: 'Workflow controller', link: '/workflow-controller' },
      { text: 'Trust model and controls', link: '/trust' },
      { text: 'Ask a human', link: '/escalation' },
    ],
  },
  {
    text: 'Watch and steer',
    items: [
      { text: 'Follow an event log', link: '/watch' },
      { text: 'Inspect a run', link: '/introspection' },
      { text: 'Answer a tool permission', link: '/permission-handler' },
    ],
  },
]

export default defineConfig({
  title: 'Avenor',
  description: 'Send work to other coding agents and require evidence at each stage of a workflow.',
  base: '/',
  head: [
    ['link', { rel: 'icon', href: '/favicon.svg', type: 'image/svg+xml' }],
    ['link', { rel: 'apple-touch-icon', href: '/apple-touch-icon.png' }],
  ],
  markdown: {
    config: rewriteEscapedLinks,
  },
  themeConfig: {
    search: { provider: 'local' },
    nav: [
      { text: 'Start', link: '/start' },
      { text: 'Guides', items: guides },
      { text: 'Reference', link: '/cli' },
      { text: 'GitHub', link: 'https://github.com/sdougbrown/avenor' },
    ],
    sidebar: [
      {
        text: 'Start',
        items: [
          { text: 'Install and run one horse', link: '/start' },
          { text: 'Choose a run type', link: '/choose' },
          {
            text: 'Connect your host',
            items: [
              { text: 'Claude Code', link: '/claude-plugin' },
              { text: 'Codex', link: '/codex-plugin' },
              { text: 'Antigravity', link: '/agy-plugin' },
            ],
          },
        ],
      },
      { text: 'Guides', items: guides },
      {
        text: 'Reference',
        items: [
          { text: 'CLI', link: '/cli' },
          { text: 'MCP tools and transports', link: '/mcp' },
          { text: 'Backends and capabilities', link: '/backends' },
          { text: 'Thinking level', link: '/thinking-level' },
          { text: 'Event stream', link: '/events' },
          { text: 'Control socket', link: '/control-protocol' },
          { text: 'Messaging and hub transport', link: '/messaging' },
        ],
      },
    ],
    editLink: {
      pattern: 'https://github.com/sdougbrown/avenor/edit/main/docs/:path',
      text: 'Edit this page',
    },
  },
})
