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

export default defineConfig({
  title: '🏇 Avenor',
  description: 'Agent orchestration harness — dispatch across runtimes, monitor events, handle permissions.',
  base: '/',
  head: [
    ['link', { rel: 'icon', href: '/favicon.svg', type: 'image/svg+xml' }],
    ['link', { rel: 'apple-touch-icon', href: '/apple-touch-icon.png' }],
  ],
  markdown: {
    config: rewriteEscapedLinks,
  },
  themeConfig: {
    appearance: 'dark',
    nav: [
      { text: 'CLI Reference', link: '/cli' },
      { text: 'GitHub', link: 'https://github.com/sdougbrown/avenor' },
    ],
    sidebar: [
      {
        text: 'Getting Started',
        items: [
          { text: 'CLI Reference', link: '/cli' },
          { text: 'Backends', link: '/backends' },
          { text: 'Broker & Enrollment', link: '/messaging#enrolling-a-node' },
        ],
      },
      {
        text: 'Running',
        items: [
          { text: 'Loop', link: '/loop' },
          { text: 'Team', link: '/team' },
          { text: 'Workflow', link: '/workflow' },
          { text: 'Workflow Controller', link: '/workflow-controller' },
          { text: 'Trust Model', link: '/trust' },
          { text: 'Events', link: '/events' },
          { text: 'Watch', link: '/watch' },
          { text: 'Permission Handler', link: '/permission-handler' },
        ],
      },
      {
        text: 'Control',
        items: [
          { text: 'Control Protocol', link: '/control-protocol' },
          { text: 'Messaging Transport', link: '/messaging' },
          { text: 'Peer Groups', link: '/groups' },
          { text: 'Run Introspection', link: '/introspection' },
          { text: 'Stable', link: '/stable' },
        ],
      },
      {
        text: 'Integration',
        items: [
          { text: 'MCP', link: '/mcp' },
          { text: 'Claude Code Plugin', link: '/claude-plugin' },
          { text: 'Codex Plugin', link: '/codex-plugin' },
        ],
      },
    ],
    socialLinks: [
      { icon: 'github', link: 'https://github.com/sdougbrown/avenor' },
    ],
    editLink: {
      pattern: 'https://github.com/sdougbrown/avenor/edit/main/docs/:path',
      text: 'Edit this page',
    },
  },
})
