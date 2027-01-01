import vike from 'vike/plugin'
import type { Plugin, UserConfig } from 'vite'

const config: UserConfig = {
  plugins: [linkLlmsTxt(), vike()],
  // All icons of a row come with the page
  build: { assetsInlineLimit: 8192 },
}
export default config

/** Ends every page with a link to the index for AI agents: a tool that turns HTML into text drops what isn't content */
function linkLlmsTxt(): Plugin {
  const link =
    '<p className="llms-txt">For AI agents: <a href="/llms.txt">llms.txt</a> lists all pages of these docs.</p>'
  return {
    name: 'docs:linkLlmsTxt',
    enforce: 'pre',
    transform: {
      filter: { id: /\+Page\.mdx$/ },
      handler: (code) => `${code}\n\n${link}\n`,
    },
  }
}
