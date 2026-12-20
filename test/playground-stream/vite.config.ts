import { existsSync } from 'node:fs'
import telefunc from 'telefunc/vite'
import react from '@vitejs/plugin-react'
import vike from 'vike/plugin'
import type { Plugin, UserConfig } from 'vite'
import tailwindcss from '@tailwindcss/vite'
import { cloudflare } from '@cloudflare/vite-plugin'

// `pnpm preview:cloudflare` serves the build on Cloudflare Workers.
const onCloudflare = process.env.CLOUDFLARE === '1'
// Durable Object storage in memory: workerd runs every Durable Object in one process locally, and while one stores to
// disk, the others get no events. Without persisted state, Miniflare stores under the temporary directory.
if (onCloudflare && existsSync('/dev/shm')) process.env.TMPDIR = '/dev/shm'

export default {
  server: {
    hmr: {
      port: 24679,
    },
  },
  // On every interface, as the Node, Bun and Deno servers listen: a test loads the page from an address other than
  // localhost.
  preview: onCloudflare ? { host: true } : undefined,
  plugins: [
    react(),
    vike(),
    telefunc(),
    tailwindcss(),
    onCloudflare && [
      cloudflare({
        // TO-DO/eventually: remove this line depending on the outcome of https://github.com/cloudflare/workers-sdk/issues/10120
        viteEnvironment: { name: 'ssr' },
        config: { vars: process.env.CHANNEL_CONFIG ? { CHANNEL_CONFIG: process.env.CHANNEL_CONFIG } : {} },
        // Any free port: the test process finds it to collect the server's garbage (workerd-inspector.ts).
        inspectorPort: 0,
        // Under the temporary directory, in memory where /dev/shm is (above).
        persistState: false,
      }),
      cloudflareServerEntry(),
      nodeOnlyLiveOrmDatabases(),
    ],
  ],
  build: {
    outDir: `${__dirname}/../../test/playground-stream/dist/nested`,
    minify: false,
  },
} satisfies UserConfig

/** Vike's server entry is +server.ts, which serves Node, Bun and Deno: on Cloudflare, server.cloudflare.ts serves instead. */
function cloudflareServerEntry(): Plugin {
  return {
    name: 'playground-stream:cloudflare-server-entry',
    enforce: 'pre',
    load: {
      filter: { id: /\/\+server\.ts$/ },
      handler: () => "export * from './server.cloudflare'\nexport { default } from './server.cloudflare'",
    },
  }
}

/** The Live ORM page's databases (PGlite, better-sqlite3) run on Node: the Workers build leaves them out. */
function nodeOnlyLiveOrmDatabases(): Plugin {
  return {
    name: 'playground-stream:node-only-live-orm-databases',
    enforce: 'pre',
    load: {
      filter: { id: /\/pages\/live-orm\/databases\/index\.ts$/ },
      handler: () =>
        "export const ORMS = ['drizzle', 'prisma', 'kysely', 'drizzle-sqlite']\n" +
        "export function getDatabase() { throw new Error('The Live ORM page runs on Node, not on Cloudflare Workers') }",
    },
  }
}
