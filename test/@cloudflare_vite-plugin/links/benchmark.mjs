import assert from 'node:assert/strict'
import { resolve } from 'node:path'
import { measure } from './workerd.mjs'

const [baseline] = process.argv.slice(2)
assert(baseline, 'Pass a baseline worktree with its dependencies installed to bench:links')
const telefunc = resolve(baseline, 'packages/telefunc')
const room = resolve(baseline, 'packages/room/src')
await measure('baseline', {
  entry: './benchmark-worker.mjs',
  // The source files are outside the packages' dist-only sideEffects entries.
  ignoreAnnotations: true,
  alias: {
    'telefunc/cloudflare': resolve(telefunc, 'serve/cloudflare.ts'),
    'telefunc/client': resolve(telefunc, 'node/client.ts'),
    'telefunc/__internal': resolve(telefunc, 'node/server/__internal.ts'),
    telefunc: resolve(telefunc, 'node/server/index.ts'),
    '@telefunc/room/backend': resolve(room, 'backend/index.ts'),
    '@telefunc/room': resolve(room, 'index.ts'),
  },
})
await measure()
