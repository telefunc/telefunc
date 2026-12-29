import { defineConfig } from 'vite'
import { cloudflare } from '@cloudflare/vite-plugin'
import { config } from 'telefunc'
import { telefunc } from 'telefunc/vite'

// `test-preview.test.ts` checks that the Worker applies the build's settings before its first request.
config.channel = { transports: ['sse'] }
// Only here: the Worker runs in another process, and has to know it too.
config.shield = false

export default defineConfig({
  plugins: [telefunc(), cloudflare()],
})
