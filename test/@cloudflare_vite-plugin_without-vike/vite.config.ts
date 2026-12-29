import { defineConfig } from 'vite'
import { cloudflare } from '@cloudflare/vite-plugin'
import { config } from 'telefunc'
import { telefunc } from 'telefunc/vite'

// Only here: the Worker runs in another process, and has to know it too.
config.shield = false

export default defineConfig({
  plugins: [telefunc(), cloudflare()],
})
