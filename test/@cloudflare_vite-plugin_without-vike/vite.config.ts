import { defineConfig } from 'vite'
import { cloudflare } from '@cloudflare/vite-plugin'
import { config } from 'telefunc'
import { telefunc } from 'telefunc/vite'

// The Worker runs in another process, so only the build sees this setting.
config.shield = false

export default defineConfig({
  plugins: [telefunc(), cloudflare()],
})
