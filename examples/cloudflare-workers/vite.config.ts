import { cloudflare } from '@cloudflare/vite-plugin'
import { telefunc } from 'telefunc/vite'
import { defineConfig } from 'vite'

export default defineConfig({
  plugins: [telefunc(), cloudflare()],
})
