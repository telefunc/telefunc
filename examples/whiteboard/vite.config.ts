import { cloudflare } from '@cloudflare/vite-plugin'
import react from '@vitejs/plugin-react'
import { telefunc } from 'telefunc/vite'
import { defineConfig } from 'vite'
import { viteStaticCopy } from 'vite-plugin-static-copy'

// Excalidraw loads its fonts from a CDN if the site doesn't have them
const fonts = 'node_modules/@excalidraw/excalidraw/dist/prod/fonts'
const excalidrawFonts = viteStaticCopy({
  targets: [{ src: fonts, dest: 'excalidraw', rename: { stripBase: 5 } }],
})

export default defineConfig({
  plugins: [react(), telefunc(), cloudflare(), excalidrawFonts],
  // Excalidraw's `tunnel-rat` imports React without declaring it, so it can get another version
  resolve: { dedupe: ['react'] },
})
