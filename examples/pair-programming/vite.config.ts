import { cloudflare } from '@cloudflare/vite-plugin'
import tailwindcss from '@tailwindcss/vite'
import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

export default defineConfig({
  plugins: [react(), tailwindcss(), cloudflare()],
  // `@valtown/codemirror-ts` imports TypeScript without declaring it, so it can get another version
  resolve: { dedupe: ['typescript'] },
  // Vite doesn't look into workers for packages to prepare: it would find these late, and reload every page
  optimizeDeps: { entries: ['index.html', 'src/typescript/worker.ts'] },
})
