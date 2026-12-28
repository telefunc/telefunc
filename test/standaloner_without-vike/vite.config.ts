import { defineConfig } from 'vite'
import { config } from 'telefunc'
import { telefunc } from 'telefunc/vite'
import standaloner from 'standaloner/vite'

// `vite dev` doesn't load `server.ts`
config.disableNamingConvention = true

export default defineConfig({
  plugins: [telefunc(), standaloner()],
  // Only the SSR build uses server.ts as an entry.
  optimizeDeps: { entries: [] },
  build: { ssr: true, outDir: 'dist/server', rolldownOptions: { input: { index: 'server.ts' } } },
})
