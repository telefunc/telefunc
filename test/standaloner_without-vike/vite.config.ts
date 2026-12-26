import { defineConfig } from 'vite'
import { config } from 'telefunc'
import { telefunc } from 'telefunc/vite'
import standaloner from 'standaloner/vite'

config.disableNamingConvention = true
// `test-preview.test.ts` checks that the server applies the build's settings before its first request.
config.channel = { transports: ['sse'] }

export default defineConfig({
  plugins: [telefunc(), standaloner()],
  // Only the SSR build uses server.ts as an entry.
  optimizeDeps: { entries: [] },
  build: { ssr: true, outDir: 'dist/server', rolldownOptions: { input: { index: 'server.ts' } } },
})
