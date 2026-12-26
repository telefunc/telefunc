import { defineConfig, exports } from 'cf/config'
import * as entrypoint from './worker.ts' with { type: 'cf-worker' }

export default defineConfig({
  worker: {
    name: 'telefunc-test-cloudflare-without-vike',
    compatibilityDate: '2026-12-17',
    entrypoint,
    exports: {
      TelefuncDurableObject: exports.durableObject({ storage: 'sqlite' }),
    },
  },
})
