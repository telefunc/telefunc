import { defineConfig, exports } from 'cf/config'
import * as entrypoint from './worker.ts' with { type: 'cf-worker' }

export default defineConfig({
  worker: {
    name: 'telefunc-example',
    compatibilityDate: '2026-12-17',
    entrypoint,
    exports: {
      TelefuncDurableObject: exports.durableObject({ storage: 'sqlite' }),
    },
  },
})
