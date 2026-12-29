import { bindings, defineConfig, exports } from 'cf/config'
import * as entrypoint from './worker.ts' with { type: 'cf-worker' }

export default defineConfig({
  worker: {
    name: 'telefunc-test-cloudflare-live-d1',
    compatibilityDate: '2026-12-17',
    entrypoint,
    env: {
      DB: bindings.d1({ name: 'todos' }),
    },
    exports: {
      TelefuncDurableObject: exports.durableObject({ storage: 'sqlite' }),
    },
  },
})
