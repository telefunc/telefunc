import { bindings, defineConfig, exports } from 'cf/config'
import * as entrypoint from './src/worker.ts' with { type: 'cf-worker' }

export default defineConfig({
  worker: {
    name: 'telefunc-drawing-game',
    compatibilityDate: '2026-12-17',
    entrypoint,
    assets: { notFoundHandling: 'single-page-application', runWorkerFirst: ['/_telefunc'] },
    env: {
      // How often one address may join, in a minute. The other limits are in src/server/limits.ts, which
      // can't be imported here: `vite dev` doesn't serve the files that this config imports.
      JOINS: bindings.rateLimit({ namespace: '1', simple: { limit: 60, period: 60 } }),
      TelefuncDurableObject: bindings.durableObject({
        worker: 'telefunc-drawing-game',
        exportName: 'TelefuncDurableObject',
      }),
    },
    exports: {
      TelefuncDurableObject: exports.durableObject({ storage: 'sqlite' }),
    },
  },
})
