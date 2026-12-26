import { bindings, defineConfig, defineWorker, exports } from 'cf/config'
import * as entrypoint from './src/worker.ts' with { type: 'cf-worker' }

const worker = defineWorker({
  name: 'telefunc-pair-programming',
  compatibilityDate: '2026-12-15',
  entrypoint,
  assets: {
    notFoundHandling: 'single-page-application',
    runWorkerFirst: ['/_telefunc'],
  },
  exports: {
    TelefuncDurableObject: exports.durableObject({ storage: 'sqlite' }),
    SavedDoc: exports.durableObject({ storage: 'sqlite' }),
  },
})

export default defineConfig({
  worker: {
    ...worker,
    env: {
      TelefuncDurableObject: bindings.durableObject({ worker, exportName: 'TelefuncDurableObject' }),
      SavedDoc: bindings.durableObject({ worker, exportName: 'SavedDoc' }),
      // How often one address may open a room, and ask for anything at all, in a minute
      Openings: bindings.rateLimit({ namespace: '1002', simple: { limit: 30, period: 60 } }),
      Requests: bindings.rateLimit({ namespace: '1003', simple: { limit: 3000, period: 60 } }),
    },
  },
})
