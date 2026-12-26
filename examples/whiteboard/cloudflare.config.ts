import { bindings, defineConfig, defineWorker, exports } from 'cf/config'
import * as entrypoint from './src/worker.ts' with { type: 'cf-worker' }

const worker = defineWorker({
  name: 'telefunc-whiteboard',
  compatibilityDate: '2026-12-01',
  entrypoint,
  assets: {
    notFoundHandling: 'single-page-application',
    runWorkerFirst: ['/_telefunc'],
  },
  exports: {
    TelefuncDurableObject: exports.durableObject({ storage: 'sqlite' }),
    BoardStorage: exports.durableObject({ storage: 'sqlite' }),
  },
})

export default defineConfig({
  worker: {
    ...worker,
    env: {
      TelefuncDurableObject: bindings.durableObject({ worker, exportName: 'TelefuncDurableObject' }),
      BoardStorage: bindings.durableObject({ worker, exportName: 'BoardStorage' }),
      // How often one visitor may open a board: 10 times in 10 seconds
      OpenLimit: bindings.rateLimit({ namespace: '1001', simple: { limit: 10, period: 10 } }),
    },
  },
})
