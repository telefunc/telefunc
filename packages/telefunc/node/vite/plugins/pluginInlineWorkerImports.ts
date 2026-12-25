export { pluginInlineWorkerImports }

import { version, type Plugin } from 'vite'
import { isVersionMatch } from '../../../utils/assertVersion.js'

/** Lets a Web Worker import `telefunc/client`, which loads a part of its code on demand. */
function pluginInlineWorkerImports(): Plugin[] {
  // Vite 8 and above already does it
  if (isVersionMatch(version, ['8.0.0'])) return []
  return [
    {
      name: 'telefunc:pluginInlineWorkerImports',
      apply: 'build',
      config: {
        order: 'post',
        handler(config) {
          if (config.worker?.format === 'es') return
          // Rollup can't split the default format (IIFE)
          return { worker: { rollupOptions: { output: { inlineDynamicImports: true } } } }
        },
      },
    },
  ]
}
