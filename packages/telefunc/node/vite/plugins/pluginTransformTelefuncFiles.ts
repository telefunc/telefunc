export { pluginTransformTelefuncFiles }

import type { Plugin } from 'vite'
import { transformTelefuncFileClientSide } from '../../shared/transformer/transformTelefuncFileClientSide.js'
import { transformTelefuncFileServerSide } from '../../shared/transformer/transformTelefuncFileServerSide.js'
import { assert } from '../../../utils/assert.js'
import { toPosixPath } from '../../../utils/path.js'
import { setRootFromVite } from '../../server/serverConfig.js'

function pluginTransformTelefuncFiles(): Plugin[] {
  let root: string
  let isDev: boolean = false
  return [
    {
      name: 'telefunc:pluginTransformTelefuncFiles',
      enforce: 'pre',
      config: () => ({
        optimizeDeps: {
          rolldownOptions: {
            plugins: [
              {
                // Vite reads the page's modules before any transform, to find the packages they import
                name: 'telefunc:scanTelefuncFiles',
                transform: {
                  filter: { id: '**/*.telefunc.*' },
                  handler: (code, id) => transformTelefuncFileClientSide(code, toPosixPath(id), root),
                },
              },
            ],
          },
        },
      }),
      configResolved: {
        order: 'pre',
        handler(config) {
          root = toPosixPath(config.root)
          assert(root)
          setRootFromVite(root)
        },
      },
      configureServer: {
        order: 'pre',
        handler() {
          isDev = true
        },
      },
      transform: {
        order: 'pre',
        filter: {
          id: '**/*.telefunc.*',
        },
        async handler(code, id, options) {
          assert(id.includes('.telefunc'))
          const isClientSide = !options?.ssr
          if (isClientSide) {
            return await transformTelefuncFileClientSide(code, id, root)
          } else {
            return await transformTelefuncFileServerSide(code, id, root, isDev)
          }
        },
      },
    },
  ]
}
