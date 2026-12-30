export { pluginTransformTelefuncFiles }

import type { Plugin } from 'vite'
import { transformTelefuncFileClientSide } from '../../shared/transformer/transformTelefuncFileClientSide.js'
import { closeCompiler } from '../../shared/transformer/shields/compiler/compilers.js'
import { transformTelefuncFileServerSide } from '../../shared/transformer/transformTelefuncFileServerSide.js'
import { assert } from '../../../utils/assert.js'
import { toPosixPath } from '../../../utils/path.js'
import { setRootFromVite } from '../../server/serverConfig.js'

function pluginTransformTelefuncFiles(): Plugin[] {
  let root: string
  let isDev: boolean
  return [
    {
      name: 'telefunc:pluginTransformTelefuncFiles',
      enforce: 'pre',
      configResolved: {
        order: 'pre',
        handler(config) {
          root = toPosixPath(config.root)
          assert(root)
          setRootFromVite(root)
          isDev = config.command === 'serve'
        },
      },
      transform: {
        order: 'pre',
        filter: {
          id: '**/*.telefunc.*',
        },
        handler(code, id, options) {
          assert(id.includes('.telefunc'))
          const isClientSide = !options?.ssr
          if (isClientSide) return transformTelefuncFileClientSide(code, id, root)
          if (!this.meta.watchMode) return transformTelefuncFileServerSide(code, id, { root, isDev })
          const addDependencies = (files: string[]) => {
            for (const file of files) this.addWatchFile(file)
          }
          return transformTelefuncFileServerSide(code, id, { root, isDev, addDependencies })
        },
      },
      // The end of a build, or of the development server
      async closeBundle() {
        // `vite build --watch` goes on after a build.
        if (isDev || !this.meta.watchMode) await closeCompiler(root)
      },
      async closeWatcher() {
        await closeCompiler(root)
      },
    },
  ]
}
