export { pluginTransformTelefuncFiles }

import type { Plugin } from 'vite'
import { WEB_WORKER_ERROR } from '../../../shared/constants.js'
import { TELEFUNC_SCRIPT_RE } from '../../shared/fileSelectors.js'
import { transformTelefuncFileClientSide } from '../../shared/transformer/transformTelefuncFileClientSide.js'
import { closeCompiler } from '../../shared/transformer/shields/compiler/compilers.js'
import { getMagicString } from '../../shared/getMagicString.js'
import {
  prepareTelefuncFile,
  transformTelefuncFileServerSide,
} from '../../shared/transformer/transformTelefuncFileServerSide.js'
import { assert } from '../../../utils/assert.js'
import { isTelefuncFilePath } from '../../../utils/isTelefuncFilePath.js'
import { toPosixPath } from '../../../utils/path.js'
import { setRootFromVite } from '../../server/serverConfig.js'

function pluginTransformTelefuncFiles(): Plugin[] {
  let root: string
  let isDev: boolean
  return [
    {
      // Vite can reject server imports or bundle a Node worker for the browser.
      name: 'telefunc:hideServerImports',
      enforce: 'pre',
      transform: {
        order: 'pre',
        filter: { id: TELEFUNC_SCRIPT_RE },
        async handler(code, id, options) {
          if (!options?.ssr) {
            if (code.includes('import')) return transformTelefuncFileClientSide(code, id, root)
            return
          }
          const watch = (files: string[]) => {
            for (const file of files) this.addWatchFile(file)
          }
          let addDependencies
          if (this.meta.watchMode) addDependencies = watch
          const { magicString, getMagicStringResult } = getMagicString(code, id)
          const telefunc = await prepareTelefuncFile(magicString, id, { root, isDev, addDependencies })
          return { ...getMagicStringResult(), meta: { telefunc } }
        },
      },
    },
    {
      name: 'telefunc:pluginTransformTelefuncFiles',
      enforce: 'post',
      config() {
        return { worker: { plugins: () => [pluginWorker()] } }
      },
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
        filter: {
          id: '**/*.telefunc.*',
        },
        handler(code, id, options) {
          assert(id.includes('.telefunc'))
          const isClientSide = !options?.ssr
          if (isClientSide) return transformTelefuncFileClientSide(code, id, root)
          const prepared = this.getModuleInfo(id)?.meta.telefunc
          return transformTelefuncFileServerSide(code, id, { root, isDev, prepared })
        },
      },
      perEnvironmentWatchChangeDuringDev: true,
      // Vite keeps what it made of a file when code that it imports changes, but the types can have changed too.
      watchChange(id) {
        const { environment } = this
        if (environment.mode !== 'dev') return
        const { moduleGraph } = environment
        for (const { importers } of moduleGraph.getModulesByFile(id) ?? []) {
          for (const importer of importers) {
            if (importer.id && isTelefuncFilePath(importer.id)) moduleGraph.invalidateModule(importer)
          }
        }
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

// Vite builds each Web Worker with its own plugins.
function pluginWorker(): Plugin {
  return {
    name: 'telefunc:worker',
    load: {
      filter: { id: TELEFUNC_SCRIPT_RE },
      handler() {
        this.error(WEB_WORKER_ERROR)
      },
    },
  }
}
