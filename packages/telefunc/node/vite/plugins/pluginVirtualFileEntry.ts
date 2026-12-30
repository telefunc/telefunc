export { pluginVirtualFileEntry }

import type { Plugin } from 'vite'
import { assert } from '../../../utils/assert.js'
import { escapeRegex } from '../../../utils/escapeRegex.js'
import { isTelefuncFilePath } from '../../../utils/isTelefuncFilePath.js'
import { javaScriptFileExtensionPattern } from '../../../utils/isScriptFile.js'
import { VIRTUAL_FILE_ENTRY_ID } from './pluginVirtualFileEntry/VIRTUAL_FILE_ENTRY_ID.js'
const moduleContent = `export const telefuncFilesGlob = import.meta.glob("/**/*.telefunc.${javaScriptFileExtensionPattern}");`
const resolvedId = '\0' + VIRTUAL_FILE_ENTRY_ID

function pluginVirtualFileEntry(): Plugin[] {
  return [
    {
      name: 'telefunc:pluginVirtualFileEntry',
      // Nuxt disables HMR on its SSR server, so Vite skips updates to import.meta.glob().
      perEnvironmentWatchChangeDuringDev: true,
      watchChange(id, { event }) {
        if (event === 'update') return
        const { environment } = this
        const hmrDisabled = environment.config.server.hmr === false
        if (environment.mode === 'dev' && hmrDisabled && isTelefuncFilePath(id)) {
          const entry = environment.moduleGraph.getModuleById(resolvedId)
          if (entry) environment.moduleGraph.invalidateModule(entry)
        }
      },
      // A compiled chunk called page.telefunc.js would match the glob on the next build.
      outputOptions: {
        handler(options) {
          const { chunkFileNames } = options
          if (chunkFileNames === undefined) return
          options.chunkFileNames = (chunk) => {
            let pattern = chunkFileNames
            if (typeof pattern === 'function') pattern = pattern(chunk)
            if (chunk.name.endsWith('.telefunc')) return pattern.replace('[name].', '[name]-chunk.')
            return pattern
          }
        },
      },
      resolveId: {
        filter: {
          id: new RegExp(`^${escapeRegex(VIRTUAL_FILE_ENTRY_ID)}$`),
        },
        handler(id) {
          assert(id === VIRTUAL_FILE_ENTRY_ID)
          return resolvedId
        },
      },
      load: {
        filter: {
          /* I don't know why this doesn't work:
        id: resolvedId,
        */
          id: new RegExp(`^${escapeRegex(resolvedId)}$`),
        },
        handler(id) {
          if (id !== resolvedId) return undefined
          return moduleContent
        },
      },
    },
  ]
}
