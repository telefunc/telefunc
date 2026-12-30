export { pluginBuildEntry }
export { getServerProductionEntryCode }

import { createRequire } from 'node:module'
import path from 'node:path'
import { serverEntryVirtualId, serverProductionEntryPlugin } from '@brillout/vite-plugin-server-entry/plugin'
import type { Plugin } from 'vite'
import { assert } from '../../../utils/assert.js'
import { toPosixPath } from '../../../utils/path.js'
import { projectInfo } from '../../../utils/projectInfo.js'
import { VIRTUAL_FILE_ENTRY_ID } from './pluginVirtualFileEntry/VIRTUAL_FILE_ENTRY_ID.js'

function pluginBuildEntry(): Plugin[] {
  return [
    ...serverProductionEntryPlugin({
      getServerProductionEntry: () => {
        return getServerProductionEntryCode()
      },
      libraryName: projectInfo.projectName,
    }),
    {
      name: 'telefunc:nuxt',
      configureServer: {
        handler({ config }) {
          const hasNuxtRunner = config.plugins.some((plugin) => plugin.name === 'nuxt:vite-node-server')
          if (hasNuxtRunner) addNitroPlugin(config.root)
        },
      },
      writeBundle: {
        handler({ dir }, bundle) {
          const { name, config } = this.environment
          const isNuxt = config.plugins.some((plugin) => plugin.name === 'nuxt:server-entry')
          if (!isNuxt || name !== 'ssr') return
          const entry = Object.values(bundle).find(
            (chunk) => chunk.type === 'chunk' && chunk.facadeModuleId === '\0' + serverEntryVirtualId,
          )
          if (entry === undefined) return
          assert(dir)
          addNitroPlugin(config.root, toPosixPath(path.resolve(dir, entry.fileName)))
        },
      },
    },
  ]
}

function getServerProductionEntryCode() {
  const telefuncManifest = { version: projectInfo.projectVersion }

  const importerCode = [
    `import { setTelefuncLoaders } from 'telefunc/__internal/loadBuildEntry';`,
    `import * as telefuncFiles from '${VIRTUAL_FILE_ENTRY_ID}';`,
    'setTelefuncLoaders({',
    `  loadTelefuncFiles: () => telefuncFiles,`,
    `  loadManifest: () => (${JSON.stringify(telefuncManifest, null, 2)})`,
    '});',
    '',
  ].join('\n')
  return importerCode
}

function addNitroPlugin(root: string, entry?: string) {
  const require = createRequire(path.join(root, 'package.json'))
  const { tryUseNitro } = require('nuxt/kit')
  const nitro = tryUseNitro()
  if (nitro === undefined) return
  const { options } = nitro
  if (entry) {
    // Nitro bundles the server separately and drops imports used only for their side effects.
    options.moduleSideEffects.push(entry)
    options.virtual['#internal/telefunc'] = `import ${JSON.stringify(entry)}; export default () => {}`
  } else {
    // Nitro plugins can't import #build aliases directly.
    options.virtual['#internal/telefunc-runner'] = options.virtual['#build/dist/server/runner.mjs']
    options.virtual['#internal/telefunc'] = nuxtDevPlugin
  }
  options.plugins.push('#internal/telefunc')
}

// Nuxt's Nitro worker shares the page's module runner but has no Vite dev server.
const nuxtDevPlugin = `
import runner from '#internal/telefunc-runner'
import { viteNodeFetch } from '#vite-node'

export default () => {
  globalThis.__TELEFUNC__IS_NON_RUNNABLE_DEV = true
  globalThis.__TELEFUNC__DYNAMIC_IMPORT = async (id) => {
    const invalidates = await viteNodeFetch.getInvalidates()
    runner.moduleCache.invalidateDepTree(invalidates)
    return runner.executeId(id)
  }
}
`
