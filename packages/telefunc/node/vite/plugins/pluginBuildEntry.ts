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
      name: 'telefunc:pluginBuildEntry:nuxt',
      apply: 'build',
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

// Nitro bundles the server separately and drops imports used only for their side effects.
function addNitroPlugin(root: string, entry: string) {
  const require = createRequire(path.join(root, 'package.json'))
  const { tryUseNitro } = require('nuxt/kit')
  const nitro = tryUseNitro()
  if (nitro === undefined) return
  const { options } = nitro
  options.moduleSideEffects.push(entry)
  options.virtual['#internal/telefunc'] = `import ${JSON.stringify(entry)}; export default () => {}`
  options.plugins.push('#internal/telefunc')
}
