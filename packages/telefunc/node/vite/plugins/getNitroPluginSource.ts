export { getNitroPluginSource }

import path from 'node:path'
import { serverEntryVirtualId } from '@brillout/vite-plugin-server-entry/plugin'
import type { Rolldown } from 'vite'
import { assert } from '../../../utils/assert.js'
import { toPosixPath } from '../../../utils/path.js'
import { getExtensions } from '../../shared/extensionImports.js'

// Nuxt and Analog run the server with Nitro, apart from Vite: a Nitro plugin loads the telefunctions as it starts.
function getNitroPluginSource(dir: string | undefined, bundle: Rolldown.OutputBundle, root: string) {
  const chunk = Object.values(bundle).find(
    (chunk) => chunk.type === 'chunk' && chunk.facadeModuleId === '\0' + serverEntryVirtualId,
  )
  if (chunk === undefined) return
  assert(dir)
  const entry = toPosixPath(path.resolve(dir, chunk.fileName))
  const modules = [entry, ...getExtensions(root).server]
  // Nitro drops imports used only for their side effects.
  const names = modules.map((_, i) => `module${i}`)
  const imports = modules.map((id, i) => `import * as ${names[i]} from ${JSON.stringify(id)};`)
  return [...imports, `export default () => [${names.join(', ')}]`].join('\n')
}
