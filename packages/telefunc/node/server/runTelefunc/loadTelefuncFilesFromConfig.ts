export { loadTelefuncFilesFromConfig }

import { assertUsage } from '../../../utils/assert.js'
import { toFileKey } from '../../../utils/toFileKey.js'
import type { Catalog } from './loadTelefuncFiles.js'
import { import_ } from '@brillout/import'
import pc from '@brillout/picocolors'

/** The `.telefunc.js` files of `config.telefuncFiles`: a request imports only the file it calls. */
function loadTelefuncFilesFromConfig(telefuncFiles: string[], root: string | null): Catalog {
  assertUsage(
    root,
    `You need to set ${pc.cyan('config.root')} to be able to use ${pc.cyan('config.telefuncFiles')}, see https://telefunc.com/root`,
  )
  const filePaths = new Map(telefuncFiles.map((filePath) => [toFileKey(filePath, root), filePath]))
  return {
    source: 'manually provided by user',
    async load(fileKey) {
      const filePath = filePaths.get(fileKey)
      return filePath ? await import_(filePath) : null
    },
    keys: () => [...filePaths.keys()],
  }
}
