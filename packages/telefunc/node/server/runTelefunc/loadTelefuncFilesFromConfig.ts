export { loadTelefuncFilesFromConfig }

import { assert, assertUsage } from '../../../utils/assert.js'
import { isObject } from '../../../utils/isObject.js'
import { isTelefuncFilePath } from '../../../utils/isTelefuncFilePath.js'
import { assertPosixPath } from '../../../utils/path.js'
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
  assert(telefuncFiles)
  assertPosixPath(root)
  const filePaths = new Map(telefuncFiles.map((filePath) => [toFileKey(filePath, root), filePath]))
  return {
    source: 'manually provided by user',
    async load(fileKey) {
      assert(isTelefuncFilePath(fileKey))
      const filePath = filePaths.get(fileKey)
      if (!filePath) return null
      const fileExports: unknown = await import_(filePath)
      assert(isObject(fileExports))
      return fileExports
    },
    keys: () => [...filePaths.keys()],
  }
}
