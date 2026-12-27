export { getGlobCatalog }
export type { GlobFiles }

import { assert } from '../../../utils/assert.js'
import { isObject } from '../../../utils/isObject.js'
import { isTelefuncFilePath } from '../../../utils/isTelefuncFilePath.js'
import type { Catalog } from './loadTelefuncFiles.js'

// What `import.meta.glob()` returns
type GlobFiles = Record<string, () => Promise<unknown>>

/** The `.telefunc.js` files a bundler found: a request loads only the file it calls. */
function getGlobCatalog(source: string, files: GlobFiles): Catalog {
  return {
    source,
    async load(fileKey) {
      assert(isTelefuncFilePath(fileKey))
      if (!Object.hasOwn(files, fileKey)) return null
      const loadFile = files[fileKey]
      assert(loadFile)
      const fileExports = await loadFile()
      assert(isObject(fileExports))
      return fileExports
    },
    keys: () => Object.keys(files),
  }
}
