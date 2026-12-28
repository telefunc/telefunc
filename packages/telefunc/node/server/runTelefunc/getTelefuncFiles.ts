export { getTelefuncFiles }

import type { GlobFiles } from './getGlobCatalog.js'

/** The app's `.telefunc.js` files, by file key. On Next.js, `telefunc/next` replaces the content of this module. */
function getTelefuncFiles(): GlobFiles | null {
  return null
}
