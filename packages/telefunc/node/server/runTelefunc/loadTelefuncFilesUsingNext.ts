export { loadTelefuncFilesUsingNext }
export { setTelefuncFiles }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { getGlobCatalog, type GlobFiles } from './getGlobCatalog.js'
import type { Catalog } from './loadTelefuncFiles.js'

const globalObject = getGlobalObject<{ telefuncFiles?: GlobFiles }>('loadTelefuncFilesUsingNext.ts', {})

/** Called by the code that `telefunc/next` adds to the app's API route (addTelefuncFiles.ts). */
function setTelefuncFiles(telefuncFiles: GlobFiles): void {
  const files = Object.entries(telefuncFiles).map(([filePath, load]) => [filePath.slice('.'.length), load])
  globalObject.telefuncFiles = Object.fromEntries(files)
}

function loadTelefuncFilesUsingNext(): Catalog | null {
  if (!globalObject.telefuncFiles) return null
  return getGlobCatalog('Next.js', globalObject.telefuncFiles)
}
