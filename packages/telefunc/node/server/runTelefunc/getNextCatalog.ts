export { getNextCatalog }

import { getGlobCatalog, type GlobFiles } from './getGlobCatalog.js'
import type { Catalog } from './loadTelefuncFiles.js'
import { loadTelefuncFilesUsingRegistration } from './loadTelefuncFilesUsingRegistration.js'

/** `files` are the app's, by their path from its root: `./app/todo.telefunc.ts`. Those of a shared package that a route
 *  imports register themselves. */
function getNextCatalog(files: GlobFiles): Catalog {
  const appFiles = Object.entries(files).map(([file, loadFile]) => [file.slice('.'.length), loadFile])
  const app = getGlobCatalog('Next.js', Object.fromEntries(appFiles))
  return {
    source: app.source,
    async load(fileKey) {
      const imported = loadTelefuncFilesUsingRegistration()
      return (await app.load(fileKey)) ?? (await imported?.load(fileKey)) ?? null
    },
    keys() {
      const imported = loadTelefuncFilesUsingRegistration()
      return [...new Set([...app.keys(), ...(imported?.keys() ?? [])])]
    },
  }
}
