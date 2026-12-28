export { loadTelefuncFilesUsingNext }

import { getGlobCatalog, type GlobFiles } from './getGlobCatalog.js'
import type { Catalog } from './loadTelefuncFiles.js'
import { loadTelefuncFilesUsingRegistration } from './loadTelefuncFilesUsingRegistration.js'

/** `files` are the app's, by their path from its root: `./app/todo.telefunc.ts`. Those of a shared package that a route
 *  imports registered themselves. */
function loadTelefuncFilesUsingNext(files: GlobFiles): Catalog {
  const appFiles = Object.entries(files).map(([file, loadFile]) => [file.slice('.'.length), loadFile])
  const app = getGlobCatalog('Next.js', Object.fromEntries(appFiles))
  const imported = loadTelefuncFilesUsingRegistration()
  if (!imported) return app
  return {
    source: app.source,
    load: async (fileKey) => (await app.load(fileKey)) ?? (await imported.load(fileKey)),
    keys: () => [...new Set([...app.keys(), ...imported.keys()])],
  }
}
