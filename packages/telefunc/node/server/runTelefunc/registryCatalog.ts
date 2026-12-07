// Mechanism used by Vite/Next/Nuxt plugins for automatically loading `.telefunc.js` files.

export { registryCatalog }
export { registerTelefunction }

import type { TelefuncFiles, Telefunction } from '../types.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import type { Catalog } from './catalog.js'

// Other installed copies of telefunc register into this same key, so it must stay the same.
const g = getGlobalObject<{ telefuncFilesLoaded: null | TelefuncFiles }>('loadTelefuncFilesUsingRegistration.ts', {
  telefuncFilesLoaded: null,
})

/** The telefunctions of the `.telefunc.js` files that were loaded: Next.js, Nuxt 2, and Vite where the server entry isn't found. */
function registryCatalog(): Catalog | null {
  const registered = g.telefuncFilesLoaded
  if (!registered) return null
  return {
    source: 'automatic registration',
    load: async (fileKey) => (Object.hasOwn(registered, fileKey) ? registered[fileKey]! : null),
    keys: () => Object.keys(registered),
  }
}

function registerTelefunction(telefunction: Telefunction, exportName: string, telefuncFilePath: string) {
  g.telefuncFilesLoaded = g.telefuncFilesLoaded ?? {}
  g.telefuncFilesLoaded[telefuncFilePath] = {
    ...g.telefuncFilesLoaded[telefuncFilePath],
    [exportName]: telefunction,
  }
}
