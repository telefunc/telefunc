// Mechanism used by Vite/Next/Nuxt plugins for automatically loading `.telefunc.js` files.

export { loadTelefuncFilesUsingRegistration }
export { registerTelefunction }

import { TelefuncFiles, Telefunction } from '../types.js'
import { assert } from '../../../utils/assert.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { isTelefuncFilePath } from '../../../utils/isTelefuncFilePath.js'
import type { Catalog } from './loadTelefuncFiles.js'

const g = getGlobalObject<{ telefuncFilesLoaded: null | TelefuncFiles }>('loadTelefuncFilesUsingRegistration.ts', {
  telefuncFilesLoaded: null,
})

function loadTelefuncFilesUsingRegistration(): Catalog | null {
  const registered = g.telefuncFilesLoaded
  if (!registered) return null
  return {
    source: 'automatic registration',
    load: async (fileKey) => {
      assert(isTelefuncFilePath(fileKey))
      return Object.hasOwn(registered, fileKey) ? registered[fileKey]! : null
    },
    keys: () => Object.keys(registered),
  }
}

function registerTelefunction(telefunction: Telefunction, exportName: string, telefuncFilePath: string) {
  assert(isTelefuncFilePath(telefuncFilePath))
  g.telefuncFilesLoaded = g.telefuncFilesLoaded ?? {}
  g.telefuncFilesLoaded[telefuncFilePath] = {
    ...g.telefuncFilesLoaded[telefuncFilePath],
    [exportName]: telefunction,
  }
}
