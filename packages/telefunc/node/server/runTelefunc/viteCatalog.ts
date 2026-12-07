export { viteCatalog }

import { assert, assertWarning } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { isObject } from '../../../utils/isObject.js'
import { getNodeEnv, isProduction } from '../../../utils/isProduction.js'
import { loadTelefuncFilesWithImportBuild } from './viteCatalog/loadBuildEntry.js'
import { importBuildEntry } from './buildEntry.js'
import { getViteDevServer } from '../globalContext.js'
import type { Catalog } from './catalog.js'
import { VIRTUAL_FILE_ENTRY_ID } from '../../vite/plugins/pluginVirtualFileEntry/VIRTUAL_FILE_ENTRY_ID.js'

// Vite's import.meta.glob() returns promises
type GlobFiles = Record<string, () => Promise<unknown>>

/** The `.telefunc.js` files Vite found. In development, each request reads them again: added, edited and removed files
 *  take effect at once. */
async function viteCatalog(): Promise<Catalog | null> {
  const res = await viteCatalogSource()
  if (!res) return null
  const { moduleExports, viteProvider } = res
  assert(isObject(moduleExports), { moduleExports, viteProvider })
  assert(hasProp(moduleExports, 'telefuncFilesGlob', 'object'), { moduleExports, viteProvider })
  return globCatalog(moduleExports.telefuncFilesGlob as GlobFiles, viteProvider)
}

function globCatalog(telefuncFilesGlob: GlobFiles, source: string): Catalog {
  return {
    source,
    async load(fileKey) {
      if (!Object.hasOwn(telefuncFilesGlob, fileKey)) return null
      const fileExports = await telefuncFilesGlob[fileKey]!()
      assert(isObject(fileExports))
      return fileExports
    },
    keys: () => Object.keys(telefuncFilesGlob),
  }
}

async function viteCatalogSource() {
  if (globalThis.__TELEFUNC__IS_NON_RUNNABLE_DEV) {
    // Telefunc's Vite plugin rewrites this to `import()`: bundlers without it never see the virtual module ID
    const moduleExports = await __TELEFUNC__DYNAMIC_IMPORT('virtual:vite:telefunc:entry')
    return { moduleExports, viteProvider: 'Vite with `import()`' as const }
  }
  const viteDevServer = getViteDevServer()
  if (viteDevServer) {
    const moduleExports = await viteDevServer.ssrLoadModule(VIRTUAL_FILE_ENTRY_ID, { fixStacktrace: true })
    return { moduleExports, viteProvider: 'Vite with `ssrLoadModule()`' as const }
  }
  await importBuildEntry()
  const moduleExports = await loadTelefuncFilesWithImportBuild()
  if (moduleExports === null) return null
  assertProd()
  return { moduleExports, viteProvider: 'Vite with `@brillout/vite-plugin-server-entry`' as const }
}

function assertProd() {
  if (!isProduction()) {
    const env = getNodeEnv()
    assert(env === undefined || env === 'development' || env === '')
    assertWarning(
      false,
      `This seems to be a production environment yet process.env.NODE_ENV is ${JSON.stringify(
        env,
      )}. Set it to a different value such as "production" or "staging".`,
      { onlyOnce: true },
    )
  }
}
