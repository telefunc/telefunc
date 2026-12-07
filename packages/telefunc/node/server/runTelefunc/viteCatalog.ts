export { viteCatalog }
export { configReady }

import { importServerProductionEntry } from '@brillout/vite-plugin-server-entry/runtime'
import { assert, assertWarning } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { isObject } from '../../../utils/isObject.js'
import { getNodeEnv, isProduction } from '../../../utils/isProduction.js'
import { applyManifest, loadTelefuncFilesWithImportBuild } from './viteCatalog/loadBuildEntry.js'
import { getViteDevServer } from '../globalContext.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { config } from '../serverConfig.js'
import { handleError } from './handleError.js'
import type { Catalog } from './catalog.js'
import { VIRTUAL_FILE_ENTRY_ID } from '../../vite/plugins/pluginVirtualFileEntry/VIRTUAL_FILE_ENTRY_ID.js'

const globalObject = getGlobalObject<{
  serverProductionEntry?: { imported: Promise<void>; ready: Promise<boolean> }
}>('viteCatalog.ts', {})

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

/** The settings the build wrote (such as `config.channel`) arrive with the server entry; in a dev server outside
 *  Vite's process, with Vite's virtual entry. `false` when they failed to load. */
async function configReady(): Promise<boolean> {
  return (await getServerProductionEntry()?.ready) ?? true
}

/** `ready` logs a failed import and is false; `imported` rejects with its error, which a telefunction call answers. */
function getServerProductionEntry() {
  if (getViteDevServer() || config.telefuncFiles) return null
  if (!globalObject.serverProductionEntry) {
    const imported = importServerEntry()
    globalObject.serverProductionEntry = { imported, ready: isImported(imported) }
  }
  return globalObject.serverProductionEntry
}

async function isImported(imported: Promise<void>): Promise<boolean> {
  try {
    await imported
    return true
  } catch (err) {
    handleError(err)
    return false
  }
}

async function importServerEntry(): Promise<void> {
  if (globalThis.__TELEFUNC__IS_NON_RUNNABLE_DEV) {
    const moduleExports = await __TELEFUNC__DYNAMIC_IMPORT('virtual:vite:telefunc:entry')
    assert(hasProp(moduleExports, 'manifest', 'object'))
    applyManifest(moduleExports.manifest)
    return
  }
  await importBundledEntry()
  if ((await loadTelefuncFilesWithImportBuild()) !== null) return
  try {
    await importServerProductionEntry({ tolerateDoesNotExist: true })
  } catch (err) {
    // Deno without `--allow-read` denies looking for the optional `dist/server`, which an app without a build doesn't need.
    if (err instanceof Error && err.name === 'NotCapable') return
    throw err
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
  await getServerProductionEntry()?.imported
  const moduleExports = await loadTelefuncFilesWithImportBuild()
  if (moduleExports === null) return null
  assertProd()
  return { moduleExports, viteProvider: 'Vite with `@brillout/vite-plugin-server-entry`' as const }
}

// `true` only where Vite bundles Telefunc: neither Node nor another bundler sees this import (pluginBundledEntry.ts)
async function importBundledEntry() {
  if (globalThis.__TELEFUNC__IS_BUNDLED) await __TELEFUNC__DYNAMIC_IMPORT('virtual:vite:telefunc:bundled-entry')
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
