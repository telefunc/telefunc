export { loadTelefuncFilesUsingVite, applyViteBuildConfig }

import { importServerProductionEntry } from '@brillout/vite-plugin-server-entry/runtime'
import { assert, assertWarning } from '../../../utils/assert.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { hasProp } from '../../../utils/hasProp.js'
import { isObject } from '../../../utils/isObject.js'
import { getNodeEnv, isProduction } from '../../../utils/isProduction.js'
import { isTelefuncFilePath } from '../../../utils/isTelefuncFilePath.js'
import { applyManifest, loadTelefuncFilesWithImportBuild } from './loadTelefuncFilesUsingVite/loadBuildEntry.js'
import type { Catalog } from './loadTelefuncFiles.js'
import { getViteDevServer } from '../globalContext.js'
import { config } from '../serverConfig.js'
import { VIRTUAL_FILE_ENTRY_ID } from '../../vite/plugins/pluginVirtualFileEntry/VIRTUAL_FILE_ENTRY_ID.js'
import { importServerProductionEntrySafely } from '../../../workarounds/denoServerEntryReadPermission.js'

const globalObject = getGlobalObject<{ productionEntry?: Promise<void> }>('loadTelefuncFilesUsingVite.ts', {})

// Vite's import.meta.glob() returns promises
type GlobFiles = Record<string, () => Promise<unknown>>
type ViteEntry = { telefuncFilesGlob: GlobFiles; manifest?: Record<string, unknown> }

/** The `.telefunc.js` files Vite found. In development, each request reads them again: added, edited and removed files
 *  take effect at once. */
async function loadTelefuncFilesUsingVite(failOnFailure = false): Promise<Catalog | null> {
  const res = await loadViteEntry(failOnFailure)
  if (!res) return null
  const { telefuncFilesGlob } = res.entry
  return {
    source: res.viteProvider,
    async load(fileKey) {
      assert(isTelefuncFilePath(fileKey))
      if (!Object.hasOwn(telefuncFilesGlob, fileKey)) return null
      const fileExports = await telefuncFilesGlob[fileKey]!()
      assert(isObject(fileExports))
      return fileExports
    },
    keys: () => Object.keys(telefuncFilesGlob),
  }
}

/** Loads Vite's build (or non-runnable dev) entry and applies its manifest to `serverConfig`. */
async function applyViteBuildConfig(): Promise<void> {
  assert(!getViteDevServer())
  assert(!config.telefuncFiles)
  if (globalThis.__TELEFUNC__IS_NON_RUNNABLE_DEV) {
    const moduleExports = await importNonRunnableDevEntry()
    assert(isObject(moduleExports), { moduleExports })
    assert(hasProp(moduleExports, 'manifest', 'object'), { moduleExports })
    applyManifest(moduleExports.manifest)
    return
  }
  await importProductionEntryOnce()
}

async function loadViteEntry(failOnFailure: boolean): Promise<{ entry: ViteEntry; viteProvider: string } | null> {
  if (globalThis.__TELEFUNC__IS_NON_RUNNABLE_DEV) {
    const viteProvider = 'Vite with `import()`'
    const moduleExports = await importNonRunnableDevEntry()
    return { entry: assertViteEntry(moduleExports, viteProvider), viteProvider }
  }
  const viteDevServer = getViteDevServer()
  if (viteDevServer) {
    const viteProvider = 'Vite with `ssrLoadModule()`'
    const moduleExports = await viteDevServer.ssrLoadModule(VIRTUAL_FILE_ENTRY_ID, { fixStacktrace: true })
    return { entry: assertViteEntry(moduleExports, viteProvider), viteProvider }
  }
  if (failOnFailure) {
    await importProductionEntry(true)
  } else {
    await importProductionEntryOnce()
  }
  const moduleExports = await loadTelefuncFilesWithImportBuild()
  if (moduleExports === null) {
    assert(!failOnFailure)
    return null
  }
  assertProd()
  const viteProvider = 'Vite with `@brillout/vite-plugin-server-entry`'
  return { entry: assertViteEntry(moduleExports, viteProvider), viteProvider }
}

async function importNonRunnableDevEntry(): Promise<unknown> {
  // We don't directly use import() because:
  // - Avoid Cloudflare Workers (without @cloudflare/vite-plugin) to try to bundle `import('virtual:id')`.
  // - Using import() seems to lead to a Vite HMR bug:
  //   ```js
  //   assert(false)
  //   // This line breaks the HMR of regular (runnable) apps, even though (as per the assert() above) it's never run. It seems to be a Vite bug: handleHotUpdate() receives an empty `modules` list.
  //   import('virtual:vike:global-entry:server')
  //   ```
  return __TELEFUNC__DYNAMIC_IMPORT('virtual:vite:telefunc:entry')
}

/** Imports the build's server entry once per process: when it is Telefunc's, it registers `.telefunc.js` files and applies
 *  its manifest. */
async function importProductionEntryOnce(): Promise<void> {
  globalObject.productionEntry ??= importProductionEntry(false)
  await globalObject.productionEntry
}

async function importProductionEntry(failOnFailure: boolean): Promise<void> {
  await importBundledEntry()
  const existing = await loadTelefuncFilesWithImportBuild()
  if (existing !== null) {
    assert(existing)
    return
  }
  const tolerateDoesNotExist = !failOnFailure
  const success = tolerateDoesNotExist
    ? await importServerProductionEntrySafely()
    : await importServerProductionEntry({ tolerateDoesNotExist: false })
  const moduleExports = await loadTelefuncFilesWithImportBuild()
  if (success === false) {
    assert(tolerateDoesNotExist)
    assert(!moduleExports)
    return
  }
  // Another framework (e.g. Vike without Telefunc's Vite plugin) may own `dist/server/entry.*`.
  if (failOnFailure) assert(moduleExports)
}

// `true` only where Vite bundles Telefunc: neither Node nor another bundler sees this import (pluginBundledEntry.ts)
async function importBundledEntry() {
  if (globalThis.__TELEFUNC__IS_BUNDLED) await __TELEFUNC__DYNAMIC_IMPORT('virtual:vite:telefunc:bundled-entry')
}

function assertViteEntry(moduleExports: unknown, viteProvider: string): ViteEntry {
  assert(isObject(moduleExports), { moduleExports, viteProvider })
  assert(hasProp(moduleExports, 'telefuncFilesGlob', 'object'), { moduleExports, viteProvider })
  for (const telefuncFilePath of Object.keys(moduleExports.telefuncFilesGlob)) {
    assert(isTelefuncFilePath(telefuncFilePath))
  }
  return moduleExports as ViteEntry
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
