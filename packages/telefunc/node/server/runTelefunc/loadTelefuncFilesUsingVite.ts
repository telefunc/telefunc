export { loadTelefuncFilesUsingVite, applyViteBuildConfig, preloadBundledEntry }

import { assert, assertWarning } from '../../../utils/assert.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { hasProp } from '../../../utils/hasProp.js'
import { isObject } from '../../../utils/isObject.js'
import { getNodeEnv, isProduction } from '../../../utils/isProduction.js'
import { isRunnableDevEnvironment } from '../../../utils/isRunnableDevEnvironment.js'
import { isTelefuncFilePath } from '../../../utils/isTelefuncFilePath.js'
import { applyManifest, loadTelefuncFilesWithImportBuild } from './loadTelefuncFilesUsingVite/loadBuildEntry.js'
import type { Catalog } from './loadTelefuncFiles.js'
import { getViteDevServer } from '../globalContext.js'
import { config } from '../serverConfig.js'
import { handleError } from './handleError.js'
import { VIRTUAL_FILE_ENTRY_ID } from '../../vite/plugins/pluginVirtualFileEntry/VIRTUAL_FILE_ENTRY_ID.js'
import { importServerProductionEntrySafely } from '../../../workarounds/denoServerEntryReadPermission.js'
import type { ViteDevServer } from 'vite'

const globalObject = getGlobalObject<{ productionEntry?: Promise<void> }>('loadTelefuncFilesUsingVite.ts', {})

// Vite's import.meta.glob() returns promises
type GlobFiles = Record<string, () => Promise<unknown>>
type ViteEntry = { telefuncFilesGlob: GlobFiles }

/** The `.telefunc.js` files Vite found. In development, each request reads them again: added, edited and removed files
 *  take effect at once. */
async function loadTelefuncFilesUsingVite(): Promise<Catalog | null> {
  const res = await loadViteEntry()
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

async function loadViteEntry(): Promise<{ entry: ViteEntry; viteProvider: string } | null> {
  if (globalThis.__TELEFUNC__IS_NON_RUNNABLE_DEV) {
    const viteProvider = 'Vite with `import()`'
    const moduleExports = await importNonRunnableDevEntry()
    return { entry: assertViteEntry(moduleExports, viteProvider), viteProvider }
  }
  const viteDevServer = getViteDevServer()
  if (viteDevServer) {
    const viteProvider = 'Vite'
    const moduleExports = await loadDevEntry(viteDevServer)
    return { entry: assertViteEntry(moduleExports, viteProvider), viteProvider }
  }
  await importProductionEntryOnce()
  const moduleExports = await loadTelefuncFilesWithImportBuild()
  if (moduleExports === null) return null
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
  globalObject.productionEntry ??= importProductionEntry()
  await globalObject.productionEntry
}

async function importProductionEntry(): Promise<void> {
  await importBundledEntry()
  const existing = await loadTelefuncFilesWithImportBuild()
  if (existing !== null) {
    assert(existing)
    return
  }
  // Another framework (e.g. Vike without Telefunc's Vite plugin) may own `dist/server/entry.*`: it registers nothing.
  const success = await importServerProductionEntrySafely()
  if (success === false) assert(!(await loadTelefuncFilesWithImportBuild()))
}

// `true` only where Vite bundles Telefunc: neither Node nor another bundler sees this import (pluginBundledEntry.ts)
async function importBundledEntry() {
  if (globalThis.__TELEFUNC__IS_BUNDLED) await __TELEFUNC__DYNAMIC_IMPORT('virtual:vite:telefunc:bundled-entry')
}

/** For an adapter that runs the bundled entry at start, in dev too as the extensions'
 *  server entries (pluginBundledEntry.ts). A failed load is logged here once and doesn't
 *  reject; a telefunction call still answers 500. */
async function preloadBundledEntry(): Promise<void> {
  try {
    await importBundledEntry()
  } catch (err) {
    handleError(err)
  }
}

/** Vite has two module runners, each with its own copy of the app's modules: the environment's, which SvelteKit 3 and
 *  React Router 8 use, and `ssrLoadModule()`'s, which Vite creates once it's called, as Vike does. Telefunctions run in
 *  the framework's. */
async function loadDevEntry(viteDevServer: ViteDevServer & { _ssrCompatModuleRunner?: object }): Promise<unknown> {
  const { ssr } = viteDevServer.environments
  const isEnvironmentRunnerUsed = isRunnableDevEnvironment(ssr) && ssr.runner.evaluatedModules.idToModuleMap.size > 0
  if (isEnvironmentRunnerUsed && !viteDevServer._ssrCompatModuleRunner) {
    return await ssr.runner.import(VIRTUAL_FILE_ENTRY_ID)
  }
  return await viteDevServer.ssrLoadModule(VIRTUAL_FILE_ENTRY_ID, { fixStacktrace: true })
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
