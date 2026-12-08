export { loadTelefuncFilesUsingVite, waitForBuildSettings }

import { importServerProductionEntry } from '@brillout/vite-plugin-server-entry/runtime'
import { assert, assertWarning } from '../../../utils/assert.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { hasProp } from '../../../utils/hasProp.js'
import { isObject } from '../../../utils/isObject.js'
import { getNodeEnv, isProduction } from '../../../utils/isProduction.js'
import { applyManifest, loadTelefuncFilesWithImportBuild } from './loadTelefuncFilesUsingVite/loadBuildEntry.js'
import type { Catalog } from './loadTelefuncFiles.js'
import { getViteDevServer } from '../globalContext.js'
import { config } from '../serverConfig.js'
import { VIRTUAL_FILE_ENTRY_ID } from '../../vite/plugins/pluginVirtualFileEntry/VIRTUAL_FILE_ENTRY_ID.js'

const globalObject = getGlobalObject<{ buildEntry?: Promise<void> }>('loadTelefuncFilesUsingVite.ts', {})

// Vite's import.meta.glob() returns promises
type GlobFiles = Record<string, () => Promise<unknown>>
/** Vite's virtual entry: the `.telefunc.js` files it found and, in a dev server outside Vite's process, Vite's settings. */
type ViteEntry = { telefuncFilesGlob: GlobFiles; manifest?: Record<string, unknown> }

/** The `.telefunc.js` files Vite found. In development, each request reads them again: added, edited and removed files
 *  take effect at once. */
async function loadTelefuncFilesUsingVite(): Promise<Catalog | null> {
  const res = await loadViteEntry()
  if (!res) return null
  const { telefuncFilesGlob } = res.entry
  return {
    source: res.viteProvider,
    async load(fileKey) {
      if (!Object.hasOwn(telefuncFilesGlob, fileKey)) return null
      const fileExports = await telefuncFilesGlob[fileKey]!()
      assert(isObject(fileExports))
      return fileExports
    },
    keys: () => Object.keys(telefuncFilesGlob),
  }
}

/** Applies the settings the build wrote, such as `config.channel`, before a request reads them. Rejects where the build's
 *  entry fails to load. */
async function waitForBuildSettings(): Promise<void> {
  // Vite's dev server runs in this process with the app's own settings, and an app listing its files has no Vite build.
  if (getViteDevServer() || config.telefuncFiles) return
  const res = await loadViteEntry()
  if (res?.entry.manifest) applyManifest(res.entry.manifest)
}

async function loadViteEntry(): Promise<{ entry: ViteEntry; viteProvider: string } | null> {
  if (globalThis.__TELEFUNC__IS_NON_RUNNABLE_DEV) {
    // We don't directly use import() because:
    // - Avoid Cloudflare Workers (without @cloudflare/vite-plugin) to try to bundle `import('virtual:id')`.
    // - Using import() seems to lead to a Vite HMR bug:
    //   ```js
    //   assert(false)
    //   // This line breaks the HMR of regular (runnable) apps, even though (as per the assert() above) it's never run. It seems to be a Vite bug: handleHotUpdate() receives an empty `modules` list.
    //   import('virtual:vike:global-entry:server')
    //   ```
    const moduleExports = await __TELEFUNC__DYNAMIC_IMPORT('virtual:vite:telefunc:entry')
    return { entry: assertViteEntry(moduleExports), viteProvider: 'Vite with `import()`' }
  }
  const viteDevServer = getViteDevServer()
  if (viteDevServer) {
    const moduleExports = await viteDevServer.ssrLoadModule(VIRTUAL_FILE_ENTRY_ID, { fixStacktrace: true })
    return { entry: assertViteEntry(moduleExports), viteProvider: 'Vite with `ssrLoadModule()`' }
  }
  globalObject.buildEntry ??= importBuildEntry()
  await globalObject.buildEntry
  const moduleExports = await loadTelefuncFilesWithImportBuild()
  if (moduleExports === null) return null
  assertProd()
  return { entry: assertViteEntry(moduleExports), viteProvider: 'Vite with `@brillout/vite-plugin-server-entry`' }
}

/** Imports the build's server entry, once per process: it brings the `.telefunc.js` files and the settings the build
 *  wrote. */
async function importBuildEntry(): Promise<void> {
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

// `true` only where Vite bundles Telefunc: neither Node nor another bundler sees this import (pluginBundledEntry.ts)
async function importBundledEntry() {
  if (globalThis.__TELEFUNC__IS_BUNDLED) await __TELEFUNC__DYNAMIC_IMPORT('virtual:vite:telefunc:bundled-entry')
}

function assertViteEntry(moduleExports: unknown): ViteEntry {
  assert(hasProp(moduleExports, 'telefuncFilesGlob', 'object'), { moduleExports })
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
