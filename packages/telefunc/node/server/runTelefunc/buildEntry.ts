export { importBuildEntry, waitForBuildEntry }

import { importServerProductionEntry } from '@brillout/vite-plugin-server-entry/runtime'
import { assert } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { applyManifest, loadTelefuncFilesWithImportBuild } from './viteCatalog/loadBuildEntry.js'
import { getViteDevServer } from '../globalContext.js'
import { config } from '../serverConfig.js'
import { handleError } from './handleError.js'

const globalObject = getGlobalObject<{ buildEntry?: Promise<void> }>('buildEntry.ts', {})

/** Imports the build's server entry, once per process: it brings the `.telefunc.js` files and the settings the build
 *  wrote (such as `config.channel`); in a dev server outside Vite's process, Vite's virtual entry brings the settings.
 *  Null where Vite's dev server or `config.telefuncFiles` gives the files. A failure is logged once here, and rejects
 *  every wait for it: each call that loads the `.telefunc.js` files then fails with it, and logs it as its own error. */
function importBuildEntry(): Promise<void> | null {
  if (getViteDevServer() || config.telefuncFiles) return null
  if (!globalObject.buildEntry) {
    globalObject.buildEntry = importEntry()
    void logFailure(globalObject.buildEntry)
  }
  return globalObject.buildEntry
}

/** Waits for the build's entry, importing it on first use, and returns whether it loaded: the settings it wrote, such
 *  as `getServerConfig().channel`, are read after it. */
async function waitForBuildEntry(): Promise<boolean> {
  try {
    await importBuildEntry()
    return true
  } catch {
    return false
  }
}

async function logFailure(buildEntry: Promise<void>): Promise<void> {
  try {
    await buildEntry
  } catch (err) {
    handleError(err)
  }
}

async function importEntry(): Promise<void> {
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

// `true` only where Vite bundles Telefunc: neither Node nor another bundler sees this import (pluginBundledEntry.ts)
async function importBundledEntry() {
  if (globalThis.__TELEFUNC__IS_BUNDLED) await __TELEFUNC__DYNAMIC_IMPORT('virtual:vite:telefunc:bundled-entry')
}
