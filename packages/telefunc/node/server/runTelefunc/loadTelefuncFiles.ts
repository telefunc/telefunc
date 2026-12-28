export { getFileCatalog, assertFileCatalog }
export type { Catalog }

import { importServerProductionEntry } from '@brillout/vite-plugin-server-entry/runtime'
import { assert, assertUsage } from '../../../utils/assert.js'
import { isVikeApp } from '../../../utils/isVikeApp.js'
import { isWebpack } from '../../../utils/isWebpack.js'
import { getGlobCatalog } from './getGlobCatalog.js'
import { getTelefuncFiles } from './getTelefuncFiles.js'
import { loadTelefuncFilesUsingVite } from './loadTelefuncFilesUsingVite.js'
import { loadTelefuncFilesUsingRegistration } from './loadTelefuncFilesUsingRegistration.js'
import { loadTelefuncFilesFromConfig } from './loadTelefuncFilesFromConfig.js'
import pc from '@brillout/picocolors'

/** Where `serve()` finds the telefunctions of a `.telefunc.js` file. */
type Catalog = {
  /** How the files were found, as error messages name it. */
  source: string
  /** The exports of the file `fileKey`, or `null` if there is no such file. */
  load(fileKey: string): Promise<Record<string, unknown> | null>
  /** Every file key, for error messages. */
  keys(): string[]
}

/** The app's `.telefunc.js` files, or `null` where no method finds them. */
async function getFileCatalog(serverConfig: {
  telefuncFiles: string[] | null
  root: string | null
}): Promise<Catalog | null> {
  // The user can manually provide the list of `.telefunc.js` files using `config.telefuncFiles`
  if (serverConfig.telefuncFiles) return loadTelefuncFilesFromConfig(serverConfig.telefuncFiles, serverConfig.root)
  const telefuncFiles = getTelefuncFiles()
  if (telefuncFiles) return getGlobCatalog('Next.js', telefuncFiles)
  // Vite, else the files that registered themselves:
  // - Nuxt 2
  // - Vite in production where @brillout/vite-plugin-server-entry doesn't find the build's entry (with Vike and a fully
  //   custom server, or SvelteKit), see https://github.com/brillout/vite-plugin-server-entry#manual-import
  return (await loadTelefuncFilesUsingVite()) ?? loadTelefuncFilesUsingRegistration()
}

/** Throws the setup usage error when no `.telefunc.js` catalog was found or it contains no files. */
async function assertFileCatalog(catalog: Catalog | null): Promise<void> {
  if (!catalog) {
    if (isVikeApp() || !isWebpack()) {
      // Show `@brillout/vite-plugin-server-entry`'s manual-import usage error with the build's path.
      await importServerProductionEntry({ tolerateDoesNotExist: false })
      assert(false)
    }
    assertUsage(false, `Couldn't find method for retrieving ${pc.cyan('.telefunc.js')} files. Is your stack supported?`)
  }
  assertUsage(
    catalog.keys().length > 0,
    `No ${pc.code('.telefunc.{js|ts|...}')} file found. Did you create one? (Retrieval method: ${catalog.source}.)`,
  )
}
