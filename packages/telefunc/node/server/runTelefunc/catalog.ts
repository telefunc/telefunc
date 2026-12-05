export { getCatalog }
export type { Catalog }

import { assertUsage } from '../../../utils/assert.js'
import { isVikeApp } from '../../../utils/isVikeApp.js'
import { isWebpack } from '../../../utils/isWebpack.js'
import { pathCatalog } from './pathCatalog.js'
import { registryCatalog } from './registryCatalog.js'
import { valueCatalog, type Telefunctions } from './valueCatalog.js'
import { viteCatalog } from './viteCatalog.js'
import pc from '@brillout/picocolors'

/** Where `serve()` finds the telefunctions of a file. */
type Catalog = {
  /** How the telefunctions were found, as error messages name it. */
  source: string
  /** The exports of the file `fileKey`, or `null` if there is no such file. */
  load(fileKey: string): Promise<Record<string, unknown> | null>
  /** Every file key, for error messages. */
  keys(): string[]
}

/** `null` if nothing has the file `fileKey`. */
async function getCatalog(runContext: {
  telefuncFilePath: string
  telefunctions: Telefunctions | undefined
  serverConfig: { telefuncFiles: string[] | null; root: string | null }
}): Promise<Catalog | null> {
  const { telefuncFilePath, telefunctions, serverConfig } = runContext
  // `createClient()` calls the telefunctions passed to `serve()`, with the file key `''`.
  if (telefuncFilePath === '') return telefunctions ? valueCatalog(telefunctions) : null
  const catalog = serverConfig.telefuncFiles
    ? pathCatalog(serverConfig.telefuncFiles, serverConfig.root)
    : ((await viteCatalog()) ?? registryCatalog())
  if (catalog || telefunctions) return catalog
  assertUsage(
    false,
    isVikeApp() || !isWebpack()
      ? 'The server production entry is missing. (Re-)build your app and try again. If you still get this error, then you need to manually import the server production entry, see https://github.com/brillout/vite-plugin-server-entry#manual-import'
      : `Couldn't find method for retrieving ${pc.cyan('.telefunc.js')} files. Is your stack supported?`,
  )
}
