export { isTelefuncUrl }

import { getTelefuncUrl } from './serverConfig.js'
import { configReady } from './runTelefunc/viteCatalog.js'
import type { Telefunctions } from './runTelefunc/valueCatalog.js'

/** Whether a request to `pathname` is for Telefunc, once the settings the build wrote are applied. */
async function isTelefuncUrl(pathname: string, telefunctions: Telefunctions | undefined): Promise<boolean> {
  // An app passing its telefunctions has no server entry to wait for.
  if (!telefunctions) await configReady()
  return pathname === getTelefuncUrl()
}
