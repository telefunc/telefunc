export { isTelefuncUrl }

import { getTelefuncUrl } from './serverConfig.js'
import { configReady } from './runTelefunc/loadTelefuncFilesUsingVite.js'

/** Whether a request to `pathname` is for Telefunc, once the settings the build wrote are applied. */
async function isTelefuncUrl(pathname: string): Promise<boolean> {
  await configReady()
  return pathname === getTelefuncUrl()
}
