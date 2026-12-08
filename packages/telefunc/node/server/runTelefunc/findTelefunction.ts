export { findTelefunction }

import { assert, errorPrefix as projectErrorPrefix } from '../../../utils/assert.js'
import { isCallable } from '../../../utils/isCallable.js'
import type { Telefunction } from '../types.js'
import { assertFileCatalog, getFileCatalog, type Catalog } from './loadTelefuncFiles.js'
import { assertNamingConvention } from './assertNamingConvention.js'
import { assertTelefunction } from './assertTelefunction.js'
import pc from '@brillout/picocolors'

type FindContext = {
  telefuncFilePath: string
  telefunctionName: string
  logMalformedRequests: boolean
  appRootDir: null | string
  serverConfig: {
    disableNamingConvention: boolean
    telefuncFiles: string[] | null
    root: string | null
  }
}

async function findTelefunction(runContext: FindContext): Promise<null | Telefunction> {
  const { telefuncFilePath, telefunctionName } = runContext
  const catalog = await getFileCatalog(runContext.serverConfig)
  assertFileCatalog(catalog)
  const fileExports = await catalog.load(telefuncFilePath)
  const exportValue =
    fileExports && Object.hasOwn(fileExports, telefunctionName) ? fileExports[telefunctionName] : undefined
  if (isCallable<Telefunction>(exportValue)) {
    if (!runContext.serverConfig.disableNamingConvention) {
      await assertNamingConvention(exportValue, telefunctionName, telefuncFilePath, runContext.appRootDir)
    }
    return exportValue
  }
  if (exportValue !== undefined) assertTelefunction(exportValue, telefunctionName, telefuncFilePath)

  if (runContext.logMalformedRequests) {
    console.error(`${projectErrorPrefix} ${getNotFoundErrMsg(runContext, catalog, fileExports)}`)
  }
  return null
}

function getNotFoundErrMsg(
  runContext: FindContext,
  catalog: Catalog,
  fileExports: Record<string, unknown> | null,
): string {
  const { telefuncFilePath, telefunctionName } = runContext
  let errMsg = `Telefunction ${telefunctionName}() (${telefuncFilePath}) not found: `
  if (!fileExports) {
    errMsg += [
      `the file ${telefuncFilePath} doesn't exist.`,
      // Hint about config.root
      runContext.serverConfig.telefuncFiles &&
        `Did you set ${pc.cyan('config.root')} to the *client-side* root (see https://telefunc.com/root)?`,
      'Found `.telefunc.js` files:',
    ]
      .filter(Boolean)
      .join(' ')
    errMsg += formatAvailableList(
      telefuncFilePath,
      catalog.keys(),
      (filePath, exists) => `${filePath} ${exists ? '[✅ Exists]' : "[❌ Doesn't exist]"}`,
    )
  } else {
    errMsg += `the file ${telefuncFilePath} doesn't export a telefunction named "${telefunctionName}". `
    const exportNames = Object.keys(fileExports).filter((exportName) => isCallable(fileExports[exportName]))
    if (exportNames.length === 0) {
      errMsg += `(The file ${telefuncFilePath} doesn't export any telefunction.)`
    } else {
      errMsg += 'Found telefunctions:'
      errMsg += formatAvailableList(
        telefunctionName,
        exportNames,
        (exportName, exists) =>
          `${telefuncFilePath} ${exists ? `exports telefunction ${exportName}() ✅` : `doesn't have an export "${exportName}" ❌`}`,
      )
    }
  }
  return errMsg
}

/** One line per name, `missing` among `found`, sorted: `describe` says whether each exists. */
function formatAvailableList(
  missing: string,
  found: string[],
  describe: (name: string, exists: boolean) => string,
): string {
  assert(!found.includes(missing))
  return [missing, ...found]
    .sort()
    .map((name) => `\n  ${describe(name, found.includes(name))}`)
    .join('')
}
