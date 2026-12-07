export { findTelefunction }

import { formatTelefuncId } from '../../../shared/TelefuncId.js'
import { assert, assertUsage, errorPrefix as projectErrorPrefix } from '../../../utils/assert.js'
import { isCallable } from '../../../utils/isCallable.js'
import type { Telefunction } from '../types.js'
import { assertFileCatalog, getFileCatalog } from './catalog.js'
import type { Telefunctions } from './telefunctions.js'
import { assertNamingConvention } from './assertNamingConvention.js'
import { assertTelefunction } from './assertTelefunction.js'
import pc from '@brillout/picocolors'

type FindContext = {
  telefuncFilePath?: string
  telefunctionName: string
  telefunctions: Telefunctions | undefined
  logMalformedRequests: boolean
  appRootDir: null | string
  serverConfig: {
    disableNamingConvention: boolean
    telefuncFiles: string[] | null
    root: string | null
  }
}

async function findTelefunction(runContext: FindContext): Promise<null | Telefunction> {
  const { telefuncFilePath } = runContext
  if (telefuncFilePath === undefined) return findInTelefunctions(runContext)
  return findInFiles({ ...runContext, telefuncFilePath })
}

function findInTelefunctions(runContext: FindContext): null | Telefunction {
  const { telefunctions, telefunctionName } = runContext
  const telefunction =
    telefunctions && Object.hasOwn(telefunctions, telefunctionName) ? telefunctions[telefunctionName] : null
  if (isCallable<Telefunction>(telefunction)) return telefunction
  if (runContext.logMalformedRequests) {
    const reason = telefunctions ? "`telefunctions` doesn't have it" : 'no `telefunctions` were passed to serve()'
    console.error(`${projectErrorPrefix} Telefunction ${formatTelefuncId(runContext)} not found: ${reason}.`)
  }
  return null
}

async function findInFiles(runContext: FindContext & { telefuncFilePath: string }): Promise<null | Telefunction> {
  const { telefuncFilePath, telefunctionName } = runContext
  const catalog = await getFileCatalog(runContext.serverConfig)
  // An app passing `telefunctions` may have no `.telefunc.js` file left: a call of one is a stale page's.
  const hasExplicit = runContext.telefunctions !== undefined
  if (!hasExplicit) assertFileCatalog(catalog)
  const fileExports = catalog && (await catalog.load(telefuncFilePath))
  const telefunction =
    fileExports && Object.hasOwn(fileExports, telefunctionName) ? fileExports[telefunctionName] : null
  if (isCallable<Telefunction>(telefunction)) {
    if (!runContext.serverConfig.disableNamingConvention) {
      await assertNamingConvention(telefunction, telefunctionName, telefuncFilePath, runContext.appRootDir)
    }
    return telefunction
  }

  if (catalog && !hasExplicit) {
    assertUsage(
      catalog.keys().length > 0,
      `No ${pc.code('.telefunc.{js|ts|...}')} file found. Did you create one? (Retrieval method: ${catalog.source}.)`,
    )
  }
  if (runContext.logMalformedRequests) {
    console.error(`${projectErrorPrefix} ${getNotFoundErrMsg()}`)
  }
  if (telefunction !== null) assertTelefunction(telefunction, telefunctionName, telefuncFilePath)
  return null

  function getNotFoundErrMsg(): string {
    let errMsg = `Telefunction ${formatTelefuncId(runContext)} not found: `
    if (!catalog) {
      errMsg += `your app doesn't have any ${pc.code('.telefunc.{js|ts|...}')} file.`
    } else if (!fileExports) {
      const telefuncFilesAll = catalog.keys()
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
        telefuncFilesAll,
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
