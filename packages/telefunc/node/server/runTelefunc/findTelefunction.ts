export { findTelefunction }

import { formatTelefuncId } from '../../../shared/TelefuncId.js'
import { assert, assertUsage, errorPrefix as projectErrorPrefix } from '../../../utils/assert.js'
import { isCallable } from '../../../utils/isCallable.js'
import type { Telefunction } from '../types.js'
import type { Catalog } from './catalog.js'
import type { Telefunctions } from './valueCatalog.js'
import { assertNamingConvention } from './assertNamingConvention.js'
import { assertTelefunction } from './assertTelefunction.js'
import pc from '@brillout/picocolors'

async function findTelefunction(runContext: {
  telefuncFilePath: string
  telefunctionName: string
  catalog: Catalog | null
  telefunctions: Telefunctions | undefined
  logMalformedRequests: boolean
  appRootDir: null | string
  serverConfig: {
    disableNamingConvention: boolean
    telefuncFiles: string[] | null
  }
}): Promise<null | Telefunction> {
  const { catalog, telefuncFilePath, telefunctionName } = runContext
  const fileExports = catalog && (await catalog.load(telefuncFilePath))
  const telefunction =
    fileExports && Object.hasOwn(fileExports, telefunctionName) ? fileExports[telefunctionName] : null
  if (!isCallable<Telefunction>(telefunction)) {
    // An app passing `telefunctions` may have no `.telefunc.js` file left: a call of one is a stale page's.
    if (catalog && !runContext.telefunctions) {
      assertUsage(
        catalog.keys().length > 0,
        `No ${pc.code('.telefunc.{js|ts|...}')} file found. Did you create one? (Retrieval method: ${catalog.source}.)`,
      )
    }
    if (runContext.logMalformedRequests) {
      console.error(`${projectErrorPrefix} ${getNotFoundErrMsg(runContext, fileExports)}`)
    }
    if (telefunction !== null) assertTelefunction(telefunction, telefunctionName, telefuncFilePath)
    return null
  }

  if (!runContext.serverConfig.disableNamingConvention && telefuncFilePath !== '') {
    await assertNamingConvention(telefunction, telefunctionName, telefuncFilePath, runContext.appRootDir)
  }
  return telefunction
}

function getNotFoundErrMsg(
  runContext: Parameters<typeof findTelefunction>[0],
  fileExports: Record<string, unknown> | null,
): string {
  const { catalog, telefuncFilePath, telefunctionName } = runContext
  let errMsg = `Telefunction ${formatTelefuncId(runContext)} not found: `
  if (!catalog) {
    errMsg +=
      telefuncFilePath === ''
        ? 'no `telefunctions` were passed to serve().'
        : `your app doesn't have any ${pc.code('.telefunc.{js|ts|...}')} file.`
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
    assert(!telefuncFilesAll.includes(telefuncFilePath))
    errMsg += [telefuncFilePath, ...telefuncFilesAll]
      .sort()
      .map(
        (filePath) => `\n  ${filePath} ${telefuncFilesAll.includes(filePath) ? '[✅ Exists]' : "[❌ Doesn't exist]"}`,
      )
      .join('')
  } else {
    const where = telefuncFilePath === '' ? '`telefunctions`' : `the file ${telefuncFilePath}`
    errMsg += `${where} doesn't export a telefunction named "${telefunctionName}". `
    const exportNames = Object.keys(fileExports).filter((exportName) => isCallable(fileExports[exportName]))
    if (exportNames.length === 0) {
      errMsg += `(${where} doesn't export any telefunction.)`
    } else {
      errMsg += 'Found telefunctions:'
      assert(!exportNames.includes(telefunctionName))
      errMsg += [telefunctionName, ...exportNames]
        .sort()
        .map(
          (exportName) =>
            `\n  ${where} ${
              exportNames.includes(exportName)
                ? `exports telefunction ${exportName}() ✅`
                : `doesn't have an export "${exportName}" ❌`
            }`,
        )
        .join('')
    }
  }
  return errMsg
}
