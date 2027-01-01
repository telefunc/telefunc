export { findTelefunction }

import { formatTelefuncId } from '../../../shared/TelefuncId.js'
import { assert, assertUsage, errorPrefix as projectErrorPrefix } from '../../../utils/assert.js'
import { isCallable } from '../../../utils/isCallable.js'
import { isTelefuncFilePath } from '../../../utils/isTelefuncFilePath.js'
import type { Telefunction } from '../types.js'
import { assertFileCatalog, getFileCatalog } from './loadTelefuncFiles.js'
import type { Telefunctions } from './telefunctions.js'
import { assertNamingConvention } from './assertNamingConvention.js'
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
  return findInFiles(runContext, telefuncFilePath)
}

function findInTelefunctions(runContext: FindContext): null | Telefunction {
  const { telefunctions, telefunctionName } = runContext
  if (telefunctions && Object.hasOwn(telefunctions, telefunctionName)) {
    const telefunction = telefunctions[telefunctionName]
    assert(isCallable<Telefunction>(telefunction))
    return telefunction
  }
  if (runContext.logMalformedRequests) {
    const reason = telefunctions ? "`telefunctions` doesn't have it" : 'no `telefunctions` were passed to serve()'
    console.error(`${projectErrorPrefix} Telefunction ${formatTelefuncId(runContext)} not found: ${reason}.`)
  }
  return null
}

async function findInFiles(runContext: FindContext, telefuncFilePath: string): Promise<null | Telefunction> {
  assert(isTelefuncFilePath(telefuncFilePath))
  const { telefunctionName } = runContext
  const catalog = await getFileCatalog(runContext.serverConfig)
  const fileExports = catalog && (await catalog.load(telefuncFilePath))
  // An app passing `telefunctions` may have no `.telefunc.js` file left: a call of one is a stale page's.
  if (!fileExports && !runContext.telefunctions) await assertFileCatalog(catalog)
  if (fileExports && Object.hasOwn(fileExports, telefunctionName)) {
    const telefunction = fileExports[telefunctionName]
    assertUsage(
      isCallable<Telefunction>(telefunction),
      `Cannot call ${telefunctionName} in ${telefuncFilePath} because it isn't a function. ` +
        'Move shared values to a separate file, see https://telefunc.com/warning/non-function-export',
    )
    if (!runContext.serverConfig.disableNamingConvention) {
      await assertNamingConvention(telefunction, telefunctionName, telefuncFilePath, runContext.appRootDir)
    }
    return telefunction
  }

  if (runContext.logMalformedRequests) {
    console.error(`${projectErrorPrefix} ${getNotFoundErrMsg()}`)
  }
  return null

  function getNotFoundErrMsg(): string {
    let errMsg = `Telefunction ${formatTelefuncId(runContext)} not found: `
    if (!catalog) {
      assert(runContext.telefunctions)
      errMsg += `your app doesn't have any ${pc.code('.telefunc.{js|ts|...}')} file.`
    } else if (!fileExports) {
      let extraMsg: string | null = null
      if (runContext.serverConfig.telefuncFiles) {
        if (!runContext.telefunctions) assert(runContext.serverConfig.telefuncFiles.length > 0)
        assert(runContext.serverConfig.root)
        extraMsg = `Did you set ${pc.cyan('config.root')} to the *client-side* root (see https://telefunc.com/root)?`
      }
      errMsg += [
        `the file ${telefuncFilePath} doesn't exist.`,
        // Hint about config.root
        extraMsg,
        'Found `.telefunc.js` files:',
      ]
        .filter(Boolean)
        .join(' ')
      const fileKeys = catalog.keys()
      assert(!fileKeys.includes(telefuncFilePath))
      errMsg += [telefuncFilePath, ...fileKeys]
        .sort()
        .map((filePath) => `\n  ${filePath} ${fileKeys.includes(filePath) ? '[✅ Exists]' : "[❌ Doesn't exist]"}`)
        .join('')
    } else {
      assert(!Object.hasOwn(fileExports, telefunctionName))
      errMsg += `the file ${telefuncFilePath} doesn't export a telefunction named "${telefunctionName}". `
      const exportNames = Object.keys(fileExports).filter((exportName) => isCallable(fileExports[exportName]))
      if (exportNames.length === 0) {
        errMsg += `(The file ${telefuncFilePath} doesn't export any telefunction.)`
      } else {
        errMsg += 'Found telefunctions:'
        assert(!exportNames.includes(telefunctionName))
        errMsg += [telefunctionName, ...exportNames]
          .sort()
          .map(
            (exportName) =>
              `\n  ${telefuncFilePath} ${exportNames.includes(exportName) ? `exports telefunction ${exportName}() ✅` : `doesn't have an export "${exportName}" ❌`}`,
          )
          .join('')
      }
    }
    return errMsg
  }
}
