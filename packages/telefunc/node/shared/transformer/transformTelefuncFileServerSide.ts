export { transformTelefuncFileServerSide }

import { ExportList, getExportList } from './getExportList.js'
import { isTypeScriptFile } from '../../../utils/isTypeScriptFile.js'
import { assertPosixPath } from '../../../utils/path.js'
import { generateShields } from './shields/generateShields.js'
import { isShieldEnabled } from '../../server/serverConfig.js'
import { getMagicString } from '../../shared/getMagicString.js'
import { toFileKey } from '../../../utils/toFileKey.js'
import { getExtensions } from '../extensionImports.js'

/** `addDependencies()` gets the other files that decide the result. Without it, no file changes from now on: that's how a
 *  build runs. */
async function transformTelefuncFileServerSide(
  src: string,
  id: string,
  appRootDir: string,
  isDev: boolean,
  addDependencies?: (files: string[]) => void,
) {
  assertPosixPath(id)
  assertPosixPath(appRootDir)

  const exportList = await getExportList(src, id)
  const code = ['', decorateTelefunctions(exportList, toFileKey(id, appRootDir), appRootDir)]
  if (!isShieldEnabled(isDev)) {
    code.push(turnChecksOff(exportList))
  } else if (isTypeScriptFile(id)) {
    // In another file, a telefunction takes arguments only with a `shield()`.
    const app = { root: appRootDir, extensions: getExtensions(appRootDir).server }
    code.push(await generateShields({ telefuncFile: id, exportList, app, addDependencies }))
  }

  const { magicString, getMagicStringResult } = getMagicString(src, id)

  // We append everything in order to avoid breaking source map lines for environments that don't support source maps
  magicString.append(code.join('\n\n'))

  return getMagicStringResult()
}

/** The code that tells the server to check nothing, see `setUnchecked()` */
function turnChecksOff(exportList: ExportList): string {
  const telefunctions = exportList.map(({ exportName, localName }) => localName ?? exportName)
  return `import { __setUnchecked } from "telefunc";\n__setUnchecked([${telefunctions.join(', ')}]);`
}

function decorateTelefunctions(exportList: ExportList, filePath: string, appRootDir: string) {
  assertPosixPath(filePath)

  return [
    'import { __decorateTelefunction } from "telefunc";',
    ...exportList.map(
      ({ exportName, localName }) =>
        // TODO: change to `fn = __decorateTelefunction(fn, ...)` so the returned wrapper sets up
        // context — enables server-side context aware telefunction calls (currently no context for direct calls).
        `__decorateTelefunction(${localName || exportName}, "${exportName}", "${filePath}", "${appRootDir}");`,
    ),
  ].join('\n')
}
