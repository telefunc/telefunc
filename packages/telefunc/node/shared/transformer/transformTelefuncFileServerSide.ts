export { transformTelefuncFileServerSide }

import { ExportList, getExportList } from './getExportList.js'
import { assertWarning } from '../../../utils/assert.js'
import { isWebContainer } from '../../../utils/isWebContainer.js'
import { assertPosixPath } from '../../../utils/path.js'
import { generateShields } from './shields/generateShields.js'
import { getMagicString } from '../../shared/getMagicString.js'
import { toFileKey } from '../../../utils/toFileKey.js'
import { getExtensions } from '../extensionImports.js'
import path from 'node:path'

const TYPESCRIPT_EXTENSIONS = ['.ts', '.tsx', '.mts', '.cts']

/** `addDependencies()` gets the other files that decide the result. */
async function transformTelefuncFileServerSide(
  src: string,
  id: string,
  appRootDir: string,
  addDependencies: (files: string[]) => void,
) {
  assertPosixPath(id)
  assertPosixPath(appRootDir)

  const exportList = await getExportList(src, id)
  const code = ['', decorateTelefunctions(exportList, toFileKey(id, appRootDir), appRootDir)]
  if (hasTypes(id)) {
    const app = { root: appRootDir, extensions: getExtensions(appRootDir).server }
    code.push(generateShields({ path: id, exportList, app, addDependencies }))
  }

  const { magicString, getMagicStringResult } = getMagicString(src, id)

  // We append everything in order to avoid breaking source map lines for environments that don't support source maps
  magicString.append(code.join('\n\n'))

  return getMagicStringResult()
}

/** Without types, a telefunction takes arguments only with a `shield()`. */
function hasTypes(id: string): boolean {
  if (!TYPESCRIPT_EXTENSIONS.includes(path.extname(id))) return false
  if (!isWebContainer()) return true
  assertWarning(
    false,
    "TypeScript 7 doesn't run on StackBlitz yet, so Telefunc can't read the types of telefunctions: there, a telefunction with arguments needs shield(), see https://telefunc.com/shield",
    { onlyOnce: true },
  )
  return false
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
