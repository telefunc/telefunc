export { transformTelefuncFileServerSide }

import { ExportList, getExportList } from './getExportList.js'
import { isNotNullish } from '../../../utils/isNullish.js'
import { assertPosixPath } from '../../../utils/path.js'
import { generateShield } from './generateShield/generateShield.js'
import { getServerConfig } from '../../server/serverConfig.js'
import { getMagicString } from '../../shared/getMagicString.js'
import { toFileKey } from '../../../utils/toFileKey.js'
import { getExtensions } from '../extensionImports.js'
import path from 'node:path'

const TYPESCRIPT_EXTENSIONS = ['.ts', '.tsx', '.mts', '.cts']

/** `addDependencies()` gets the other files that decide the result, for a bundler that keeps it between builds. */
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
  const codeDecoration = decorateTelefunctions(exportList, toFileKey(id, appRootDir), appRootDir)

  let codeShield: string | undefined
  const config = getServerConfig()
  const isShieldEnabled = isDev ? config.shield.dev : config.shield.prod
  if (TYPESCRIPT_EXTENSIONS.includes(path.extname(id)) && isShieldEnabled) {
    // Prepend the extension imports so that ts-morph follows them to load global namespace augmentations
    const extensionImports = getExtensions(appRootDir).server.map((specifier) => `import '${specifier}';`)
    const srcWithImports = [...extensionImports, src].join('\n')
    codeShield = generateShield(srcWithImports, id, appRootDir, exportList, addDependencies)
  }

  const { magicString, getMagicStringResult } = getMagicString(src, id)

  // We append everything in order to avoid breaking source map lines for environments that don't support source maps
  magicString.append(['', codeDecoration, codeShield].filter(isNotNullish).join('\n\n'))

  return getMagicStringResult()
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
