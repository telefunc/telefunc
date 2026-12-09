export { transformTelefuncFileClientSideSync }

import { getTelefunctionKey } from '../../../utils/getTelefunctionKey.js'
import { assertPosixPath } from '../../../utils/path.js'
import { rollupSourceMapRemove } from '../../../utils/rollupSourceMap.js'
import { toFileKey } from '../../../utils/toFileKey.js'

function transformTelefuncFileClientSideSync(
  id: string,
  appRootDir: string,
  exportNames: string[],
  extensionImports: string[],
) {
  assertPosixPath(id)
  assertPosixPath(appRootDir)
  const telefuncFilePath = toFileKey(id, appRootDir)

  const code = getCode(exportNames, telefuncFilePath, extensionImports)
  return rollupSourceMapRemove(code)
}

export function getCode(exportNames: readonly string[], telefuncFilePath: string, extensionImports: string[]) {
  const lines: string[] = []

  lines.push('// @ts-nocheck')

  lines.push(...extensionImports)

  lines.push(`import { __remoteTelefunctionCall } from 'telefunc/client';`)

  exportNames.forEach((exportName) => {
    const varName = exportName === 'default' ? 'defaultExport' : exportName

    lines.push(
      `const ${varName} =  (...args) => __remoteTelefunctionCall('${telefuncFilePath}', '${exportName}', args);`,
    )

    {
      const key = getTelefunctionKey(telefuncFilePath, exportName)
      lines.push(`${varName}._key = ${JSON.stringify(key)};`)
    }

    if (exportName === 'default') {
      lines.push(`export default ${varName};`)
    } else {
      lines.push(`export { ${varName} };`)
    }
  })

  const code = lines.join('\n')
  return code
}
