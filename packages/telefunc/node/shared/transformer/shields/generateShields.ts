export { generateShields }

import { assertWarning } from '../../../../utils/assert.js'
import { isWebContainer } from '../../../../utils/isWebContainer.js'
import type { ExportList } from '../getExportList.js'
import type { TelefuncFile } from './compiler/readTypes.js'
import { makeTable, type ShieldTable } from './makeTable.js'

/** The code that tells the server the types of a telefunc file's functions, see `setShields()`. It throws if the server
 *  couldn't check an argument. */
async function generateShields({ exportList, ...file }: TelefuncFile & { exportList: ExportList }): Promise<string> {
  if (isWebContainer()) {
    assertWarning(
      false,
      "StackBlitz's TypeScript has no API, so Telefunc can't read the types of telefunctions there: a telefunction with arguments needs shield(), see https://telefunc.com/shield",
      { onlyOnce: true },
    )
    return ''
  }
  // Loads TypeScript
  const { readTypes } = await import('./compiler/readTypes.js')
  return writeCode(makeTable(await readTypes(file)), exportList)
}

function writeCode({ entries, telefunctions }: ShieldTable, exportList: ExportList): string {
  const pairs: string[] = []
  for (const { exportName, localName } of exportList) {
    const ref = telefunctions.get(exportName)
    if (ref !== undefined) pairs.push(`[${localName ?? exportName}, ${ref}]`)
  }
  if (pairs.length === 0) return ''
  const tableJson = JSON.stringify(entries)
  const stringLiteral = JSON.stringify(tableJson)
  return `import { __setShields } from "telefunc";\n__setShields(${stringLiteral}, [${pairs.join(', ')}]);`
}
