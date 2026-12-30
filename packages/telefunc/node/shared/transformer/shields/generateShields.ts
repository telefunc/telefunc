export { generateShields }

import { assertWarning } from '../../../../utils/assert.js'
import type { ExportList } from '../getExportList.js'
import type { App } from './compiler/Compiler.js'
import type { TelefuncFile } from './compiler/readTypes.js'
import { makeTable, type ShieldTable } from './makeTable.js'

/** The code that tells the server the types of a telefunc file's functions, see `setShields()`. It throws if the server
 *  couldn't check an argument. */
async function generateShields({ exportList, ...file }: TelefuncFile & { exportList: ExportList }): Promise<string> {
  const typescript = await startTypeScript(file.app)
  if (!typescript) return ''
  return writeCode(makeTable(await typescript.readTypes(file)), exportList)
}

/** `undefined` where TypeScript can't run: the server then refuses the arguments that `shield()` doesn't define. */
async function startTypeScript(app: App) {
  try {
    const typescript = await import('./compiler/readTypes.js')
    await typescript.startCompiler(app)
    return typescript
  } catch (err) {
    assertWarning(
      false,
      `TypeScript can't run here, so Telefunc can't read the types of telefunctions: define their arguments with shield(), see https://telefunc.com/shield (${err})`,
      { onlyOnce: true },
    )
    return undefined
  }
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
