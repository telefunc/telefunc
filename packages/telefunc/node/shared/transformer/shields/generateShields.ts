export { generateShields }

import { assertUsage, assertWarning } from '../../../../utils/assert.js'
import { isWebContainer } from '../../../../utils/isWebContainer.js'
import type { ExportList } from '../getExportList.js'
import { useProgram, type App } from './compiler/Compiler.js'
import { readTelefuncFile } from './compiler/readTelefuncFile.js'
import { describeProblem } from './describeProblem.js'
import { makeTable, type ShieldTable } from './makeTable.js'

type TelefuncFile = {
  telefuncFile: string
  exportList: ExportList
  app: App
  /** Files whose changes should trigger another transform. */
  addDependencies?: (files: string[]) => void
}

/** The code that tells the server the types of a telefunc file's functions, see `setShields()`. It throws if the server
 *  couldn't check an argument. */
async function generateShields({ telefuncFile, exportList, app, addDependencies }: TelefuncFile): Promise<string> {
  if (isWebContainer()) {
    assertWarning(
      false,
      "TypeScript 7 doesn't run on StackBlitz yet, so Telefunc can't read the types of telefunctions: there, a telefunction with arguments needs shield(), see https://telefunc.com/shield",
      { onlyOnce: true },
    )
    return ''
  }
  const canChange = addDependencies !== undefined
  const generated = await useProgram({ telefuncFile, canChange }, app, async (program) => {
    const found = await readTelefuncFile(telefuncFile, program)
    addDependencies?.(await program.files.getDependencies(telefuncFile, found.files))
    const [problem] = found.problems
    if (!problem) return { code: writeCode(makeTable(found), exportList) }
    program.invalidate()
    return { problem: await describeProblem(problem, { telefuncFile, root: app.root, program }) }
  })
  // Not thrown inside `useProgram()`: that would take it for a failure of TypeScript.
  if (generated.problem !== undefined) assertUsage(false, generated.problem, { hideStackTrace: true })
  return generated.code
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
