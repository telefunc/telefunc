export { generateShields }

import { assertUsage } from '../../../../utils/assert.js'
import type { ExportList } from '../getExportList.js'
import { useProgram, type App } from './compiler/Compiler.js'
import type { Program } from './compiler/Program.js'
import { TelefuncFileReader } from './compiler/TelefuncFileReader.js'
import { describeProblem } from './describeProblem.js'
import { makeTable, type ShieldTable } from './makeTable.js'

type TelefuncFile = {
  path: string
  exportList: ExportList
  app: App
  /** Gets the other files that decide the types: once one of them changes, the code is to be generated again. */
  addDependencies: (files: string[]) => void
}

/** The code that tells the server the types of a telefunc file's functions, see `setShields()`. It throws if the server
 *  couldn't check an argument. */
function generateShields({ path, exportList, app, addDependencies }: TelefuncFile): string {
  const generated = useProgram(path, app, (program) => {
    addDependencies(program.getDependencies(path))
    return generate(path, exportList, program)
  })
  if ('problem' in generated) assertUsage(false, generated.problem)
  return generated.code
}

function generate(path: string, exportList: ExportList, program: Program): { code: string } | { problem: string } {
  const found = new TelefuncFileReader(program).read(path)
  const [problem] = found.problems
  if (!problem) return { code: writeCode(makeTable(found), exportList) }
  program.invalidate()
  return { problem: describeProblem(problem, path, program) }
}

function writeCode({ entries, telefunctions }: ShieldTable, exportList: ExportList): string {
  const pairs: string[] = []
  for (const { exportName, localName } of exportList) {
    const ref = telefunctions.get(exportName)
    if (ref !== undefined) pairs.push(`[${localName ?? exportName}, ${ref}]`)
  }
  if (pairs.length === 0) return ''
  const table = writeString(JSON.stringify(entries))
  return `import { __setShields } from "telefunc";\n__setShields(${table}, [${pairs.join(', ')}]);`
}

/** In single quotes, as JSON is full of double ones */
function writeString(json: string): string {
  return `'${json.replaceAll('\\', '\\\\').replaceAll("'", "\\'")}'`
}
