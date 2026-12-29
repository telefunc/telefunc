export { generateShields }

import { assertUsage } from '../../../../utils/assert.js'
import type { ExportList } from '../getExportList.js'
import { useProgram, type App } from './compiler/Compiler.js'
import type { Program } from './compiler/Program.js'
import { TypeReader } from './compiler/TypeReader.js'
import { describeProblem } from './describeProblem.js'
import { linkTable, type ShieldTable } from './linkTable.js'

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
  const { code, problem } = useProgram(path, app, (program) => {
    addDependencies(program.getDependencies(path))
    return generate(path, exportList, program)
  })
  assertUsage(problem === undefined, problem ?? '')
  return code
}

type Generated = { code: string; problem?: string }

function generate(path: string, exportList: ExportList, program: Program): Generated {
  const found = new TypeReader(program).read(path)
  const [problem] = found.problems
  if (!problem) return { code: writeCode(linkTable(found), exportList) }
  program.invalidate()
  return { code: '', problem: describeProblem(problem, path, program) }
}

function writeCode({ entries, telefunctions }: ShieldTable, exportList: ExportList): string {
  const pairs: string[] = []
  for (const { exportName, localName } of exportList) {
    const ref = telefunctions.get(exportName)
    if (ref !== undefined) pairs.push(`[${localName ?? exportName}, ${ref}]`)
  }
  if (pairs.length === 0) return ''
  return `import { __setShields } from "telefunc";\n__setShields(${writeString(JSON.stringify(entries))}, [${pairs.join(', ')}]);`
}

/** In single quotes, as JSON is full of double ones */
function writeString(json: string): string {
  return `'${json.replaceAll('\\', '\\\\').replaceAll("'", "\\'")}'`
}
