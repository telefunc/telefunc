export { startCompiler, readTypes }
export type { TelefuncFile, TelefuncFileTypes }

import type { Checker } from 'typescript/async'
import type { Ref } from '../../../../server/shield/types/TypeTable.js'
import { assertUsage } from '../../../../../utils/assert.js'
import { startCompiler, useProgram, type App } from './Compiler.js'
import { describeProblem } from './describeProblem.js'
import type { FoundType } from './FoundTypes.js'
import { readCalls, type Call } from './readCalls.js'
import { TypeReader } from './TypeReader.js'

type TelefuncFile = {
  telefuncFile: string
  app: App
  /** Files whose changes should trigger another transform. */
  addDependencies?: (files: string[]) => void
}

type TelefuncFileTypes = { types: readonly FoundType[]; telefunctions: Map<string, Ref>; calls: Call[] }

/** The types of a telefunc file's functions. It throws if the server couldn't check an argument. */
async function readTypes(file: TelefuncFile, source?: string): Promise<TelefuncFileTypes> {
  const { telefuncFile, app, addDependencies } = file
  const canChange = addDependencies !== undefined
  const read = await useProgram({ telefuncFile, canChange }, app, async (program) => {
    const reader = new TypeReader(program)
    const telefunctions = await readExports(telefuncFile, reader, program.checker)
    let calls: Call[] = []
    if (program.hasAddons && source) calls = await readCalls(telefuncFile, source, program, reader)
    const { types, files, problem } = reader.found
    addDependencies?.(await program.files.getDependencies(telefuncFile, files))
    if (!problem) return { types, telefunctions, calls }
    // A missing file may be there at the next read.
    program.isStale = true
    return describeProblem(problem, { telefuncFile, root: app.root, program })
  })
  // Not thrown inside `useProgram()`: that would take it for a failure of TypeScript.
  if (typeof read === 'string') assertUsage(false, read, { hideStackTrace: true })
  return read
}

/** The functions by name, in the order TypeScript gives them. */
async function readExports(file: string, reader: TypeReader, checker: Checker): Promise<Map<string, Ref>> {
  const telefunctions = new Map<string, Ref>()
  const module = await checker.getSymbolOfSourceFile(file)
  if (!module) return telefunctions
  const exports = await checker.getExportsOfModule(module)
  const refs = await Promise.all(exports.map((exported) => reader.readExport(exported)))
  for (const [i, { name }] of exports.entries()) {
    const ref = refs[i]
    if (ref !== undefined) telefunctions.set(name, ref)
  }
  return telefunctions
}
