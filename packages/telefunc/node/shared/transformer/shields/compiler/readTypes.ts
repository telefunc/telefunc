export { startCompiler, readTypes }
export type { TelefuncFile }

import { assertUsage } from '../../../../../utils/assert.js'
import { startCompiler, useProgram, type App } from './Compiler.js'
import { describeProblem } from './describeProblem.js'
import { readTelefuncFile, type TelefuncFileTypes } from './readTelefuncFile.js'

type TelefuncFile = {
  telefuncFile: string
  app: App
  /** Files whose changes should trigger another transform. */
  addDependencies?: (files: string[]) => void
}

/** The types of a telefunc file's functions. It throws if the server couldn't check an argument. */
async function readTypes({ telefuncFile, app, addDependencies }: TelefuncFile): Promise<TelefuncFileTypes> {
  const canChange = addDependencies !== undefined
  const read = await useProgram({ telefuncFile, canChange }, app, async (program) => {
    const found = await readTelefuncFile(telefuncFile, program)
    addDependencies?.(await program.files.getDependencies(telefuncFile, found.files))
    const [problem] = found.problems
    if (!problem) return found
    // A missing file may be there at the next read.
    program.isStale = true
    return describeProblem(problem, { telefuncFile, root: app.root, program })
  })
  // Not thrown inside `useProgram()`: that would take it for a failure of TypeScript.
  if (typeof read === 'string') assertUsage(false, read, { hideStackTrace: true })
  return read
}
