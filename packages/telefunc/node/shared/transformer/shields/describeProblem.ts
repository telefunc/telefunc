export { describeProblem }

import path from 'node:path'
import { TypeFlags } from 'typescript/async'
import { assert } from '../../../../utils/assert.js'
import { isTypeScriptFile } from '../../../../utils/isTypeScriptFile.js'
import type { Program } from './compiler/Program.js'
import type { Problem } from './compiler/FoundTypes.js'

const MAX_ERRORS = 3

/** Tells the user which argument the server can't check, and what to do about it. */
async function describeProblem(
  { path: at, type, reason }: Problem,
  telefuncFile: string,
  program: Program,
): Promise<string> {
  const lines = [
    `${telefuncFile}: The type of ${describePath(at)} ${reason}, so what a page sends for it can't be checked.`,
  ]
  if (type.flags & TypeFlags.Any) lines.push(...(await getErrors(telefuncFile, program)))
  else lines.push(`  ${await program.checker.typeToString(type)}`)
  lines.push('Fix the type, or define the arguments with shield(), see https://telefunc.com/shield')
  return lines.join('\n')
}

function describePath([telefunction, ...argument]: string[]): string {
  if (argument.length === 0) return `\`${telefunction}()\``
  return `the argument \`${argument.join('.')}\` of \`${telefunction}()\``
}

/** What TypeScript says about the telefunc file, and about what it imports */
async function getErrors(telefuncFile: string, program: Program): Promise<string[]> {
  const errors: string[] = []
  for (const file of [telefuncFile, ...(await program.files.getDependencies(telefuncFile, []))]) {
    // `tsconfig.json`
    if (!isTypeScriptFile(file)) continue
    const diagnostics = await program.compiled.getSemanticDiagnostics(file)
    if (diagnostics.length === 0) continue
    const source = await program.compiled.getSourceFile(file)
    assert(source)
    for (const { pos, text } of diagnostics) {
      errors.push(`  ${path.posix.basename(file)}:${source.getLineAndCharacterOfPosition(pos).line + 1}: ${text}`)
      if (errors.length === MAX_ERRORS) return errors
    }
  }
  return errors
}
