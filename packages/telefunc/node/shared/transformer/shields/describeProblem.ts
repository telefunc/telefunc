export { describeProblem }

import { formatDiagnostics, TypeFlags, type Diagnostic } from 'typescript/async'
import { isTypeScriptFile } from '../../../../utils/isTypeScriptFile.js'
import { toFileKey } from '../../../../utils/toFileKey.js'
import type { Program } from './compiler/Program.js'
import type { Problem } from './compiler/FoundTypes.js'

type TelefuncFile = { telefuncFile: string; root: string; program: Program }

const MAX_ERRORS = 3

/** Tells the user which argument the server can't check, and what to do about it. */
async function describeProblem({ path, type, reason }: Problem, file: TelefuncFile): Promise<string> {
  const { telefuncFile, root, program } = file
  const lines = [
    `${toFileKey(telefuncFile, root)}: The type of ${describePath(path)} ${reason}, so what a page sends for it can't be checked.`,
  ]
  if (type.flags & TypeFlags.Any) lines.push(...(await getErrors(file)))
  else lines.push(await program.checker.typeToString(type))
  lines.push('Fix the type, or define the arguments with shield(), see https://telefunc.com/shield')
  return lines.join('\n  ')
}

function describePath([telefunction, ...argument]: string[]): string {
  if (argument.length === 0) return `\`${telefunction}()\``
  return `the argument \`${argument.join('.')}\` of \`${telefunction}()\``
}

/** What TypeScript says about the telefunc file, and about what it imports */
async function getErrors({ telefuncFile, root, program }: TelefuncFile): Promise<string[]> {
  const files = [telefuncFile, ...(await program.files.getDependencies(telefuncFile, []))]
  const errors: Diagnostic[] = []
  // `tsconfig.json` is one too
  for (const file of files.filter(isTypeScriptFile)) {
    errors.push(...(await program.compiled.getSemanticDiagnostics(file)))
    if (errors.length >= MAX_ERRORS) break
  }
  const host = { getCurrentDirectory: () => root, getCanonicalFileName: (name: string) => name, getNewLine: () => '\n' }
  return errors.slice(0, MAX_ERRORS).map((error) => formatDiagnostics([error], host).trimEnd())
}
