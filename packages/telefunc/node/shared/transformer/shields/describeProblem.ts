export { describeProblem }

import path from 'node:path'
import { TypeFlags } from 'typescript/sync'
import type { Program } from './compiler/Program.js'
import type { Problem } from './compiler/TypeQueue.js'

const MAX_ERRORS = 3

/** Tells the user which argument the server can't check, and what to do about it. */
function describeProblem({ path, type, reason }: Problem, telefuncFile: string, program: Program): string {
  const lines = [
    `${telefuncFile}: The type of ${describePath(path)} ${reason}, so what a page sends for it can't be checked.`,
  ]
  if (type.flags & TypeFlags.Any) lines.push(...getErrors(telefuncFile, program))
  else lines.push(`  ${program.checker.typeToString(type)}`)
  lines.push('Fix the type, or define the arguments with shield(), see https://telefunc.com/shield')
  return lines.join('\n')
}

function describePath([telefunction, ...argument]: string[]): string {
  if (argument.length === 0) return `\`${telefunction}()\``
  return `the argument \`${argument.join('.')}\` of \`${telefunction}()\``
}

/** What TypeScript says about the telefunc file, and about what it imports */
function getErrors(telefuncFile: string, program: Program): string[] {
  const errors: string[] = []
  for (const file of [telefuncFile, ...program.getDependencies(telefuncFile)]) {
    const source = program.compiled.getSourceFile(file)
    // `tsconfig.json`
    if (!source) continue
    for (const { pos, text } of program.compiled.getSemanticDiagnostics(file)) {
      errors.push(`  ${path.posix.basename(file)}:${getLine(source.text, pos)}: ${text}`)
      if (errors.length === MAX_ERRORS) return errors
    }
  }
  return errors
}

function getLine(text: string, position: number): number {
  return text.slice(0, position).split('\n').length
}
