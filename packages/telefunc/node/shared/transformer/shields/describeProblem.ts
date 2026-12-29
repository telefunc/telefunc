export { describeProblem }

import path from 'node:path'
import type { Way } from './compiler/generics.js'
import type { Program } from './compiler/Program.js'
import type { Problem } from './compiler/TypeReader.js'

const MAX_ERRORS = 3

/** Tells the user which argument the server can't check, and what to do about it. */
function describeProblem({ way, reason }: Problem, telefuncFile: string, program: Program): string {
  const [name, ...steps] = describeWay(way)
  const lines = [`${telefuncFile}: ${describeReason(`${name}()`, steps.join('.'))[reason]}`]
  if (reason === 'unresolved') lines.push(...getErrors(telefuncFile, program))
  lines.push('Fix the type, or define the arguments with shield(), see https://telefunc.com/shield')
  return lines.join('\n')
}

function describeReason(telefunction: string, argument: string): Record<Problem['reason'], string> {
  return {
    anything: `${telefunction} is of type \`any\`, so what a page sends to it can't be checked.`,
    unresolved: `TypeScript can't find the type of the argument \`${argument}\` of ${telefunction}, so what a page sends for it can't be checked.`,
    endless: `The type of the argument \`${argument}\` of ${telefunction} contains larger and larger types, so what a page sends for it can't be checked.`,
  }
}

/** The export's name, then the path as refusals have it: `onSave`, `0`, `tags` */
function describeWay(way: Way): string[] {
  if ('root' in way) return []
  const from = describeWay(way.from)
  const { step } = way
  if (step === 'item') return [...from, '[]']
  if (step === 'result') return [...from, '(return)']
  if (typeof step === 'object' && 'key' in step) return [...from, step.key]
  return from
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
