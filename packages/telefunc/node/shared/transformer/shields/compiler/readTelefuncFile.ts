export { readTelefuncFile }
export type { TelefuncFileTypes }

import { SignatureKind, SymbolFlags, TypeFlags, type Checker, type Symbol } from 'typescript/async'
import type { Ref } from '../../../../server/shield/types/TypeTable.js'
import type { FoundType, Problem } from './FoundTypes.js'
import type { Program } from './Program.js'
import { TypeReader } from './TypeReader.js'

/** `telefunctions` are by the names of their exports. */
type TelefuncFileTypes = {
  types: readonly FoundType[]
  telefunctions: Map<string, Ref>
  problems: readonly Problem[]
  /** The files that declare the types */
  files: Iterable<string>
}

/** Reads the types of a telefunc file's functions. */
async function readTelefuncFile(telefuncFile: string, program: Program): Promise<TelefuncFileTypes> {
  const { checker } = program
  const reader = new TypeReader(program)
  const module = await checker.getSymbolOfSourceFile(telefuncFile)
  if (!module) return { types: [], telefunctions: new Map(), problems: [], files: [] }
  const exports = await checker.getExportsOfModule(module)
  const refs = await Promise.all(exports.map((exported) => readExport(exported, reader, checker)))
  const telefunctions = new Map<string, Ref>()
  for (const [i, { name }] of exports.entries()) {
    const ref = refs[i]
    if (ref !== undefined) telefunctions.set(name, ref)
  }
  const { types, problems, files } = reader.found
  return { types, telefunctions, problems, files }
}

/** `undefined` for what isn't a function */
async function readExport(exported: Symbol, reader: TypeReader, checker: Checker): Promise<Ref | undefined> {
  const symbol = await resolveAlias(exported, checker)
  if (!(symbol.flags & SymbolFlags.Value)) return undefined
  const type = await checker.getTypeOfSymbol(symbol)
  const { name } = exported
  if (type.flags & TypeFlags.Any) {
    reader.found.problems.push({ path: [name], type, reason: "isn't known to TypeScript" })
  }
  const signatures = await checker.getSignaturesOfType(type, SignatureKind.Call)
  if (signatures.length === 0) return undefined
  return reader.readTelefunction({ name, symbol, signatures })
}

async function resolveAlias(symbol: Symbol, checker: Checker): Promise<Symbol> {
  if (symbol.flags & SymbolFlags.Alias) return checker.getAliasedSymbol(symbol)
  return symbol
}
