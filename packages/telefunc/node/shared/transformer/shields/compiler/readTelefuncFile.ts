export { TelefuncFileReader }
export type { FoundTypes }

import { SignatureKind, SymbolFlags, TypeFlags, type Signature, type Symbol } from 'typescript/sync'
import { getAt } from '../../../../../utils/getAt.js'
import type { Ref } from '../../../../server/shield/types/TypeTable.js'
import type { Program, Questions } from './Program.js'
import { TypeQueue, type At, type FoundType, type Problem } from './TypeQueue.js'
import { TypeReader } from './TypeReader.js'

/** `telefunctions` are by the names of their exports. */
type FoundTypes = { types: FoundType[]; telefunctions: Map<string, Ref>; problems: Problem[] }

type Telefunction = { name: string; signatures: readonly Signature[]; isShielded: boolean }

/** Reads the types of a telefunc file's functions. */
class TelefuncFileReader {
  private readonly queue: TypeQueue
  private readonly reader: TypeReader

  constructor(private readonly program: Program) {
    this.queue = new TypeQueue(program)
    this.reader = new TypeReader(program, this.queue)
  }

  read(telefuncFile: string): FoundTypes {
    const telefunctions = new Map<string, Ref>()
    for (const telefunction of this.findTelefunctions(telefuncFile)) {
      telefunctions.set(telefunction.name, this.readTelefunction(telefunction))
    }
    this.queue.readAll((task) => this.reader.read(task))
    const { types, problems } = this.queue
    return { types, telefunctions, problems }
  }

  private findTelefunctions(telefuncFile: string): Telefunction[] {
    const { checker } = this.program
    const telefunctions: Telefunction[] = []
    const module = checker.getSymbolOfSourceFile(telefuncFile)
    if (!module) return telefunctions
    for (const exported of checker.getExportsOfModule(module)) {
      const symbol = this.resolveAlias(exported)
      if (!(symbol.flags & SymbolFlags.Value)) continue
      const { name } = exported
      const type = checker.getTypeOfSymbol(symbol)
      if (type.flags & TypeFlags.Any) {
        this.queue.problems.push({ path: [name], type, reason: "isn't known to TypeScript" })
      }
      const signatures = checker.getSignaturesOfType(type, SignatureKind.Call)
      if (signatures.length === 0) continue
      telefunctions.push({ name, signatures, isShielded: this.reader.declarations.isShielded(symbol) })
    }
    return telefunctions
  }

  private readTelefunction({ name, signatures, isShielded }: Telefunction): Ref {
    const { functions } = this.reader
    const argument: At = { path: [name], position: 'argument', stopsBuild: true }
    const shielded: At = { path: [name], position: 'shielded', stopsBuild: false }
    const returned: At = { path: [name], position: 'returned', stopsBuild: false }
    let args: Ref
    if (isShielded) args = this.ask(functions.readArguments(signatures, shielded))
    else args = this.ask(functions.readArguments(signatures, argument))
    const result = this.ask(functions.readAnswers(signatures, returned))
    return this.queue.addEntry({ kind: 'live', value: 'function', later: { args, return: result } }, returned)
  }

  private resolveAlias(symbol: Symbol): Symbol {
    if (symbol.flags & SymbolFlags.Alias) return this.program.checker.getAliasedSymbol(symbol)
    return symbol
  }

  private ask<Answer>(questions: Questions<Answer>): Answer {
    return getAt(this.program.askAll([questions]), 0)
  }
}
