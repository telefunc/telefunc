export { TelefuncFileReader }
export type { FoundTypes }

import { SignatureKind, SymbolFlags, TypeFlags, type Signature, type Symbol } from 'typescript/sync'
import { getAt } from '../../../../../utils/getAt.js'
import type { Ref } from '../../../../server/shield/types/TypeTable.js'
import { enter, type Way } from './generics.js'
import type { Program, Questions } from './Program.js'
import { TypeQueue, type FoundType, type Position, type Problem } from './TypeQueue.js'
import { TypeReader } from './TypeReader.js'

/** `telefunctions` are by the names of their exports. The server can't check an argument that has a problem. */
type FoundTypes = { types: FoundType[]; telefunctions: Map<string, Ref>; problems: Problem[] }

type Telefunction = { signatures: readonly Signature[]; way: Way; isShielded: boolean }

/** Reads the types of a telefunc file's functions. */
class TelefuncFileReader {
  private readonly queue: TypeQueue
  private readonly reader: TypeReader

  constructor(private readonly program: Program) {
    this.queue = new TypeQueue(program)
    this.reader = new TypeReader(program, this.queue)
  }

  read(telefuncFile: string): FoundTypes {
    const { types, problems } = this.queue
    const telefunctions = this.findTelefunctions(telefuncFile)
    const checked = new Map<Telefunction, Ref>()
    for (const telefunction of telefunctions.values()) {
      if (!telefunction.isShielded) checked.set(telefunction, this.readArguments(telefunction, 'checked'))
    }
    this.readAll()
    // From here on, a type that the server can't check is none that it has to
    const argumentProblems = [...problems]
    const refs = new Map<string, Ref>()
    for (const [name, telefunction] of telefunctions) {
      const args = checked.get(telefunction) ?? this.readArguments(telefunction, 'sent')
      const later = { args, return: this.readResult(telefunction) }
      refs.set(name, this.queue.addRead(['live', 'function', later], 'returned'))
    }
    this.readAll()
    return { types, telefunctions: refs, problems: argumentProblems }
  }

  private findTelefunctions(telefuncFile: string): Map<string, Telefunction> {
    const { checker } = this.program
    const telefunctions = new Map<string, Telefunction>()
    const module = checker.getSymbolOfSourceFile(telefuncFile)
    if (!module) return telefunctions
    const root = { root: this.program.getInside(telefuncFile) }
    for (const exported of checker.getExportsOfModule(module)) {
      const symbol = this.resolveAlias(exported)
      if (!(symbol.flags & SymbolFlags.Value)) continue
      const type = checker.getTypeOfSymbol(symbol)
      const way = enter(root, { key: exported.name })
      if (type.flags & TypeFlags.Any) this.queue.problems.push({ way, reason: 'anything' })
      const signatures = checker.getSignaturesOfType(type, SignatureKind.Call)
      if (signatures.length === 0) continue
      const isShielded = this.reader.declarations.isShielded(symbol)
      telefunctions.set(exported.name, { signatures, way, isShielded })
    }
    return telefunctions
  }

  private resolveAlias(symbol: Symbol): Symbol {
    if (symbol.flags & SymbolFlags.Alias) return this.program.checker.getAliasedSymbol(symbol)
    return symbol
  }

  private readArguments({ signatures, way }: Telefunction, position: Position): Ref {
    return this.ask(this.reader.functions.readArguments(signatures, { way, position, level: 0 }))
  }

  private readResult({ signatures, way }: Telefunction): Ref {
    return this.ask(this.reader.functions.readAnswers(signatures, { way, position: 'returned', level: 0 }))
  }

  private ask<Answer>(questions: Questions<Answer>): Answer {
    return getAt(this.program.askAll([questions]), 0)
  }

  private readAll(): void {
    this.queue.readAll((task) => this.reader.read(task))
  }
}
