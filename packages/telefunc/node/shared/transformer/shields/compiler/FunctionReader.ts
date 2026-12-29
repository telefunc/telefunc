export { FunctionReader }

import { TypeFlags, type Signature, type Symbol, type Type } from 'typescript/async'
import { getAt } from '../../../../../utils/getAt.js'
import type { Entry, Ref } from '../../../../server/shield/types/TypeTable.js'
import { inside, type At, type FoundTypes } from './FoundTypes.js'
import { getConstraint } from './getConstraint.js'
import type { ListReader } from './ListReader.js'
import type { Program } from './Program.js'

/** Reads what functions take and answer, by their signatures: an overloaded function has several. */
class FunctionReader {
  constructor(
    private readonly program: Program,
    private readonly found: FoundTypes,
    private readonly lists: ListReader,
  ) {}

  /** Of a function that a page gets, the arguments come from the page. Of one that it sent, the answer does. */
  async read(signatures: readonly Signature[], at: At): Promise<Entry | Ref> {
    if (at.position === 'message') return 'function'
    const message: At = { ...at, position: 'message' }
    if (at.position === 'returned') {
      return { kind: 'shielded', value: 'function', shields: { args: await this.readArguments(signatures, message) } }
    }
    return { kind: 'shielded', value: 'function', shields: { return: await this.readAnswers(signatures, message) } }
  }

  async readArguments(signatures: readonly Signature[], at: At): Promise<Ref> {
    const lists = await Promise.all(signatures.map((signature) => this.readParameters(signature, at)))
    return this.found.addUnion(lists.flat(), at)
  }

  async readAnswers(signatures: readonly Signature[], at: At): Promise<Ref> {
    const answers = signatures.map((signature) => this.readAnswer(signature, inside(at, '(return)')))
    return this.found.addUnion(await Promise.all(answers), at)
  }

  private async readParameters(signature: Signature, at: At): Promise<Ref[]> {
    const parameters = await signature.getParameters()
    if (!signature.hasRestParameter) {
      return [this.found.addEntry({ kind: 'list', first: await this.readFirst(parameters, at) }, at)]
    }
    const first = await this.readFirst(parameters.slice(0, -1), at)
    const rest = getAt(parameters, parameters.length - 1)
    return this.readLists(await this.program.checker.getTypeOfSymbol(rest), at, first)
  }

  private async readFirst(parameters: readonly Symbol[], at: At): Promise<Ref[]> {
    if (parameters.length === 0) return []
    const types = await this.program.checker.getTypeOfSymbol(parameters)
    const refs = types.map(async (type, i) => {
      const ref = await this.found.add(type, inside(at, String(i)))
      if (!(await this.program.declarations.hasDefault(getAt(parameters, i)))) return ref
      return this.found.addUnion([ref, 'undefined'], at)
    })
    return Promise.all(refs)
  }

  /** The lists that start with `first` and go on as `type`: several for `...args: [string] | [number, number]`. */
  private async readLists(type: Type, at: At, first: Ref[]): Promise<Ref[]> {
    const list = await getConstraint(type, this.program)
    if (typeof list === 'string') return [this.found.giveUp(type, at, list)]
    // `(...args: never)` can't be called.
    if (list.flags & TypeFlags.Never) return []
    if (!list.isUnionType()) return [this.found.addEntry(await this.lists.read(list, at, first), at)]
    const members = await list.getTypes()
    const lists = await Promise.all(members.map((member) => this.readLists(member, at, first)))
    return lists.flat()
  }

  private async readAnswer(signature: Signature, at: At): Promise<Ref> {
    const type = await signature.getReturnType()
    // TypeScript lets a function that returns a value be passed as `() => void`.
    if (type.flags & TypeFlags.Void) return 'any'
    const awaited = await this.program.checker.getAwaitedType(type)
    return this.found.add(awaited ?? type, at)
  }
}
