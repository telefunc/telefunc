export { ListReader }

import { ElementFlags, IndexKind, type TupleTypeReference, type Type } from 'typescript/async'
import type { Argument, Entry } from '../../../../server/shield/types/TypeTable.js'
import { inside, type At, type FoundTypes } from './FoundTypes.js'
import type { Program } from './Program.js'

/** Reads arrays, tuples and the parameters of functions */
class ListReader {
  constructor(
    private readonly program: Program,
    private readonly found: FoundTypes,
  ) {}

  /** For the parameters `(a, b, ...list)`, `first` are the types of `a` and `b`, and `type` is that of `list`. */
  async read(type: Type, at: At, first: Argument[] = []): Promise<Entry> {
    if (type.isTupleType()) return this.readTuple(type, at, first)
    const { checker } = this.program
    const [item, head] = await Promise.all([
      checker.getIndexTypeOfType(type, IndexKind.Number),
      checker.getPropertyOfType(type, '0'),
    ])
    // `(...args: any)`
    if (!item) return { kind: 'list', first, rest: 'any' }
    const rest = await this.found.add(item, inside(at, '[]'))
    if (!head) return { kind: 'list', first, rest }
    // `string[] & { 0: string }` isn't empty.
    const headType = await checker.getTypeOfSymbol(head)
    return { kind: 'list', first: [...first, await this.found.add(headType, inside(at, String(first.length)))], rest }
  }

  private async readTuple(tuple: TupleTypeReference, at: At, first: Argument[]): Promise<Entry> {
    const [{ fixedLength, elementFlags }, types] = await Promise.all([
      tuple.getTarget(),
      this.program.checker.getTypeArguments(tuple),
    ])
    const refs = await Promise.all(types.map((type, i) => this.found.add(type, inside(at, String(first.length + i)))))
    if (refs.length === fixedLength) return { kind: 'list', first: [...first, ...refs] }
    const lastStart = elementFlags.findLastIndex((flags) => flags & ElementFlags.NonRequired) + 1
    return {
      kind: 'list',
      first: [...first, ...refs.slice(0, fixedLength)],
      rest: this.found.addUnion(refs.slice(fixedLength, lastStart), at),
      last: refs.slice(lastStart),
    }
  }
}
