export { ListReader }

import { all, ElementFlags, IndexKind, type TupleTypeReference, type Type } from 'typescript/sync'
import { getAt } from '../../../../../utils/getAt.js'
import type { Entry, Ref } from '../../../../server/shield/types/TypeTable.js'
import type { Program, Questions } from './Program.js'
import { inside, type At, type TypeQueue } from './TypeQueue.js'

/** Reads arrays, tuples and the parameters of functions */
class ListReader {
  constructor(
    private readonly program: Program,
    private readonly queue: TypeQueue,
  ) {}

  /** For the parameters `(a, b, ...list)`, `first` are the types of `a` and `b`, and `type` is that of `list`. */
  *read(type: Type, at: At, first: Ref[] = []): Questions<Entry> {
    if (type.isTupleType()) return yield* this.readTuple(type, at, first)
    const item = yield* this.program.checker.getIndexTypeOfType.gen(type, IndexKind.Number)
    // `(...args: any)`
    if (!item) return { kind: 'list', first, rest: 'any' }
    return { kind: 'list', first, rest: this.queue.add(item, inside(at, '[]')) }
  }

  private *readTuple(tuple: TupleTypeReference, at: At, first: Ref[]): Questions<Entry> {
    const [{ fixedLength, elementFlags }, types] = yield* all(
      tuple.getTarget.gen(),
      this.program.checker.getTypeArguments.gen(tuple),
    )
    const refs = types.map((type, i) => this.queue.add(type, inside(at, String(first.length + i))))
    if (refs.length === fixedLength) return { kind: 'list', first: [...first, ...refs] }
    const lastStart = elementFlags.findLastIndex((flags) => flags & ElementFlags.NonRequired) + 1
    return {
      kind: 'list',
      first: [...first, ...refs.slice(0, fixedLength)],
      rest: this.queue.addUnion(refs.slice(fixedLength, lastStart), at),
      last: refs.slice(lastStart),
    }
  }
}
