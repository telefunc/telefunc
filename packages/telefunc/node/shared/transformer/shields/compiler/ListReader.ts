export { ListReader }

import { all, ElementFlags, IndexKind, type TupleTypeReference, type Type } from 'typescript/sync'
import { getAt } from '../../../../../utils/getAt.js'
import type { Entry, Ref } from '../../../../server/shield/types/TypeTable.js'
import type { Program, Questions } from './Program.js'
import { inside, type At, type TypeQueue } from './TypeQueue.js'

/** Reads arrays and tuples. `first` are the types of the elements before them: the parameters before `...args`. */
class ListReader {
  constructor(
    private readonly program: Program,
    private readonly queue: TypeQueue,
  ) {}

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
    const refs = elementFlags.map((flags, i) => {
      const ref = this.queue.add(getAt(types, i), inside(at, String(i)))
      if (flags & ElementFlags.Optional) return this.queue.addUnion([ref, 'undefined'], at)
      return ref
    })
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
