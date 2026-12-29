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

  *read(list: Type, at: At, first: Ref[] = []): Questions<Entry> {
    // `[1, ...Names]`
    const type = yield* this.program.getConstraint(list)
    if (type.isTupleType()) return yield* this.readTuple(type, at, first)
    const item = yield* this.program.checker.getIndexTypeOfType.gen(type, IndexKind.Number)
    // `(...args: any)`
    if (!item) return ['list', first, 'any']
    return ['list', first, this.queue.add(item, inside(at, '[]'))]
  }

  private *readTuple(tuple: TupleTypeReference, at: At, first: Ref[]): Questions<Entry> {
    const [{ fixedLength, elementFlags }, types] = yield* all(
      tuple.getTarget.gen(),
      this.program.checker.getTypeArguments.gen(tuple),
    )
    const refs = elementFlags.map((flags, i) => {
      const ref = this.queue.add(getAt(types, i), inside(at, String(i)))
      if (flags & ElementFlags.Optional) return this.queue.addUnion([ref, 'undefined'], at.position)
      return ref
    })
    if (refs.length === fixedLength) return ['list', [...first, ...refs]]
    const lastStart = elementFlags.findLastIndex((flags) => flags & ElementFlags.NonRequired) + 1
    const rest = this.queue.addUnion(refs.slice(fixedLength, lastStart), at.position)
    return ['list', [...first, ...refs.slice(0, fixedLength)], rest, refs.slice(lastStart)]
  }
}
