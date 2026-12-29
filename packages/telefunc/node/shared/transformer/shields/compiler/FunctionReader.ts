export { FunctionReader }

import { TypeFlags, type Signature, type Symbol, type Type } from 'typescript/sync'
import { getAt } from '../../../../../utils/getAt.js'
import type { Entry, Ref } from '../../../../server/shield/types/TypeTable.js'
import type { Declarations } from './Declarations.js'
import type { ListReader } from './ListReader.js'
import type { Program, Questions } from './Program.js'
import { inside, type At, type TypeQueue } from './TypeQueue.js'

type Readers = { queue: TypeQueue; lists: ListReader; declarations: Declarations }

/** Reads what functions take and answer, by their signatures: an overloaded function has several. */
class FunctionReader {
  private readonly queue: TypeQueue
  private readonly lists: ListReader
  private readonly declarations: Declarations

  constructor(
    private readonly program: Program,
    { queue, lists, declarations }: Readers,
  ) {
    this.queue = queue
    this.lists = lists
    this.declarations = declarations
  }

  /** A page calls the functions that it gets, and answers the calls of those that it sent. */
  *read(signatures: readonly Signature[], at: At): Questions<Entry> {
    const checked: At = { ...at, position: 'checked' }
    if (at.position === 'returned') {
      return ['live', 'function', { args: yield* this.readArguments(signatures, checked) }]
    }
    return ['live', 'function', { return: yield* this.readAnswers(signatures, checked) }]
  }

  *readArguments(signatures: readonly Signature[], at: At): Questions<Ref> {
    const lists: Ref[] = []
    for (const signature of signatures) lists.push(...(yield* this.readParameters(signature, at)))
    return this.queue.addUnion(lists, at.position)
  }

  *readAnswers(signatures: readonly Signature[], at: At): Questions<Ref> {
    const refs: Ref[] = []
    for (const signature of signatures) refs.push(yield* this.readAnswer(signature, inside(at, '(return)')))
    return this.queue.addUnion(refs, at.position)
  }

  private *readParameters(signature: Signature, at: At): Questions<Ref[]> {
    const parameters = yield* signature.getParameters.gen()
    if (!signature.hasRestParameter) {
      return [this.queue.addRead(['list', yield* this.readFirst(parameters, at)], at.position)]
    }
    const first = yield* this.readFirst(parameters.slice(0, -1), at)
    const rest = getAt(parameters, parameters.length - 1)
    return yield* this.readLists(yield* this.program.checker.getTypeOfSymbol.gen(rest), at, first)
  }

  private *readFirst(parameters: readonly Symbol[], at: At): Questions<Ref[]> {
    if (parameters.length === 0) return []
    const types = yield* this.program.checker.getTypeOfSymbol.gen(parameters)
    return types.map((type, i) => {
      const ref = this.queue.add(type, inside(at, String(i)))
      if (this.declarations.isOptional(getAt(parameters, i)))
        return this.queue.addUnion([ref, 'undefined'], at.position)
      return ref
    })
  }

  /** The lists that start with `first` and go on as `type`: several for `...args: [string] | [number, number]`. */
  private *readLists(type: Type, at: At, first: Ref[]): Questions<Ref[]> {
    const list = yield* this.program.getConstraint(type)
    if (!list.isUnionType()) return [this.queue.addRead(yield* this.lists.read(list, at, first), at.position)]
    const lists: Ref[] = []
    for (const member of yield* list.getTypes.gen()) lists.push(...(yield* this.readLists(member, at, first)))
    return lists
  }

  private *readAnswer(signature: Signature, at: At): Questions<Ref> {
    const declared = yield* getDeclared(signature)
    const type = yield* declared.getReturnType.gen()
    // TypeScript lets a function that returns a value be passed as `() => void`.
    if (type.flags & TypeFlags.Void) return 'any'
    const awaited = yield* this.program.checker.getAwaitedType.gen(type)
    return this.queue.add(awaited ?? type, at)
  }
}

/** In each type that has a generic method, the method has type parameters of its own. With them,
 *  `interface Query<T> { map<U>(): Query<U> }` would contain more and more types. */
function* getDeclared(signature: Signature): Questions<Signature> {
  if (!signature.typeParameters?.length) return signature
  return (yield* signature.getTarget.gen()) ?? signature
}
