export { FunctionReader }

import { TypeFlags, type Signature, type Symbol, type Type } from 'typescript/sync'
import { assert } from '../../../../../utils/assert.js'
import { getAt } from '../../../../../utils/getAt.js'
import type { Entry, Ref } from '../../../../server/shield/types/TypeTable.js'
import type { Declarations } from './Declarations.js'
import { Generics } from './generics.js'
import type { ListReader } from './ListReader.js'
import type { Program, Questions } from './Program.js'
import { inside, type At, type TypeQueue } from './TypeQueue.js'

type Readers = { queue: TypeQueue; lists: ListReader; declarations: Declarations }

/** Reads what functions take and answer, by their signatures: an overloaded function has several. */
class FunctionReader {
  private readonly generics: Generics
  private readonly queue: TypeQueue
  private readonly lists: ListReader
  private readonly declarations: Declarations

  constructor(
    private readonly program: Program,
    { queue, lists, declarations }: Readers,
  ) {
    this.generics = new Generics(program)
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
    const args = inside(at, 'args')
    const lists: Ref[] = []
    if (isGeneric(signatures)) {
      const type = yield* this.generics.getType(args.way)
      assert(type)
      lists.push(...(yield* this.readLists(type, args, [])))
    } else {
      for (const signature of signatures) lists.push(...(yield* this.readParameters(signature, args)))
    }
    return this.queue.addUnion(lists, at.position)
  }

  *readAnswers(signatures: readonly Signature[], at: At): Questions<Ref> {
    const answer = inside(at, 'answer')
    const types: Type[] = []
    if (isGeneric(signatures)) {
      const type = yield* this.generics.getType(answer.way)
      assert(type)
      types.push(type)
    } else {
      for (const signature of signatures) types.push(yield* signature.getReturnType.gen())
    }
    const refs: Ref[] = []
    for (const type of types) refs.push(yield* this.readAnswer(type, inside(at, 'result')))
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
      const ref = this.queue.add(type, inside(at, { key: String(i) }))
      if (this.declarations.isOptional(getAt(parameters, i)))
        return this.queue.addUnion([ref, 'undefined'], at.position)
      return ref
    })
  }

  /** The lists that start with `first` and go on as `type`: several for `...args: [string] | [number, number]`. */
  private *readLists(type: Type, at: At, first: Ref[]): Questions<Ref[]> {
    if (!type.isUnionType()) return [this.queue.addRead(yield* this.lists.read(type, at, first), at.position)]
    const lists: Ref[] = []
    for (const member of yield* type.getTypes.gen()) lists.push(...(yield* this.readLists(member, at, first)))
    return lists
  }

  private *readAnswer(type: Type, at: At): Questions<Ref> {
    // TypeScript lets a function that returns a value be passed as `() => void`.
    if (type.flags & TypeFlags.Void) return 'any'
    const awaited = yield* this.program.checker.getAwaitedType.gen(type)
    return this.queue.add(awaited ?? type, at)
  }
}

function isGeneric(signatures: readonly Signature[]): boolean {
  return signatures.some(({ typeParameters = [] }) => typeParameters.length > 0)
}
