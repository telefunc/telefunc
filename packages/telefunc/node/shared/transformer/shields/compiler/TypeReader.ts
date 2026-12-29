export { TypeReader }

import { all, SignatureKind, TypeFlags } from 'typescript/sync'
import type { Symbol, TemplateLiteralType, Type, UnionType } from 'typescript/sync'
import { assert } from '../../../../../utils/assert.js'
import { getAt } from '../../../../../utils/getAt.js'
import type { Entry, Ref } from '../../../../server/shield/types/TypeTable.js'
import { Declarations } from './Declarations.js'
import { FunctionReader } from './FunctionReader.js'
import { ListReader } from './ListReader.js'
import { MappedReader } from './MappedReader.js'
import { NamedTypes } from './NamedTypes.js'
import type { Program, Questions } from './Program.js'
import { inside, type At, type Task, type TypeQueue } from './TypeQueue.js'

/** Reads one type at a time: the types that it's made of go to the queue. */
class TypeReader {
  readonly declarations: Declarations
  readonly functions: FunctionReader
  private readonly lists: ListReader
  private readonly mapped: MappedReader
  private readonly namedTypes: NamedTypes

  constructor(
    private readonly program: Program,
    private readonly queue: TypeQueue,
  ) {
    this.namedTypes = new NamedTypes(program)
    this.declarations = new Declarations(program)
    this.lists = new ListReader(program, queue)
    this.mapped = new MappedReader(program, queue)
    this.functions = new FunctionReader(program, { queue, lists: this.lists, declarations: this.declarations })
  }

  *read(task: Task): Questions<Entry | Ref> {
    const { type } = task
    if (type.isBigIntLiteralType()) return ['bigint', String(type.value)]
    if (type.isStringLiteralType() || type.isNumberLiteralType()) return ['const', type.value]
    if (type.isBooleanLiteralType()) return ['const', type.value]
    if (type.isTemplateLiteralType()) return yield* readTemplate(type)
    if (type.isUnionType()) return yield* this.readUnion(type, task)
    if (type.flags & TypeFlags.Instantiable) return yield* this.readConstraint(type, task)
    if (type.isTupleType()) return yield* this.lists.read(type, task)
    if (type.isIntersectionType()) {
      const primitive = (yield* type.getTypes.gen()).find(isPrimitive)
      // `string & { __brand: 'UserId' }` is a string
      if (primitive) return this.queue.add(primitive, task)
    }
    return yield* this.readObject(type, task)
  }

  private *readUnion(union: UnionType, at: At): Questions<Entry | Ref> {
    const [members, signatures] = yield* all(
      union.getTypes.gen(),
      this.program.checker.getSignaturesOfType.gen(union, SignatureKind.Call),
    )
    // `isTest ? sendFake : send` is called as both
    if (signatures.length > 0) return yield* this.functions.read(signatures, at)
    const isBoolean = members.filter((member) => member.isBooleanLiteralType()).length === 2
    const refs = members.map((member) => {
      if (isBoolean && member.isBooleanLiteralType()) return 'boolean'
      return this.queue.add(member, at)
    })
    return ['union', ...new Set(refs)]
  }

  /** What's left of type parameters is, for example, `NoInfer<User>`. */
  private *readConstraint(type: Type, at: At): Questions<Ref> {
    const constraint = yield* this.program.checker.getBaseConstraintOfType.gen(type)
    if (!constraint) return 'any'
    return this.queue.add(constraint, at)
  }

  private *readObject(type: Type, at: Task): Questions<Entry | Ref> {
    const { checker } = this.program
    const [properties, signatures] = yield* all(
      checker.getPropertiesOfType.gen(type),
      checker.getSignaturesOfType.gen(type, SignatureKind.Call),
    )
    if (signatures.length > 0) return yield* this.functions.read(signatures, at)
    const name = yield* this.namedTypes.find(type, properties)
    const marker = properties.find((property) => property.escapedName === this.namedTypes.markerName)
    if (marker) return ['live', name ?? 'instance', yield* this.readMarker(marker, at)]
    if (name === 'array') return yield* this.lists.read(type, at)
    if (name === 'map' || name === 'set') return yield* this.readCollection(name, properties, at)
    if (name) return name
    const sent = yield* this.readToJson(properties, at)
    if (sent !== undefined) return sent
    return yield* this.readFields(type, properties, at)
  }

  /** What a returned object sends instead of itself: the fields of a Mongoose document lead to all its types. */
  private *readToJson(properties: readonly Symbol[], at: Task): Questions<Ref | undefined> {
    const { checker } = this.program
    const toJson = properties.find((property) => property.name === 'toJSON')
    if (!toJson || at.position !== 'returned') return undefined
    const type = yield* checker.getTypeOfSymbol.gen(toJson)
    const signatures = yield* checker.getSignaturesOfType.gen(type, SignatureKind.Call)
    if (signatures.length === 0) return undefined
    const answer = yield* this.functions.readAnswers(signatures, inside(at, 'toJSON'))
    // `toJSON(): this`
    if (answer === at.place) return undefined
    return answer
  }

  private *readFields(type: Type, properties: readonly Symbol[], at: At): Questions<Entry | Ref> {
    const [indexInfos, fields] = yield* all(
      this.program.checker.getIndexInfosOfType.gen(type),
      this.declarations.filterPublic(properties),
    )
    const mapped = yield* this.mapped.read(type, at)
    if (fields.length === 0 && indexInfos.length === 0 && mapped.length === 0) {
      if (properties.length === 0) return 'nonNullish'
      // For example a `Promise`: no page can send what it is.
      return 'never'
    }
    const indexes = indexInfos.map(({ keyType, valueType }): [Ref, Ref] => {
      return [this.queue.addKey(keyType, at), this.queue.add(valueType, inside(at, '[]'))]
    })
    const known = yield* this.readSymbols(fields, at)
    if (mapped.length === 0) return ['object', known, ...indexes]
    const objects = mapped.map((more) => {
      return this.queue.addRead(['object', { ...more.fields, ...known }, ...indexes, ...more.indexes], at.position)
    })
    return this.queue.addUnion(objects, at.position)
  }

  /** What a package declares at `[TELEFUNC_SHIELDS]`: the types of what a page sends for the value later on */
  private *readMarker(marker: Symbol, at: At): Questions<Record<string, Ref>> {
    const { checker } = this.program
    const later = yield* checker.getPropertiesOfType.gen(yield* checker.getTypeOfSymbol.gen(marker))
    return yield* this.readSymbols(later, { ...at, position: 'checked' })
  }

  private *readSymbols(symbols: readonly Symbol[], at: At): Questions<Record<string, Ref>> {
    if (symbols.length === 0) return {}
    const types = yield* this.program.checker.getTypeOfSymbol.gen(symbols)
    const refs = symbols.map(({ name }, i): [string, Ref] => {
      return [name, this.queue.add(getAt(types, i), inside(at, name))]
    })
    return Object.fromEntries(refs)
  }

  /** What `forEach((value, key) => {})` passes for a `Map`, a `Set`, or a type that extends them */
  private *readCollection(name: 'map' | 'set', properties: readonly Symbol[], at: At): Questions<Entry> {
    const { checker } = this.program
    const forEach = properties.find((property) => property.name === 'forEach')
    assert(forEach)
    for (const [callback] of yield* this.getParameterTypes(yield* checker.getTypeOfSymbol.gen(forEach))) {
      assert(callback)
      for (const [value, key] of yield* this.getParameterTypes(callback)) {
        // A type may have further signatures, for example one that only passes the value.
        if (!value || !key) continue
        const item = inside(at, '[]')
        if (name === 'set') return ['set', this.queue.add(value, item)]
        const keyRef = this.queue.add(key, inside(item, '0'))
        return ['map', keyRef, this.queue.add(value, inside(item, '1'))]
      }
    }
    assert(false)
  }

  private *getParameterTypes(callable: Type): Questions<Type[][]> {
    const { checker } = this.program
    const lists: Type[][] = []
    for (const signature of yield* checker.getSignaturesOfType.gen(callable, SignatureKind.Call)) {
      lists.push(yield* checker.getTypeOfSymbol.gen(yield* signature.getParameters.gen()))
    }
    return lists
  }
}

function* readTemplate(template: TemplateLiteralType): Questions<Entry> {
  const types = yield* template.getTypes.gen()
  const placeholders = types.map(({ flags }) => {
    if (flags & TypeFlags.NumberLike) return 'number'
    if (flags & TypeFlags.BigIntLike) return 'bigint'
    return 'string'
  })
  return ['template', [...template.texts], placeholders]
}

function isPrimitive({ flags }: Type): boolean {
  return !(flags & (TypeFlags.Object | TypeFlags.NonPrimitive | TypeFlags.Instantiable))
}
