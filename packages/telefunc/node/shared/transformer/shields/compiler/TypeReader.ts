export { TypeReader }

import { all, SignatureKind, TypeFlags } from 'typescript/sync'
import type { Symbol, TemplateLiteralType, Type, UnionType } from 'typescript/sync'
import { assert } from '../../../../../utils/assert.js'
import { getAt } from '../../../../../utils/getAt.js'
import type { Entry, Ref } from '../../../../server/shield/types/TypeTable.js'
import { Declarations } from './Declarations.js'
import { FunctionReader } from './FunctionReader.js'
import { getConstraint, isPrimitive } from './getConstraint.js'
import { ListReader } from './ListReader.js'
import { NamedTypes } from './NamedTypes.js'
import type { Program, Questions } from './Program.js'
import { inside, type At, type Task, type TypeQueue } from './TypeQueue.js'

/** The method that gives the items of a `Map`, `[key, value]`, and of a `Set` */
const ITERATORS = { map: 'entries', set: 'values' }
const TEXT_PATTERN = 'is a text pattern that only TypeScript can check (use `string`)'

/** Reads one type at a time: the types that it's made of go to the queue. */
class TypeReader {
  readonly declarations: Declarations
  readonly functions: FunctionReader
  private readonly lists: ListReader
  private readonly namedTypes: NamedTypes

  constructor(
    private readonly program: Program,
    private readonly queue: TypeQueue,
  ) {
    this.namedTypes = new NamedTypes(program)
    this.declarations = new Declarations(program)
    this.lists = new ListReader(program, queue)
    this.functions = new FunctionReader(program, { queue, lists: this.lists, declarations: this.declarations })
  }

  *read(task: Task): Questions<Entry | Ref> {
    const { type } = task
    if (type.isBigIntLiteralType()) return { kind: 'bigint', digits: String(type.value) }
    if (type.isStringLiteralType() || type.isNumberLiteralType()) return { kind: 'const', value: type.value }
    if (type.isBooleanLiteralType()) return { kind: 'const', value: type.value }
    if (type.isUnionType()) return yield* this.readUnion(type, task)
    const constraint = yield* getConstraint(type, this.program.checker)
    if (typeof constraint === 'string') return this.queue.giveUp(type, task, constraint)
    if (constraint.id !== type.id) return this.queue.add(constraint, task)
    // `Uppercase<string>`
    if (type.isStringMappingType()) return this.queue.giveUp(type, task, TEXT_PATTERN)
    if (type.isTemplateLiteralType()) return yield* this.readTemplate(type, task)
    if (type.isTupleType()) return yield* this.lists.read(type, task)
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
    const possible = yield* this.leaveOutMixed(members)
    const refs = possible.map((member) => {
      if (isBoolean && member.isBooleanLiteralType()) return 'boolean'
      return this.queue.add(member, at)
    })
    return { kind: 'union', members: [...new Set(refs)] }
  }

  /** Narrowing `string | Date` to `Date` by an intersection leaves `(string & Date) | Date`. No value is a `string & Date`,
   *  but it looks like a brand. */
  private *leaveOutMixed(members: readonly Type[]): Questions<Type[]> {
    const mixed: Type[] = []
    for (const member of members) if (yield* isMixed(member)) mixed.push(member)
    const possible = members.filter((member) => !mixed.includes(member))
    for (const member of mixed) {
      const answers = yield* all(...possible.map((other) => this.program.checker.isTypeAssignableTo.gen(member, other)))
      if (!answers.includes(true)) possible.push(member)
    }
    return possible
  }

  private *readObject(type: Type, at: Task): Questions<Entry | Ref> {
    const { checker } = this.program
    const [properties, signatures, constructors] = yield* all(
      checker.getPropertiesOfType.gen(type),
      checker.getSignaturesOfType.gen(type, SignatureKind.Call),
      checker.getSignaturesOfType.gen(type, SignatureKind.Construct),
    )
    if (constructors.length > 0) return this.queue.giveUp(type, at, 'can only be checked by TypeScript')
    if (signatures.length > 0) return yield* this.functions.read(signatures, at)
    const name = yield* this.namedTypes.find(type, properties)
    const marker = properties.find((property) => property.escapedName === this.namedTypes.markerName)
    if (marker) {
      // Only a call can hold a channel, ...
      if (at.position === 'message') return 'never'
      return { kind: 'live', value: name ?? 'instance', later: yield* this.readMarker(marker, at) }
    }
    if (name === 'array') return yield* this.lists.read(type, at)
    if (name === 'map' || name === 'set') return yield* this.readCollection(name, properties, at)
    if (name) return name
    return yield* this.readFields(type, properties, at)
  }

  private *readFields(type: Type, properties: readonly Symbol[], at: At): Questions<Entry | Ref> {
    const [indexInfos, fields] = yield* all(
      this.program.checker.getIndexInfosOfType.gen(type),
      this.declarations.filterPublic(properties),
    )
    if (fields.length === 0 && indexInfos.length === 0) {
      // For example a `Promise`: no page can send what it is.
      if (properties.length > 0) return 'never'
      if (yield* this.isEmptyObject(type)) return 'nonNullish'
      return this.queue.giveUp(type, at, 'can only be checked by TypeScript')
    }
    const entry: Entry = { kind: 'object', fields: yield* this.readSymbols(fields, at) }
    if (indexInfos.length === 0) return entry
    const indexes = indexInfos.map(({ keyType, valueType }) => {
      return { key: this.queue.addKey(keyType, at), value: this.queue.add(valueType, inside(at, '[]')) }
    })
    return { ...entry, indexes }
  }

  /** Whether anything but `null` and `undefined` is of the type, as for `{}`. Not so for `new () => User`. */
  private *isEmptyObject(type: Type): Questions<boolean> {
    const { checker } = this.program
    const empty = yield* checker.getNonNullableType.gen(yield* checker.getUnknownType.gen())
    return yield* checker.isTypeAssignableTo.gen(empty, type)
  }

  private *readTemplate(template: TemplateLiteralType, at: At): Questions<Entry | Ref> {
    const placeholders: string[] = []
    for (const type of yield* template.getTypes.gen()) {
      const constraint = yield* getConstraint(type, this.program.checker)
      const placeholder = typeof constraint !== 'string' && getPlaceholder(constraint)
      // `${Uppercase<string>}`
      if (!placeholder) return this.queue.giveUp(template, at, TEXT_PATTERN)
      placeholders.push(placeholder)
    }
    return { kind: 'template', texts: [...template.texts], placeholders }
  }

  /** What a package declares at `[TELEFUNC_SHIELDS]`: the types of what a page sends for the value later on */
  private *readMarker(marker: Symbol, at: At): Questions<Record<string, Ref>> {
    const { checker } = this.program
    const later = yield* checker.getPropertiesOfType.gen(yield* checker.getTypeOfSymbol.gen(marker))
    return yield* this.readSymbols(later, { ...at, position: 'message' })
  }

  private *readSymbols(symbols: readonly Symbol[], at: At): Questions<Record<string, Ref>> {
    if (symbols.length === 0) return {}
    const types = yield* this.program.checker.getTypeOfSymbol.gen(symbols)
    const refs = symbols.map(({ name }, i): [string, Ref] => {
      return [name, this.queue.add(getAt(types, i), inside(at, name))]
    })
    return Object.fromEntries(refs)
  }

  /** The type of the items is the `T` of the `Iterator<T>` that `entries()` or `values()` returns. A type that extends
   *  `Map` can have other type arguments than `Map` itself. */
  private *readCollection(kind: 'map' | 'set', properties: readonly Symbol[], at: At): Questions<Entry> {
    const { checker } = this.program
    const method = properties.find(({ name }) => name === ITERATORS[kind])
    assert(method)
    const methodType = yield* checker.getTypeOfSymbol.gen(method)
    const [signature] = yield* checker.getSignaturesOfType.gen(methodType, SignatureKind.Call)
    assert(signature)
    const iterator = yield* signature.getReturnType.gen()
    assert(iterator.isTypeReference())
    const [item] = yield* checker.getTypeArguments.gen(iterator)
    assert(item)
    return { kind, item: this.queue.add(item, inside(at, '[]')) }
  }
}

/** Whether it's made of a primitive and an object */
function* isMixed(type: Type): Questions<boolean> {
  return type.isIntersectionType() && (yield* type.getTypes.gen()).some(isPrimitive)
}

function getPlaceholder({ flags }: Type): string | undefined {
  if (flags & (TypeFlags.String | TypeFlags.Any)) return 'string'
  if (flags & TypeFlags.NumberLike) return 'number'
  if (flags & TypeFlags.BigIntLike) return 'bigint'
  return undefined
}
