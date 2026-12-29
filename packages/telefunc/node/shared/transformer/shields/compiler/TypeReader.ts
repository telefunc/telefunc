export { TypeReader }
export type { FoundTypes, FoundType, Position, Problem }

import { all, ElementFlags, IndexKind, SignatureKind, SymbolFlags, TypeFlags } from 'typescript/sync'
import type { Signature, Symbol, TemplateLiteralType, TupleTypeReference, Type, UnionType } from 'typescript/sync'
import { assert } from '../../../../../utils/assert.js'
import type { Entry, Ref } from '../../../../server/shield/types/TypeTable.js'
import { Declarations } from './Declarations.js'
import { enter, Generics, type Way } from './generics.js'
import { NamedTypes } from './NamedTypes.js'
import type { Program, Questions } from './Program.js'

/** What the server does with a value of a type. It checks what a page sends. In what a `shield()` checks (`sent`) and in
 *  what a telefunction returns (`returned`), it only looks for functions and channels: a page sends more for them. */
type Position = 'checked' | 'sent' | 'returned'

/** A type as it was found: a `Ref` is another type that it's the same as. */
type FoundType = { read: Entry | Ref; position: Position }
type FoundTypes = { types: FoundType[]; telefunctions: Map<string, Ref>; problems: Problem[] }

/** A type that the server can't check. `anything`: the telefunction itself is typed as `any`. */
type Problem = { way: Way; reason: 'anything' | 'unresolved' | 'endless' }

/** What's left to read: `way` leads to `type`, which is `level` types deep, and goes to `place`. */
type Task = At & { type: Type; place: number }
type At = { way: Way; position: Position; level: number }
type Telefunction = { signatures: readonly Signature[]; way: Way; isShielded: boolean }
type Elements = { first: Ref[]; rest?: Ref; last?: Ref[] }

/** A type can contain larger and larger instances of itself, without an end. The input types of a Prisma client of 300
 *  models have 44,000 types, and each is found within a few levels. */
const ENDLESS = { level: 200, types: 200_000 }

/** Reads the types of a telefunc file's functions. It asks TypeScript about all types of one level together. */
class TypeReader {
  private readonly types: FoundType[] = []
  private readonly known = new Map<string, Ref>()
  private readonly problems: Problem[] = []
  private tasks: Task[] = []
  private readonly namedTypes: NamedTypes
  private readonly declarations: Declarations
  private readonly generics: Generics

  constructor(private readonly program: Program) {
    this.namedTypes = new NamedTypes(program)
    this.declarations = new Declarations(program)
    this.generics = new Generics(program)
  }

  read(telefuncFile: string): FoundTypes {
    const telefunctions = this.findTelefunctions(telefuncFile)
    const args = new Map<string, Ref>()
    for (const [name, telefunction] of telefunctions) {
      if (!telefunction.isShielded) args.set(name, this.readTelefunctionArguments(telefunction, 'checked'))
    }
    this.runTasks()
    // A type that the server can't check is only a problem where the arguments of a telefunction need it.
    const problems = [...this.problems]
    const refs = new Map<string, Ref>()
    for (const [name, telefunction] of telefunctions) {
      const later = {
        args: args.get(name) ?? this.readTelefunctionArguments(telefunction, 'sent'),
        return: this.readResult(telefunction),
      }
      refs.set(name, this.addRead(['live', 'function', later], 'returned'))
    }
    this.runTasks()
    return { types: this.types, telefunctions: refs, problems }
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
      if (type.flags & TypeFlags.Any) this.problems.push({ way, reason: 'anything' })
      const signatures = checker.getSignaturesOfType(type, SignatureKind.Call)
      if (signatures.length === 0) continue
      telefunctions.set(exported.name, { signatures, way, isShielded: this.declarations.isShielded(symbol) })
    }
    return telefunctions
  }

  private resolveAlias(symbol: Symbol): Symbol {
    if (symbol.flags & SymbolFlags.Alias) return this.program.checker.getAliasedSymbol(symbol)
    return symbol
  }

  private readTelefunctionArguments({ signatures, way }: Telefunction, position: Position): Ref {
    return this.ask(this.readArguments(signatures, { way, position, level: 0 }))
  }

  private readResult({ signatures, way }: Telefunction): Ref {
    return this.ask(this.readAnswers(signatures, { way: enter(way), position: 'returned', level: 0 }))
  }

  private ask<Answer>(questions: Questions<Answer>): Answer {
    const [answer] = this.program.askAll([questions])
    assert(answer !== undefined)
    return answer
  }

  private runTasks(): void {
    while (this.tasks.length > 0) {
      const { tasks } = this
      this.tasks = []
      const reads = this.program.askAll(tasks.map((task) => this.readType(task)))
      for (const [i, read] of reads.entries()) {
        const { place, position } = getAt(tasks, i)
        this.types[place] = { read, position }
      }
    }
  }

  /** `type`, which is read later unless it's known */
  private add(type: Type, at: At): Ref {
    const scalar = this.getScalar(type, at)
    if (scalar !== undefined) return scalar
    const id = `${at.position} ${type.id}`
    const known = this.known.get(id)
    if (known !== undefined) return known
    if (at.level > ENDLESS.level || this.types.length > ENDLESS.types) return this.giveUp(at, 'endless')
    const place = this.types.length
    this.types.push({ read: 'any', position: at.position })
    this.known.set(id, place)
    this.tasks.push({ ...at, type, place })
    return place
  }

  private addRead(read: Entry, position: Position): Ref {
    return this.types.push({ read, position }) - 1
  }

  private addUnion(refs: Ref[], position: Position): Ref {
    const [first, ...others] = new Set(refs)
    assert(first !== undefined)
    if (others.length === 0) return first
    return this.addRead(['union', first, ...others], position)
  }

  private giveUp({ way, position }: At, reason: Problem['reason']): Ref {
    this.problems.push({ way, reason })
    if (position === 'checked') return 'never'
    return 'any'
  }

  /** The types that need no question */
  private getScalar(type: Type, at: At): Ref | undefined {
    const { flags } = type
    if (type.isErrorType()) return this.giveUp(at, 'unresolved')
    if (flags & (TypeFlags.Any | TypeFlags.Unknown)) return 'any'
    if (flags & TypeFlags.NonPrimitive) return 'nonPrimitive'
    if (flags & (TypeFlags.Undefined | TypeFlags.Void)) return 'undefined'
    if (flags & TypeFlags.Null) return 'null'
    if (flags & TypeFlags.Boolean) return 'boolean'
    // With `Lowercase<string>`, whose letters aren't checked
    if (flags & (TypeFlags.String | TypeFlags.StringMapping)) return 'string'
    if (flags & (TypeFlags.Number | TypeFlags.Enum)) return 'number'
    if (flags & TypeFlags.BigInt) return 'bigint'
    // A symbol can't be sent
    if (flags & (TypeFlags.Never | TypeFlags.ESSymbolLike)) return 'never'
    return undefined
  }

  private *readType(task: Task): Questions<Entry | Ref> {
    const { type } = task
    if (type.isBigIntLiteralType()) return ['bigint', String(type.value)]
    if (type.isStringLiteralType() || type.isNumberLiteralType()) return ['const', type.value]
    if (type.isBooleanLiteralType()) return ['const', type.value]
    if (type.isTemplateLiteralType()) return yield* readTemplate(type)
    if (type.isUnionType()) return yield* this.readUnion(type, task)
    if (type.flags & TypeFlags.Instantiable) return yield* this.readConstraint(type, task)
    if (type.isTupleType()) return yield* this.readTuple(type, task)
    if (type.isIntersectionType()) {
      const primitive = (yield* type.getTypes.gen()).find(isPrimitive)
      // `string & { __brand: 'UserId' }` is a string
      if (primitive) return this.add(primitive, task)
    }
    return yield* this.readObject(type, task)
  }

  private *readUnion(union: UnionType, at: At): Questions<Entry | Ref> {
    const [members, signatures] = yield* all(
      union.getTypes.gen(),
      this.program.checker.getSignaturesOfType.gen(union, SignatureKind.Call),
    )
    // `isTest ? sendFake : send` is called as both
    if (signatures.length > 0) return yield* this.readFunction(signatures, at)
    const isBoolean = members.filter((member) => member.isBooleanLiteralType()).length === 2
    const refs = members.map((member) => {
      if (isBoolean && member.isBooleanLiteralType()) return 'boolean'
      return this.add(member, { ...at, way: enter(at.way, { member }) })
    })
    return ['union', ...new Set(refs)]
  }

  /** What's left of type parameters is, for example, `NoInfer<User>`. */
  private *readConstraint(type: Type, at: At): Questions<Ref> {
    const constraint = yield* this.program.checker.getBaseConstraintOfType.gen(type)
    if (!constraint) return 'any'
    return this.add(constraint, at)
  }

  private *readTuple(tuple: TupleTypeReference, at: At): Questions<Entry> {
    const { first, rest, last = [] } = yield* this.readElements(tuple, at)
    if (rest === undefined) return ['list', first]
    return ['list', first, rest, last]
  }

  private *readElements(tuple: TupleTypeReference, at: At): Questions<Elements> {
    const { checker } = this.program
    const [{ fixedLength, elementFlags }, types] = yield* all(
      tuple.getTarget.gen(),
      checker.getTypeArguments.gen(tuple),
    )
    const refs = elementFlags.map((flags, i) => {
      const ref = this.add(getAt(types, i), inside(at, { key: String(i) }))
      if (flags & ElementFlags.Optional) return this.addUnion([ref, 'undefined'], at.position)
      return ref
    })
    if (refs.length === fixedLength) return { first: refs }
    const lastStart = elementFlags.findLastIndex((flags) => flags & ElementFlags.NonRequired) + 1
    return {
      first: refs.slice(0, fixedLength),
      rest: this.addUnion(refs.slice(fixedLength, lastStart), at.position),
      last: refs.slice(lastStart),
    }
  }

  private *readObject(type: Type, at: At): Questions<Entry | Ref> {
    const { checker } = this.program
    const [properties, signatures] = yield* all(
      checker.getPropertiesOfType.gen(type),
      checker.getSignaturesOfType.gen(type, SignatureKind.Call),
    )
    if (signatures.length > 0) return yield* this.readFunction(signatures, at)
    const name = yield* this.namedTypes.find(type, properties)
    const marker = properties.find((property) => property.escapedName === this.namedTypes.markerName)
    if (marker) return ['live', name ?? 'nonNullish', yield* this.readMarker(marker, at)]
    if (name === 'array') return yield* this.readArray(type, at)
    if (name === 'map' || name === 'set') return yield* this.readCollection(name, properties, at)
    if (name) return name
    return yield* this.readFields(type, properties, at)
  }

  private *readArray(type: Type, at: At): Questions<Entry> {
    const item = yield* this.program.checker.getIndexTypeOfType.gen(type, IndexKind.Number)
    assert(item)
    return ['list', [], this.add(item, inside(at, 'item'))]
  }

  private *readFields(type: Type, properties: readonly Symbol[], at: At): Questions<Entry | Ref> {
    const { checker } = this.program
    const [indexInfos, fields] = yield* all(
      checker.getIndexInfosOfType.gen(type),
      this.declarations.filterPublic(properties),
    )
    if (fields.length === 0 && indexInfos.length === 0) {
      if (properties.length === 0) return 'nonNullish'
      // For example a `Promise`: no page can send what it is.
      return 'never'
    }
    const refs = yield* this.readSymbols(fields, at)
    const names = fields.map(({ name }) => name)
    const indexes = indexInfos.map(({ keyType, valueType }): [Ref, Ref] => {
      return [this.addKey(keyType, at), this.add(valueType, inside(at, 'item'))]
    })
    return ['object', Object.fromEntries(names.map((name, i) => [name, getAt(refs, i)])), ...indexes]
  }

  private *readSymbols(symbols: readonly Symbol[], at: At): Questions<Ref[]> {
    if (symbols.length === 0) return []
    const types = yield* this.program.checker.getTypeOfSymbol.gen(symbols)
    return types.map((type, i) => this.add(type, inside(at, { key: getAt(symbols, i).name })))
  }

  /** Object keys are strings. */
  private addKey(keyType: Type, { way }: At): Ref {
    if (keyType.flags & TypeFlags.Number) return 'numericString'
    return this.add(keyType, { way, position: 'checked', level: 0 })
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
        const item = inside(at, 'item')
        if (name === 'set') return ['set', this.add(value, item)]
        return ['map', this.add(key, inside(item, { key: '0' })), this.add(value, inside(item, { key: '1' }))]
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

  /** What a package declares at `[TELEFUNC_SHIELDS]`: the types of what a page sends for the value later on */
  private *readMarker(marker: Symbol, at: At): Questions<Record<string, Ref>> {
    const { checker } = this.program
    const later = yield* checker.getPropertiesOfType.gen(yield* checker.getTypeOfSymbol.gen(marker))
    const refs = yield* this.readSymbols(later, { ...at, position: 'checked' })
    return Object.fromEntries(later.map(({ name }, i) => [name, getAt(refs, i)]))
  }

  /** A page calls the functions that it gets, and answers the calls of those that it sent. */
  private *readFunction(signatures: readonly Signature[], at: At): Questions<Entry> {
    const checked: At = { ...at, position: 'checked' }
    if (at.position === 'returned')
      return ['live', 'function', { args: yield* this.readArguments(signatures, checked) }]
    return ['live', 'function', { return: yield* this.readAnswers(signatures, checked) }]
  }

  private *readArguments(signatures: readonly Signature[], at: At): Questions<Ref> {
    const args = inside(at, 'args')
    const lists: Ref[] = []
    if (isGeneric(signatures)) {
      const type = yield* this.generics.getType(args.way)
      assert(type)
      lists.push(...(yield* this.readLists([], type, args)))
    } else {
      for (const signature of signatures) lists.push(...(yield* this.readParameters(signature, args)))
    }
    return this.addUnion(lists, at.position)
  }

  private *readParameters(signature: Signature, at: At): Questions<Ref[]> {
    const parameters = yield* signature.getParameters.gen()
    if (!signature.hasRestParameter) return [this.addRead(['list', yield* this.readFirst(parameters, at)], at.position)]
    const rest = getAt(parameters, parameters.length - 1)
    const first = yield* this.readFirst(parameters.slice(0, -1), at)
    return yield* this.readLists(first, yield* this.program.checker.getTypeOfSymbol.gen(rest), at)
  }

  private *readFirst(parameters: readonly Symbol[], at: At): Questions<Ref[]> {
    if (parameters.length === 0) return []
    const types = yield* this.program.checker.getTypeOfSymbol.gen(parameters)
    return types.map((type, i) => {
      const ref = this.add(type, inside(at, { key: String(i) }))
      if (this.declarations.isOptional(getAt(parameters, i))) return this.addUnion([ref, 'undefined'], at.position)
      return ref
    })
  }

  /** The lists that start with `first` and go on as `type`: several for `...args: [string] | [number, number]`. */
  private *readLists(first: Ref[], type: Type, at: At): Questions<Ref[]> {
    if (type.isUnionType()) {
      const lists: Ref[] = []
      for (const member of yield* type.getTypes.gen()) lists.push(...(yield* this.readLists(first, member, at)))
      return lists
    }
    if (type.isTupleType()) {
      const elements = yield* this.readElements(type, at)
      const all = [...first, ...elements.first]
      if (elements.rest === undefined) return [this.addRead(['list', all], at.position)]
      return [this.addRead(['list', all, elements.rest, elements.last], at.position)]
    }
    const item = yield* this.program.checker.getIndexTypeOfType.gen(type, IndexKind.Number)
    let rest: Ref = 'any'
    if (item) rest = this.add(item, inside(at, 'item'))
    return [this.addRead(['list', first, rest], at.position)]
  }

  private *readAnswers(signatures: readonly Signature[], at: At): Questions<Ref> {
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
    return this.addUnion(refs, at.position)
  }

  private *readAnswer(type: Type, at: At): Questions<Ref> {
    // TypeScript lets a function that returns a value be passed as `() => void`.
    if (type.flags & TypeFlags.Void) return 'any'
    const awaited = yield* this.program.checker.getAwaitedType.gen(type)
    return this.add(awaited ?? type, at)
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

function inside(at: At, step: Parameters<typeof enter>[1]): At {
  return { ...at, way: enter(at.way, step), level: at.level + 1 }
}

function isGeneric(signatures: readonly Signature[]): boolean {
  return signatures.some(({ typeParameters = [] }) => typeParameters.length > 0)
}

function isPrimitive({ flags }: Type): boolean {
  return !(flags & (TypeFlags.Object | TypeFlags.NonPrimitive | TypeFlags.Instantiable))
}

function getAt<Item>(items: readonly Item[], i: number): Item {
  const item = items[i]
  assert(item !== undefined)
  return item
}
