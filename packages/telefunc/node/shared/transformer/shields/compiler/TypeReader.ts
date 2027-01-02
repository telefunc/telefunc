export { TypeReader }

import { SignatureKind, SymbolFlags, TypeFlags } from 'typescript/async'
import type { Symbol, TemplateLiteralType, Type, UnionType } from 'typescript/async'
import { assert } from '../../../../../utils/assert.js'
import { getAt } from '../../../../../utils/getAt.js'
import type { Entry, Ref } from '../../../../server/shield/types/TypeTable.js'
import { FoundTypes, inside, type At, type FoundType } from './FoundTypes.js'
import { FunctionReader } from './FunctionReader.js'
import { getConstraint, leaveOutMixed } from './getConstraint.js'
import { ListReader } from './ListReader.js'
import type { Field } from './Declarations.js'
import type { Program } from './Program.js'

/** The method that gives the items of a `Map`, `[key, value]`, and of a `Set` */
const ITERATORS = { map: 'entries', set: 'values' }
const TEXT_PATTERN = 'is a text pattern that only TypeScript can check (use `string`)'

/** What a page sends with a call: the types check it, or a `shield()` does. */
const ARGUMENT = { position: 'argument', stopsBuild: true } as const
const SCHEMA_ARGUMENT = { position: 'schemaArgument', stopsBuild: false } as const
const RETURNED = { position: 'returned', stopsBuild: false } as const

/** Reads types, each with all that it's made of. */
class TypeReader {
  readonly found: FoundTypes
  private readonly functions: FunctionReader
  private readonly lists: ListReader

  constructor(private readonly program: Program) {
    this.found = new FoundTypes((type, at, found) => this.read(type, at, found))
    this.lists = new ListReader(program, this.found)
    this.functions = new FunctionReader(program, this.found, this.lists)
  }

  /** A telefunction by its exported name, or `undefined` for what isn't a function. */
  async readExport(exported: Symbol): Promise<Ref | undefined> {
    const { checker, declarations, namedTypes } = this.program
    let symbol = exported
    if (symbol.flags & SymbolFlags.Alias) symbol = await checker.getAliasedSymbol(symbol)
    if (!(symbol.flags & SymbolFlags.Value)) return undefined
    const path = [exported.name]
    const type = await checker.getTypeOfSymbol(symbol)
    if (type.flags & TypeFlags.Any) {
      this.found.problem ??= { path, type, reason: "isn't known to TypeScript" }
    }
    const signatures = await checker.getSignaturesOfType(type, SignatureKind.Call)
    if (signatures.length === 0) return undefined

    let argument: At = { path, ...ARGUMENT }
    if (await declarations.isShielded(symbol, namedTypes.shield)) argument = { path, ...SCHEMA_ARGUMENT }
    const returned: At = { path, ...RETURNED }
    const [args, result] = await Promise.all([
      this.functions.readArguments(signatures, argument),
      this.functions.readAnswers(signatures, returned),
    ])
    return this.found.addEntry({ kind: 'shielded', value: 'function', shields: { args, return: result } }, returned)
  }

  private async read(type: Type, at: At, found: FoundType): Promise<Entry | Ref> {
    if (type.isBigIntLiteralType()) return { kind: 'bigint', digits: String(type.value) }
    if (type.isStringLiteralType() || type.isNumberLiteralType()) return { kind: 'const', value: type.value }
    if (type.isBooleanLiteralType()) return { kind: 'const', value: type.value }
    if (type.isUnionType()) return this.readUnion(type, at)
    const constraint = await getConstraint(type, this.program, found)
    if (typeof constraint === 'string') return this.found.giveUp(type, at, constraint)
    if (constraint.id !== type.id) return this.found.add(constraint, at)
    // `Uppercase<string>`
    if (type.isStringMappingType()) return this.found.giveUp(type, at, TEXT_PATTERN)
    if (type.isTemplateLiteralType()) return this.readTemplate(type, at)
    if (type.isTupleType()) return this.lists.read(type, at)
    return this.readObject(type, at)
  }

  private async readUnion(union: UnionType, at: At): Promise<Entry | Ref> {
    const [members, name] = await Promise.all([union.getTypes(), union.getAliasSymbol()])
    this.found.addFiles([name])
    // Spares the question for most unions
    if (!members.some(({ flags }) => flags & TypeFlags.Primitive)) {
      const signatures = await this.program.checker.getSignaturesOfType(union, SignatureKind.Call)
      // `isTest ? sendFake : send` is called as both
      if (signatures.length > 0) return this.functions.read(signatures, at)
    }
    const isBoolean = members.filter((member) => member.isBooleanLiteralType()).length === 2
    let possible = members
    if (members.some((type) => type.isIntersectionType())) possible = await leaveOutMixed(members, this.program)
    const refs = possible.map(async (member) => {
      if (isBoolean && member.isBooleanLiteralType()) return 'boolean'
      return this.found.add(member, at)
    })
    return { kind: 'union', members: [...new Set(await Promise.all(refs))] }
  }

  private async readObject(type: Type, at: At): Promise<Entry | Ref> {
    const { checker } = this.program
    const [properties, signatures, constructors] = await Promise.all([
      checker.getPropertiesOfType(type),
      checker.getSignaturesOfType(type, SignatureKind.Call),
      checker.getSignaturesOfType(type, SignatureKind.Construct),
    ])
    if (constructors.length > 0) return this.found.giveUp(type, at, 'can only be checked by TypeScript')
    if (signatures.length > 0) return this.functions.read(signatures, at)
    const { namedTypes } = this.program
    const name = await namedTypes.find(type, properties)
    const marker = properties.find((property) => property.escapedName === namedTypes.markerName)
    if (marker) {
      // Only a call can hold a channel, ...
      if (at.position === 'message') return 'never'
      return { kind: 'shielded', value: name ?? 'instance', shields: await this.readMarker(marker, at) }
    }
    if (name === 'array') return this.lists.read(type, at)
    if (name === 'map' || name === 'set') return this.readCollection(type, name, at)
    if (name) return name
    return this.readFields(type, properties, at)
  }

  private async readFields(type: Type, properties: readonly Symbol[], at: At): Promise<Entry | Ref> {
    this.found.addFiles(properties)
    const [indexInfos, declared] = await Promise.all([
      this.program.checker.getIndexInfosOfType(type),
      this.getFields(properties),
    ])
    // No object has such a field. Whether it's private may be in a file of 20 MB, as for the `JsonNull` of a Prisma client.
    if (declared.some((field) => field.type.flags & TypeFlags.Never)) return 'never'
    const fields = await this.program.declarations.filterPublic(declared)
    if (fields.length === 0 && indexInfos.length === 0) {
      // For example a `Promise`: no page can send what it is.
      if (properties.length > 0) return 'never'
      if (await this.isEmptyObject(type)) return 'nonNullish'
      return this.found.giveUp(type, at, 'can only be checked by TypeScript')
    }
    const entry: Entry = { kind: 'object', fields: await this.addFields(fields, at) }
    if (indexInfos.length === 0) return entry
    const indexes = indexInfos.map(async ({ keyType, valueType }) => ({
      key: await this.found.addKey(keyType, at),
      value: await this.found.add(valueType, inside(at, '[]')),
    }))
    return { ...entry, indexes: await Promise.all(indexes) }
  }

  /** Whether anything but `null` and `undefined` is of the type, as for `{}`. Not so for `new () => User`. */
  private async isEmptyObject(type: Type): Promise<boolean> {
    const { checker } = this.program
    const empty = await checker.getNonNullableType(await checker.getUnknownType())
    return checker.isTypeAssignableTo(empty, type)
  }

  private async readTemplate(template: TemplateLiteralType, at: At): Promise<Entry | Ref> {
    const placeholders: string[] = []
    for (const type of await template.getTypes()) {
      const constraint = await getConstraint(type, this.program)
      const placeholder = typeof constraint !== 'string' && getPlaceholder(constraint)
      // `${Uppercase<string>}`
      if (!placeholder) return this.found.giveUp(template, at, TEXT_PATTERN)
      placeholders.push(placeholder)
    }
    return { kind: 'template', texts: [...template.texts], placeholders }
  }

  /** What a package declares at `[TELEFUNC_SHIELDS]`: the types of what a page sends to the value */
  private async readMarker(marker: Symbol, at: At): Promise<Record<string, Ref>> {
    const { checker } = this.program
    const shields = await checker.getPropertiesOfType(await checker.getTypeOfSymbol(marker))
    return this.addFields(await this.getFields(shields), { ...at, position: 'message' })
  }

  private async getFields(symbols: readonly Symbol[]): Promise<Field[]> {
    if (symbols.length === 0) return []
    const types = await this.program.checker.getTypeOfSymbol(symbols)
    return symbols.map((symbol, i) => ({ symbol, type: getAt(types, i) }))
  }

  private async addFields(fields: readonly Field[], at: At): Promise<Record<string, Ref>> {
    const refs = fields.map(async ({ symbol: { name }, type }): Promise<[string, Ref]> => {
      return [name, await this.found.add(type, inside(at, name))]
    })
    return Object.fromEntries(await Promise.all(refs))
  }

  /** The type of the items is the `T` of the `Iterator<T>` that `entries()` or `values()` returns. A type that extends
   *  `Map` can have other type arguments than `Map` itself. */
  private async readCollection(type: Type, kind: 'map' | 'set', at: At): Promise<Entry | Ref> {
    const { checker } = this.program
    const method = await checker.getPropertyOfType(type, ITERATORS[kind])
    assert(method)
    const methodType = await checker.getTypeOfSymbol(method)
    const [signature, ...others] = await checker.getSignaturesOfType(methodType, SignatureKind.Call)
    assert(signature)
    if (others.length > 0) return this.found.giveUp(type, at, 'can only be checked by TypeScript')
    const iterator = await signature.getReturnType()
    assert(iterator.isTypeReference())
    const [item] = await checker.getTypeArguments(iterator)
    assert(item)
    return { kind, item: await this.found.add(item, inside(at, '[]')) }
  }
}

function getPlaceholder({ flags }: Type): string | undefined {
  if (flags & (TypeFlags.String | TypeFlags.Any)) return 'string'
  if (flags & TypeFlags.NumberLike) return 'number'
  if (flags & TypeFlags.BigIntLike) return 'bigint'
  return undefined
}
