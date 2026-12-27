export { ShieldWriter }
export { isTuple }
export { MAX_TYPES }
export type { ShieldTypes }

import { ts } from 'ts-morph'
import { assert } from '../../../../utils/assert.js'
import { unique } from '../../../../utils/unique.js'
import { getMember } from './getMember.js'

const { TypeFlags } = ts

/** In the code of a validator, `\uE000<index>\uE000` is a reference to another one: a character that no type contains. */
const MARK = '\uE000'
const REFERENCES = new RegExp(`${MARK}(\\d+)${MARK}`, 'g')
/** A generic type can contain larger and larger instances of itself: beyond this number of types, any value is accepted. */
const MAX_TYPES = 5000
/** Deeper validators go into variables. */
const MAX_DEPTH = 20
/** The validator of a type that's used several times goes into a variable, unless it's this short. */
const MAX_REPEATED_LENGTH = 80

type ShieldTypes = {
  /** The types that have a validator, by the name of the validator in `shield.type` */
  named: NamedType[]
  /** The name of the `[TELEFUNC_SHIELDS]` key */
  markerName: ts.__String
}
type NamedType = { name: string; type: ts.Type }
/** The validators of a tuple's elements: `rest` checks each of those between `first` and `last`. */
type Elements = { first: string[]; rest: string | null; last: string[] }
type Validator = { type: ts.Type; index: number; code: string; uses: number; variable: string | null }

/** Writes the JavaScript code of validators that check values against TypeScript types.
 *
 *  A type can contain itself, and types can refer to each other over thousands of levels. Thus the code written for a
 *  type only has references to the types inside it: `finish()` replaces them with their code, or with a variable. */
class ShieldWriter {
  isIncomplete = false

  private readonly validators: Validator[] = []
  private readonly byType = new Map<ts.Type, Validator>()
  private readonly variables: Validator[] = []

  constructor(
    readonly checker: ts.TypeChecker,
    readonly shieldTypes: ShieldTypes,
    private readonly variablePrefix: string,
  ) {}

  /** The statements, after the declarations of the variables that they use. */
  finish(statements: string[]): string[] {
    // These loops also go over what they add to `validators` and `variables`
    for (const [index, validator] of this.validators.entries()) {
      if (index === MAX_TYPES) {
        this.isIncomplete = true
        break
      }
      validator.code = this.writeStructure(validator.type)
    }
    const resolved = statements.map((statement) => this.resolve(statement, 0))
    const declarations: string[] = []
    for (const { variable, code } of this.variables) {
      declarations.push(`const ${variable} = __telefunc_t.lazy(() => (${this.resolve(code, 0)}));`)
    }
    return [...declarations, ...resolved]
  }

  private resolve(code: string, depth: number): string {
    return code.replace(REFERENCES, (_, index) => {
      const validator = this.validators[index]
      assert(validator)
      if (validator.variable !== null) return validator.variable
      if (isInline(validator) && depth < MAX_DEPTH) return this.resolve(validator.code, depth + 1)
      validator.variable = `${this.variablePrefix}${this.variables.length}`
      this.variables.push(validator)
      return validator.variable
    })
  }

  /** The shield of the arguments of a function, given as its `__telefunc_Type`. */
  writeParameters(callable: ts.Type): string {
    const parameters = getMember(callable, 'parameters', this.checker)
    const lists = this.getLists(getMember(parameters, 'type', this.checker))
    const [list] = lists
    if (lists.length === 1 && list && list.rest === null) return `[${list.first.join(', ')}]`
    return writeOr(lists.map(writeTuple))
  }

  /** Several for a union, as in `...args: [string] | [number, number]`. */
  private getLists(type: ts.Type): Elements[] {
    if (type.isUnion()) return type.types.flatMap((member) => this.getLists(member))
    if (isTuple(type, this.checker)) return [this.getElements(type)]
    return [{ first: [], rest: this.write(this.getElement(type)), last: [] }]
  }

  write(type: ts.Type): string {
    const { flags } = type
    if (flags & (TypeFlags.Any | TypeFlags.Unknown)) return '__telefunc_t.any'
    if (flags & TypeFlags.NonPrimitive) return '__telefunc_t.nonPrimitive'
    if (flags & (TypeFlags.Undefined | TypeFlags.Void)) return '__telefunc_t.const(undefined)'
    if (flags & TypeFlags.Null) return '__telefunc_t.const(null)'
    if (type.isStringLiteral()) return `__telefunc_t.const(${JSON.stringify(type.value)})`
    if (type.isNumberLiteral()) return `__telefunc_t.const(${type.value})`
    if (flags & (TypeFlags.BooleanLiteral | TypeFlags.BigIntLiteral)) {
      return `__telefunc_t.const(${this.checker.typeToString(type)})`
    }
    if (flags & TypeFlags.Boolean) return '__telefunc_t.boolean'
    if (type.isUnion()) return this.writeNullable(type)
    if (isTemplateLiteral(type)) return writeTemplate(type)
    if (flags & TypeFlags.StringLike) return '__telefunc_t.string'
    if (flags & TypeFlags.NumberLike) return '__telefunc_t.number'
    if (flags & TypeFlags.BigInt) return '__telefunc_t.bigint'
    if (flags & TypeFlags.Instantiable) return this.writeConstraint(type)
    if (flags & (TypeFlags.Object | TypeFlags.Intersection)) return this.refer(type)
    // `never`, or a symbol, which can't be sent
    return '__telefunc_t.never'
  }

  private writeNullable(type: ts.UnionType): string {
    const nonNullable = this.checker.getNonNullableType(type)
    if (nonNullable === type) return this.refer(type)
    let code = this.write(nonNullable)
    if (type.types.some((member) => member.flags & TypeFlags.Null)) code = `__telefunc_t.nullable(${code})`
    if (type.types.some((member) => member.flags & (TypeFlags.Undefined | TypeFlags.Void))) {
      code = `__telefunc_t.optional(${code})`
    }
    return code
  }

  /** Type parameters are already replaced: what's left is, for example, `NoInfer<User>`. */
  private writeConstraint(type: ts.Type): string {
    const constraint = this.checker.getBaseConstraintOfType(type)
    if (!constraint) return '__telefunc_t.any'
    return this.write(constraint)
  }

  private refer(type: ts.Type): string {
    let validator = this.byType.get(type)
    if (!validator) {
      validator = { type, index: this.validators.length, code: '__telefunc_t.any', uses: 0, variable: null }
      this.byType.set(type, validator)
      this.validators.push(validator)
    }
    validator.uses++
    return `${MARK}${validator.index}${MARK}`
  }

  private writeStructure(type: ts.Type): string {
    if (type.isUnion()) return this.writeUnion(type.types)
    if (isTuple(type, this.checker)) return writeOr(this.getLists(type).map(writeTuple))
    const name = this.findName(type)
    if (name === 'array') return `__telefunc_t.array(${this.write(this.getElement(type))})`
    if (name === 'map' || name === 'set') return this.writeEntries(type, name)
    if (name) return `__telefunc_t.${name}`
    if (type.isIntersection()) return this.writeIntersection(type)
    return this.writeObject(type)
  }

  private writeUnion(types: readonly ts.Type[]): string {
    return writeOr(types.map((type) => this.write(type)))
  }

  /** The most specific one: a `File` is also a `Blob`. */
  private findName(type: ts.Type): string | null {
    let found: NamedType | null = null
    for (const namedType of this.shieldTypes.named) {
      if (!this.checker.isTypeAssignableTo(type, namedType.type)) continue
      if (found === null || this.checker.isTypeAssignableTo(namedType.type, found.type)) found = namedType
    }
    if (found === null) return null
    return found.name
  }

  private getElements(tuple: ts.TupleTypeReference): Elements {
    const types = this.checker.getTypeArguments(tuple)
    const { fixedLength, elementFlags } = tuple.target
    const first = types.slice(0, fixedLength).map((type) => this.write(type))
    if (types.length === fixedLength) return { first, rest: null, last: [] }
    const lastStart = elementFlags.findLastIndex((flag) => flag & ts.ElementFlags.NonRequired) + 1
    const last = types.slice(lastStart).map((type) => this.write(type))
    return { first, rest: this.writeUnion(types.slice(fixedLength, lastStart)), last }
  }

  private getElement(array: ts.Type): ts.Type {
    return this.checker.getIndexTypeOfType(array, ts.IndexKind.Number) ?? this.checker.getAnyType()
  }

  /** What `forEach((value, key) => {})` passes for a `Map`, a `Set`, or a type that extends them. */
  private writeEntries(collection: ts.Type, name: 'map' | 'set'): string {
    const forEach = this.checker.getPropertyOfType(collection, 'forEach')
    assert(forEach)
    const [callback] = this.getParameterTypes(this.checker.getTypeOfSymbol(forEach))
    assert(callback)
    const [value, key] = this.getParameterTypes(callback)
    assert(value && key)
    if (name === 'set') return `__telefunc_t.set(${this.write(value)})`
    return `__telefunc_t.map(${this.write(key)}, ${this.write(value)})`
  }

  private getParameterTypes(type: ts.Type): ts.Type[] {
    const signatures = this.checker.getSignaturesOfType(type, ts.SignatureKind.Call)
    const parameters = signatures.at(-1)?.getParameters() ?? []
    return parameters.map((parameter) => this.checker.getTypeOfSymbol(parameter))
  }

  private writeIntersection(type: ts.IntersectionType): string {
    const constraint = this.checker.getBaseConstraintOfType(type)
    if (constraint !== type) return this.writeConstraint(type)
    // `string & { __brand: 'UserId' }` is a string
    const primitive = type.types.find((member) => !(member.flags & (TypeFlags.Object | TypeFlags.NonPrimitive)))
    if (primitive) return this.write(primitive)
    return this.writeObject(type)
  }

  private writeObject(type: ts.Type): string {
    const fields = this.checker
      .getPropertiesOfType(type)
      .filter(isPublicField)
      .map((property) => `${writeKey(property.name)}: ${this.write(this.checker.getTypeOfSymbol(property))}`)
    const object = `{ ${fields.join(', ')} }`
    const indexTypes = this.checker.getIndexInfosOfType(type).map((index) => index.type)
    if (indexTypes.length === 0 && fields.length > 0) return object
    if (indexTypes.length === 0) return '__telefunc_t.nonNullish'
    const others = this.writeUnion(indexTypes)
    if (fields.length === 0) return `__telefunc_t.object(${others})`
    return `__telefunc_t.openObject(${object}, ${others})`
  }
}

function isInline({ code, uses }: Validator): boolean {
  if (uses === 1) return true
  return code.length <= MAX_REPEATED_LENGTH && !code.includes(MARK)
}

function writeOr(validators: string[]): string {
  const different = unique(validators)
  const list = different.join(', ')
  if (different.length === 1) return list
  return `__telefunc_t.or(${list})`
}

function writeTuple({ first, rest, last }: Elements): string {
  if (rest === null) return `__telefunc_t.tuple(${first.join(', ')})`
  return `__telefunc_t.openTuple([${first.join(', ')}], ${rest}, [${last.join(', ')}])`
}

function isTemplateLiteral(type: ts.Type): type is ts.TemplateLiteralType {
  return (type.flags & TypeFlags.TemplateLiteral) !== 0
}

function writeTemplate({ texts, types }: ts.TemplateLiteralType): string {
  const placeholders = types.map((type) => {
    if (type.flags & TypeFlags.NumberLike) return 'number'
    if (type.flags & TypeFlags.BigIntLike) return 'bigint'
    return 'string'
  })
  // Between two placeholders without a text between them, any string is accepted
  if (texts.slice(1, -1).includes('')) {
    return `__telefunc_t.template(${JSON.stringify([texts[0], texts.at(-1)])}, ["string"])`
  }
  return `__telefunc_t.template(${JSON.stringify(texts)}, ${JSON.stringify(placeholders)})`
}

function isTuple(type: ts.Type, checker: ts.TypeChecker): type is ts.TupleTypeReference {
  return checker.isTupleType(type)
}

function isPublicField({ escapedName, declarations = [] }: ts.Symbol): boolean {
  // The names of symbol keys start with `__@`, and those of `#private` fields with `__#`
  if (/^__[@#]/.test(escapedName.toString())) return false
  return !declarations.some(
    (declaration) => ts.getCombinedModifierFlags(declaration) & ts.ModifierFlags.NonPublicAccessibilityModifier,
  )
}

function writeKey(name: string): string {
  // `{ __proto__: value }` sets the prototype
  if (name === '__proto__') return '["__proto__"]'
  if (/^[a-z_$][\w$]*$/i.test(name)) return name
  return JSON.stringify(name)
}
