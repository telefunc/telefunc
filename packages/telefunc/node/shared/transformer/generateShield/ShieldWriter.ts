export { ShieldWriter }
export { isTuple, js, separate }
export type { Code, ShieldTypes }

import { ts } from 'ts-morph'
import { assert } from '../../../../utils/assert.js'
import { unique } from '../../../../utils/unique.js'
import { getMember } from './getMember.js'

const { TypeFlags } = ts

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
type Elements = { first: Code[]; rest: Code | null; last: Code[] }
type Validator = { type: ts.Type; code: Code; uses: number; variable: string | null }
/** JavaScript code: a `Validator` stands for its code, or for its variable. */
type Code = string | Validator | Code[]

/** Writes the JavaScript code of validators that check values against TypeScript types.
 *
 *  A type can contain itself, and types can refer to each other over thousands of levels. Thus the code written for a
 *  type only refers to the validators of the types inside it: `finish()` replaces each with its code or a variable. */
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
  finish(statements: Code[]): string[] {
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

  private resolve(code: Code, depth: number): string {
    if (typeof code === 'string') return code
    if (Array.isArray(code)) return code.map((part) => this.resolve(part, depth)).join('')
    if (code.variable !== null) return code.variable
    if (isInline(code) && depth < MAX_DEPTH) return this.resolve(code.code, depth + 1)
    code.variable = `${this.variablePrefix}${this.variables.length}`
    this.variables.push(code)
    return code.variable
  }

  /** The shield of the arguments of a function, given as its `__telefunc_Type`. */
  writeParameters(callable: ts.Type): Code {
    const parameters = getMember(callable, 'parameters', this.checker)
    const lists = this.writeLists(getMember(parameters, 'type', this.checker))
    const [list] = lists
    if (lists.length === 1 && list?.rest === null) return js`[${separate(list.first)}]`
    return writeOr(lists.map(writeTuple))
  }

  /** Several for a union, as in `...args: [string] | [number, number]`. */
  private writeLists(type: ts.Type): Elements[] {
    if (type.isUnion()) return type.types.flatMap((member) => this.writeLists(member))
    if (isTuple(type, this.checker)) return [this.writeElements(type)]
    return [{ first: [], rest: this.write(this.getElement(type)), last: [] }]
  }

  write(type: ts.Type): Code {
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

  private writeNullable(type: ts.UnionType): Code {
    const nonNullable = this.checker.getNonNullableType(type)
    if (nonNullable === type) return this.refer(type)
    let code = this.write(nonNullable)
    if (type.types.some((member) => member.flags & TypeFlags.Null)) code = call('nullable', code)
    if (type.types.some((member) => member.flags & (TypeFlags.Undefined | TypeFlags.Void))) {
      code = call('optional', code)
    }
    return code
  }

  /** Type parameters are already replaced: what's left is, for example, `NoInfer<User>`. */
  private writeConstraint(type: ts.Type): Code {
    const constraint = this.checker.getBaseConstraintOfType(type)
    if (!constraint) return '__telefunc_t.any'
    return this.write(constraint)
  }

  private refer(type: ts.Type): Validator {
    let validator = this.byType.get(type)
    if (!validator) {
      validator = { type, code: '__telefunc_t.any', uses: 0, variable: null }
      this.byType.set(type, validator)
      this.validators.push(validator)
    }
    validator.uses++
    return validator
  }

  private writeStructure(type: ts.Type): Code {
    if (type.isUnion()) return this.writeUnion(type.types)
    if (isTuple(type, this.checker)) return writeOr(this.writeLists(type).map(writeTuple))
    const name = this.findName(type)
    if (name === 'array') return call('array', this.write(this.getElement(type)))
    if (name === 'map' || name === 'set') return this.writeEntries(type, name)
    if (name) return `__telefunc_t.${name}`
    if (type.isIntersection()) return this.writeIntersection(type)
    return this.writeObject(type)
  }

  private writeUnion(types: ts.Type[]): Code {
    return writeOr(unique(types).map((type) => this.write(type)))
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

  private writeElements(tuple: ts.TupleTypeReference): Elements {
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
  private writeEntries(collection: ts.Type, name: 'map' | 'set'): Code {
    const forEach = this.checker.getPropertyOfType(collection, 'forEach')
    assert(forEach)
    const [callback] = this.getParameterTypes(this.checker.getTypeOfSymbol(forEach))
    assert(callback)
    const [value, key] = this.getParameterTypes(callback)
    assert(value && key)
    if (name === 'set') return call('set', this.write(value))
    return call('map', this.write(key), this.write(value))
  }

  private getParameterTypes(type: ts.Type): ts.Type[] {
    const signatures = this.checker.getSignaturesOfType(type, ts.SignatureKind.Call)
    const parameters = signatures.at(-1)?.getParameters() ?? []
    return parameters.map((parameter) => this.checker.getTypeOfSymbol(parameter))
  }

  private writeIntersection(type: ts.IntersectionType): Code {
    const constraint = this.checker.getBaseConstraintOfType(type)
    if (constraint !== type) return this.writeConstraint(type)
    // `string & { __brand: 'UserId' }` is a string
    const primitive = type.types.find((member) => !(member.flags & (TypeFlags.Object | TypeFlags.NonPrimitive)))
    if (primitive) return this.write(primitive)
    return this.writeObject(type)
  }

  private writeObject(type: ts.Type): Code {
    const fields = this.checker
      .getPropertiesOfType(type)
      .filter(isPublicField)
      .map((property) => js`${writeKey(property.name)}: ${this.write(this.checker.getTypeOfSymbol(property))}`)
    const object = js`{ ${separate(fields)} }`
    const indexTypes = this.checker.getIndexInfosOfType(type).map((index) => index.type)
    if (indexTypes.length === 0 && fields.length > 0) return object
    if (indexTypes.length === 0) return '__telefunc_t.nonNullish'
    const others = this.writeUnion(indexTypes)
    if (fields.length === 0) return call('object', others)
    return call('openObject', object, others)
  }
}

function isInline({ code, uses }: Validator): boolean {
  if (uses === 1) return true
  return typeof code === 'string' && code.length <= MAX_REPEATED_LENGTH
}

/** Tags a template that contains code: a plain template can't contain a `Validator`. */
function js(texts: TemplateStringsArray, ...codes: Code[]): Code {
  return join(texts.flatMap((text, i) => [text, codes[i] ?? '']))
}

function separate(codes: Code[]): Code {
  return join(codes.flatMap((code) => [', ', code]).slice(1))
}

/** A string, unless a part refers to a validator. */
function join(parts: Code[]): Code {
  if (parts.every((part) => typeof part === 'string')) return parts.join('')
  return parts
}

function call(name: string, ...args: Code[]): Code {
  return js`__telefunc_t.${name}(${separate(args)})`
}

function writeOr(validators: Code[]): Code {
  const different = unique(validators)
  const list = separate(different)
  if (different.length === 1) return list
  return call('or', list)
}

function writeTuple({ first, rest, last }: Elements): Code {
  if (rest === null) return call('tuple', ...first)
  return call('openTuple', js`[${separate(first)}]`, rest, js`[${separate(last)}]`)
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
  const name = escapedName.toString()
  if (name.startsWith('__@') || name.startsWith('__#')) return false
  return !declarations.some(
    (declaration) => ts.getCombinedModifierFlags(declaration) & ts.ModifierFlags.NonPublicAccessibilityModifier,
  )
}

function writeKey(name: string): string {
  // `{ __proto__: value }` sets the prototype
  if (name === '__proto__') return '["__proto__"]'
  return JSON.stringify(name)
}
