export { writeReturnShields, writeArgumentShields }
export type { Telefunction }

import { ts } from 'ts-morph'
import { getOrCreate } from '../../../../utils/getOrCreate.js'
import { getMember } from './getMember.js'
import { isTooLarge } from './isTooLarge.js'
import { COLLECTIONS, isPublicField, isTuple, writeKey, type ShieldWriter } from './ShieldWriter.js'

/** `type` is its `__telefunc_Type`. */
type Telefunction = { localName: string; type: ts.Type }

/** A type inside what telefunctions return, or inside their arguments. */
type Place = {
  /** The `__telefunc_Type` of `type` */
  value: ts.Type
  type: ts.Type
  /** Of a value that passes data later on: a function, or an object whose type has a `[TELEFUNC_SHIELDS]` property */
  shields: string[]
  /** The objects of a union */
  shapes: Place[]
  fields: Map<string, Place>
  /** What a list, a dictionary, a `Map` or a `Set` holds, and the elements of a tuple from its rest element on */
  others: Place[]
  /** The places that have this one inside */
  parents: Place[]
}

/** The shields of what telefunctions return: they check the arguments that the client passes to a returned function. */
function writeReturnShields(telefunctions: Telefunction[], writer: ShieldWriter): string[] {
  const places = new PlaceWriter(
    writer,
    '__telefunc_returned',
    (callable) => `args: ${writer.writeParameters(callable)}`,
  )
  return places.write(telefunctions, 'result', '__applyReturnShields')
}

/** The shields of telefunctions' arguments: they check what a function passed by the client returns. */
function writeArgumentShields(telefunctions: Telefunction[], writer: ShieldWriter): string[] {
  const { checker } = writer
  const places = new PlaceWriter(writer, '__telefunc_passed', (callable) => {
    const result = getMember(callable, 'result', checker)
    return `return: [${writer.write(getMember(result, 'type', checker))}]`
  })
  return places.write(telefunctions, 'parameters', '__applyArgumentShields')
}

/** Writes where values hold functions: the `Place`s of `node/server/shield.ts`.
 *
 *  Types can contain each other. Thus whether one leads to a function is only known once all types are read, and each
 *  place that does gets a variable, which the other places refer to. */
class PlaceWriter {
  private readonly places = new Map<ts.Type, Place>()
  /** The places that have shields, and those that lead to them */
  private readonly holders = new Set<Place>()
  private readonly variables = new Map<Place, string>()

  constructor(
    private readonly writer: ShieldWriter,
    private readonly variablePrefix: string,
    private readonly writeCallable: (callable: ts.Type) => string,
  ) {}

  write(telefunctions: Telefunction[], member: 'result' | 'parameters', applyShields: string): string[] {
    const roots = telefunctions.map(({ localName, type }) => {
      const value = getMember(type, member, this.writer.checker)
      return { localName, place: this.addPlace(value) }
    })
    // This loop also goes over the places that `readPlace()` adds
    for (const place of this.places.values()) this.readPlace(place)
    this.findHolders()
    const statements = roots
      .filter(({ place }) => this.holders.has(place))
      .map(({ localName, place }) => `${applyShields}(${localName}, ${this.getVariable(place)});`)
    return [...this.writeVariables(), ...statements]
  }

  private addPlace(value: ts.Type): Place {
    const type = getMember(value, 'type', this.writer.checker)
    return getOrCreate(this.places, type, () => ({
      value,
      type,
      shields: [],
      shapes: [],
      fields: new Map(),
      others: [],
      parents: [],
    }))
  }

  private addInside(parent: Place, value: ts.Type): Place {
    const place = this.addPlace(value)
    place.parents.push(parent)
    return place
  }

  private readPlace(place: Place): void {
    const { checker } = this.writer
    const shields = this.writeShields(place)
    if (shields) {
      place.shields = shields
      return
    }
    if (isTooLarge(place.type, this.places.size, checker)) {
      this.writer.isIncomplete = true
      return
    }
    if (place.type.isUnion()) {
      const shapes = getMembers(getMember(place.value, 'shapes', checker))
      place.shapes = shapes.map((shape) => this.addInside(place, shape))
      return
    }
    if (place.type.flags & (ts.TypeFlags.Object | ts.TypeFlags.Intersection)) this.readObject(place)
  }

  private readObject(place: Place): void {
    const { checker } = this.writer
    const inside = getMember(place.value, 'inside', checker)
    if (isTuple(inside, checker)) {
      const elements = checker.getTypeArguments(inside).map((element) => this.addInside(place, element))
      const { fixedLength } = inside.target
      place.fields = new Map(elements.slice(0, fixedLength).map((element, i) => [String(i), element]))
      place.others = elements.slice(fixedLength)
      return
    }
    const name = this.writer.findName(place.type)
    if (name !== null) {
      if (!COLLECTIONS.includes(name)) return
      place.others = [this.addInside(place, getMember(place.value, 'entries', checker))]
      return
    }
    for (const property of checker.getPropertiesOfType(inside)) {
      if (!this.isSent(property)) continue
      place.fields.set(property.name, this.addInside(place, checker.getTypeOfSymbol(property)))
    }
    place.others = checker.getIndexInfosOfType(inside).map((index) => this.addInside(place, index.type))
  }

  /** `null` if a value of this type doesn't pass data later on. */
  private writeShields({ value, type }: Place): string[] | null {
    const { checker, shieldTypes } = this.writer
    const [signature, overload] = checker.getSignaturesOfType(type, ts.SignatureKind.Call)
    // TypeScript only infers the parameters of the last overload: checking them would refuse the calls of the others
    if (overload) return []
    if (signature) return [this.writeCallable(value)]
    const marker = checker.getPropertiesOfType(type).find((property) => property.escapedName === shieldTypes.markerName)
    if (!marker) return null
    const shields = checker.getPropertiesOfType(checker.getTypeOfSymbol(marker))
    return shields.map((shield) => `${shield.name}: [${this.writer.write(checker.getTypeOfSymbol(shield))}]`)
  }

  /** The methods of a class aren't sent, because its prototype has them, nor is what JavaScript defines, such as the
   *  `then()` of a promise. */
  private isSent(property: ts.Symbol): boolean {
    if (!isPublicField(property)) return false
    const { declarations = [] } = property
    return declarations.every((declaration) => {
      if (this.writer.program.isSourceFileDefaultLibrary(declaration.getSourceFile())) return false
      return !ts.isClassLike(declaration.parent) || ts.isPropertyDeclaration(declaration)
    })
  }

  private findHolders(): void {
    for (const place of this.places.values()) {
      if (place.shields.length > 0) this.holders.add(place)
    }
    // This loop also goes over the parents that it adds
    for (const holder of this.holders) {
      for (const parent of holder.parents) this.holders.add(parent)
    }
  }

  private getVariable(place: Place): string {
    const [shape, otherShape] = place.shapes
    // For `Row | null`, the variable of `Row`
    if (shape && !otherShape) return this.getVariable(shape)
    return getOrCreate(this.variables, place, () => `${this.variablePrefix}${this.variables.size}`)
  }

  private writeVariables(): string[] {
    const declarations: string[] = []
    // This loop also goes over the variables that `writePlace()` adds
    for (const [place, variable] of this.variables) {
      declarations.push(`const ${variable} = ${this.writePlace(place)};`)
    }
    return declarations
  }

  private writePlace({ shields, shapes, fields, others }: Place): string {
    if (shields.length > 0) return `{ shields: { ${shields.join(', ')} } }`
    if (shapes.length > 0) return `{ shapes: [${this.writeShapes(shapes)}] }`
    const fieldHolders = [...fields].filter(([, field]) => this.holders.has(field))
    const fieldReferences = fieldHolders.map(([name, field]): [string, string] => [name, this.refer(field)])
    const otherReferences = others.filter((other) => this.holders.has(other)).map((other) => this.refer(other))
    return `{ fields: ${writeObject(fieldReferences)}, others: [${otherReferences.join(', ')}] }`
  }

  /** The variable may be declared further down. */
  private refer(place: Place): string {
    return `() => ${this.getVariable(place)}`
  }

  /** `when` has the fields that tell the shapes of a union apart. */
  private writeShapes(shapes: Place[]): string {
    const tested = shapes.map((shape) => ({ shape, tests: this.writeTests(shape) }))
    const written = tested.map(({ shape, tests }) => {
      const when = [...tests].filter(([name, test]) => tested.some((other) => other.tests.get(name) !== test))
      return `{ when: ${writeObject(when)}, place: ${this.refer(shape)} }`
    })
    return written.join(', ')
  }

  /** What each field of a shape has to be, without looking inside the field. */
  private writeTests({ fields }: Place): Map<string, string> {
    const { checker } = this.writer
    const tests = new Map<string, string>()
    for (const [name, { value, type }] of fields) {
      const hasObjects = getMembers(getMember(value, 'shapes', checker)).length > 0
      if (!hasObjects) tests.set(name, this.writer.write(type))
      else if (checker.getNonNullableType(type) === type) tests.set(name, '__telefunc_t.nonNullish')
    }
    return tests
  }
}

function getMembers(type: ts.Type): ts.Type[] {
  if (type.flags & ts.TypeFlags.Never) return []
  if (type.isUnion()) return type.types
  return [type]
}

function writeObject(entries: [name: string, code: string][]): string {
  if (entries.length === 0) return '{}'
  return `{ ${entries.map(([name, code]) => `${writeKey(name)}: ${code}`).join(', ')} }`
}
