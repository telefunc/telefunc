export { NamedTypes }

import { SymbolFlags, TypeFlags, type Checker, type Symbol, type Type } from 'typescript/async'
import { assert } from '../../../../../utils/assert.js'

type NamedType = { name: string; type: Type; required: string[] }

/** The types that the server knows by name: `Date`, `File`, ..., and those of packages */
class NamedTypes {
  private constructor(
    private readonly checker: Checker,
    private readonly named: readonly NamedType[],
    /** The name of the `[TELEFUNC_SHIELDS]` key */
    readonly markerName: string,
    /** The type of `shield()` */
    readonly shield: Type,
  ) {}

  /** `helperTypes` is the path of `helperTypes.ts`. */
  static async load(checker: Checker, helperTypes: string): Promise<NamedTypes> {
    const module = await checker.getSymbolOfSourceFile(helperTypes)
    assert(module)
    const exports = await checker.getExportsOfModule(module)
    const getType = async (name: string): Promise<Type> => {
      const exported = exports.find((exported) => exported.name === name)
      assert(exported)
      return checker.getDeclaredTypeOfSymbol(exported)
    }
    const [named, marker, shield] = await Promise.all(['NamedTypes', 'ShieldsMarker', 'Shield'].map(getType))
    assert(named && marker && shield)
    const [symbols, [key]] = await Promise.all([
      checker.getPropertiesOfType(named),
      checker.getPropertiesOfType(marker),
    ])
    assert(key)
    const described = await Promise.all(symbols.map((symbol) => describe(symbol, checker)))
    const known = described.filter((named) => named !== undefined)
    return new NamedTypes(checker, known, key.escapedName, shield)
  }

  /** The most specific one: a `File` is also a `Blob`. */
  async find(type: Type, properties: readonly Symbol[]): Promise<string | undefined> {
    const names = new Set<string>(properties.map((property) => property.escapedName))
    let found: NamedType | undefined
    for (const named of this.named) {
      // Spares most questions
      if (!named.required.every((name) => names.has(name))) continue
      if (!(await this.checker.isTypeAssignableTo(type, named.type))) continue
      if (!found || (await this.checker.isTypeAssignableTo(named.type, found.type))) found = named
    }
    return found?.name
  }
}

async function describe(symbol: Symbol, checker: Checker): Promise<NamedType | undefined> {
  const type = await checker.getTypeOfSymbol(symbol)
  // The user's program doesn't know it, for example `File` without the DOM types
  if (type.flags & TypeFlags.Any) return undefined
  const properties = await checker.getPropertiesOfType(type)
  const required = properties.filter(({ flags }) => !(flags & SymbolFlags.Optional))
  return { name: symbol.name, type, required: required.map(({ escapedName }) => escapedName) }
}
