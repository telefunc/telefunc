export { NamedTypes }

import { SymbolFlags, TypeFlags, type Symbol, type Type } from 'typescript/sync'
import { assert } from '../../../../../utils/assert.js'
import type { Program, Questions } from './Program.js'

type NamedType = { name: string; type: Type; required: string[] }

/** The types that the server knows by name: `Date`, `File`, ..., and those of packages */
class NamedTypes {
  /** The name of the `[TELEFUNC_SHIELDS]` key */
  readonly markerName: string
  private readonly named: NamedType[]

  constructor(private readonly program: Program) {
    const { checker } = program
    const symbols = checker.getPropertiesOfType(program.getHelperType('NamedTypes'))
    const types = checker.getTypeOfSymbol(symbols)
    this.named = types.map((type, i) => this.describe(type, symbols[i])).filter((named) => named !== undefined)
    const [marker] = checker.getPropertiesOfType(program.getHelperType('ShieldsMarker'))
    assert(marker)
    this.markerName = marker.escapedName
  }

  /** The most specific one: a `File` is also a `Blob`. */
  *find(type: Type, properties: readonly Symbol[]): Questions<string | undefined> {
    const { checker } = this.program
    const names = new Set<string>(properties.map((property) => property.escapedName))
    let found: NamedType | undefined
    for (const named of this.named) {
      // Spares most questions
      if (!named.required.every((name) => names.has(name))) continue
      if (!(yield* checker.isTypeAssignableTo.gen(type, named.type))) continue
      if (!found || (yield* checker.isTypeAssignableTo.gen(named.type, found.type))) found = named
    }
    return found?.name
  }

  private describe(type: Type, symbol: Symbol | undefined): NamedType | undefined {
    // The user's program doesn't know it, for example `File` without the DOM types
    if (!symbol || type.flags & TypeFlags.Any) return undefined
    const properties = this.program.checker.getPropertiesOfType(type)
    const required = properties.filter(({ flags }) => !(flags & SymbolFlags.Optional))
    return { name: symbol.name, type, required: required.map(({ escapedName }) => escapedName) }
  }
}
