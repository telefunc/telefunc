export { FoundTypes, inside }
export type { At, FoundType, Problem, Reason }

import { TypeFlags, type Symbol, type Type } from 'typescript/async'
import { getAt } from '../../../../../utils/getAt.js'
import type { Entry, Ref } from '../../../../server/shield/types/TypeTable.js'

/** Where a value of a type comes from.
 *  - `argument`: from a page, with its call. The server checks it.
 *  - `message`: what a page sends to a function or a channel. The server checks it. It can't hold functions or channels.
 *  - `schemaArgument`: from a page, with its call. A `shield()` checks it: the server only looks for functions and channels.
 *  - `opening`: a server call may skip a message type that a page must still check.
 *  - `returned`: from a telefunction. The server only looks for functions and channels. */
type Position = 'argument' | 'message' | 'schemaArgument' | 'returned' | 'opening'

/** A type as it was found: a `Ref` is another type that it's the same as. */
type FoundType = { definition: Entry | Ref; position: Position; parameter?: boolean }

/** Why the server can't check a type: `The type of ... depends on a type parameter` */
type Reason =
  | 'depends on a type parameter'
  | "isn't known to TypeScript"
  | 'contains larger and larger types'
  | 'can only be checked by TypeScript'
  | 'is a text pattern that only TypeScript can check (use `string`)'

/** An argument that the server can't check */
type Problem = { path: string[]; type: Type; reason: Reason }

/** Where a type was found: `path` starts with the telefunction's name and goes on as refusals have it, `0`, `tags`. */
type At = {
  path: string[]
  position: Position
  /** Whether the build stops if the server can't check the type. It doesn't for a function that a telefunction returns:
   *  most methods of a library's object are never called by a page. */
  stopsBuild: boolean
}

/** A type can contain larger and larger instances of itself, without an end. The input types of a Prisma client of 300
 *  models have 44,000 types, and each is found within a few levels. */
const ENDLESS = { levels: 200, types: 200_000 }

/** The types that were found, each once */
class FoundTypes {
  readonly types: FoundType[] = []
  problem: Problem | undefined
  /** The files that declare the types */
  readonly files = new Set<string>()
  private readonly places = new Map<string, number>()

  constructor(private readonly read: (type: Type, at: At, found: FoundType) => Promise<Entry | Ref>) {}

  /** Reads `type` and all that it's made of. */
  async add(type: Type, at: At): Promise<Ref> {
    if (type.isErrorType()) return this.giveUp(type, at, "isn't known to TypeScript")
    const scalar = getScalar(type)
    if (scalar !== undefined) return scalar
    const id = `${at.position} ${at.stopsBuild} ${type.id}`
    const known = this.places.get(id)
    // Also one that is still being read: a type can contain itself.
    if (known !== undefined) return known
    if (at.path.length > ENDLESS.levels || this.types.length > ENDLESS.types) {
      return this.giveUp(type, at, 'contains larger and larger types')
    }
    const found: FoundType = { definition: 'any', position: at.position, parameter: type.isTypeParameter() }
    const place = this.addPlace(found)
    this.places.set(id, place)
    found.definition = await this.read(type, at, found)
    return place
  }

  /** Object keys are strings. */
  async addKey(type: Type, at: At): Promise<Ref> {
    if (type.flags & TypeFlags.Number) return 'numericString'
    return this.add(type, { ...at, position: 'message' })
  }

  addEntry(entry: Entry, { position }: At): Ref {
    return this.addPlace({ definition: entry, position })
  }

  addUnion(refs: Ref[], at: At): Ref {
    const members = [...new Set(refs)]
    if (members.length === 1) return getAt(members, 0)
    return this.addEntry({ kind: 'union', members }, at)
  }

  /** An unreadable message type rejects values at runtime when the build can continue. */
  giveUp(type: Type, at: At, reason: Reason): Ref {
    if (at.stopsBuild) this.problem ??= { path: at.path, type, reason }
    if (at.position === 'message') return this.addEntry({ kind: 'unreadable', reason }, at)
    return 'any'
  }

  /** `symbols` are of types and their fields. */
  addFiles(symbols: readonly (Symbol | undefined)[]): void {
    for (const symbol of symbols) for (const { path } of symbol?.declarations ?? []) this.files.add(path)
  }

  private addPlace(found: FoundType): number {
    return this.types.push(found) - 1
  }
}

function inside(at: At, name: string): At {
  return { ...at, path: [...at.path, name] }
}

/** The types that need no question */
function getScalar({ flags }: Type): Ref | undefined {
  if (flags & (TypeFlags.Any | TypeFlags.Unknown)) return 'any'
  if (flags & TypeFlags.NonPrimitive) return 'nonPrimitive'
  if (flags & (TypeFlags.Undefined | TypeFlags.Void)) return 'undefined'
  if (flags & TypeFlags.Null) return 'null'
  if (flags & TypeFlags.Boolean) return 'boolean'
  if (flags & TypeFlags.String) return 'string'
  if (flags & (TypeFlags.Number | TypeFlags.Enum)) return 'number'
  if (flags & TypeFlags.BigInt) return 'bigint'
  // A symbol can't be sent
  if (flags & (TypeFlags.Never | TypeFlags.ESSymbolLike)) return 'never'
  return undefined
}
