export { TypeQueue, inside }
export type { At, FoundType, Position, Problem, Task }

import { TypeFlags, type Type } from 'typescript/sync'
import { assert } from '../../../../../utils/assert.js'
import { getAt } from '../../../../../utils/getAt.js'
import type { Entry, Ref } from '../../../../server/shield/types/TypeTable.js'
import type { Program, Questions } from './Program.js'

/** What the server does with a value of a type. It checks what a page sends. In what a `shield()` checks (`sent`) and
 *  in what a telefunction returns (`returned`), it only looks for functions and channels: a page sends more for them. */
type Position = 'checked' | 'sent' | 'returned'

/** A type as it was found: a `Ref` is another type that it's the same as. */
type FoundType = { read: Entry | Ref; position: Position }

/** A type that the server can't check. `anything`: the telefunction itself is typed as `any`. */
type Problem = { path: string[]; reason: 'anything' | 'unresolved' | 'endless' }

/** Where a type was found: `path` starts with the telefunction's name and goes on as refusals have it, `0`, `tags`. */
type At = { path: string[]; position: Position }

/** A type that's left to read, and its place among the types found */
type Task = At & { type: Type; place: number }

/** A type can contain larger and larger instances of itself, without an end. The input types of a Prisma client of 300
 *  models have 44,000 types, and each is found within a few levels. */
const ENDLESS = { levels: 200, types: 200_000 }

/** The types that were found, each once, and those of them that are left to read */
class TypeQueue {
  readonly types: FoundType[] = []
  readonly problems: Problem[] = []
  private readonly places = new Map<string, number>()
  private tasks: Task[] = []

  constructor(private readonly program: Program) {}

  /** `type` is read later, unless its name says it all. */
  add(type: Type, at: At): Ref {
    if (type.isErrorType()) return this.giveUp(at, 'unresolved')
    const scalar = getScalar(type)
    if (scalar !== undefined) return scalar
    const id = `${at.position} ${type.id}`
    const known = this.places.get(id)
    if (known !== undefined) return known
    if (at.path.length > ENDLESS.levels || this.types.length > ENDLESS.types) return this.giveUp(at, 'endless')
    const place = this.addPlace({ read: 'any', position: at.position })
    this.places.set(id, place)
    this.tasks.push({ ...at, type, place })
    return place
  }

  /** Object keys are strings. */
  addKey(type: Type, at: At): Ref {
    if (type.flags & TypeFlags.Number) return 'numericString'
    return this.add(type, { ...at, position: 'checked' })
  }

  addRead(read: Entry, position: Position): Ref {
    return this.addPlace({ read, position })
  }

  addUnion(refs: Ref[], position: Position): Ref {
    const members = [...new Set(refs)]
    if (members.length === 1) return getAt(members, 0)
    return this.addRead(['union', ...members], position)
  }

  /** Reads all types that are left, and those that they lead to. TypeScript is asked about all of a level together. */
  readAll(read: (task: Task) => Questions<Entry | Ref>): void {
    while (this.tasks.length > 0) {
      const { tasks } = this
      this.tasks = []
      const reads = this.program.askAll(tasks.map(read))
      for (const [i, { place, position }] of tasks.entries()) this.types[place] = { read: getAt(reads, i), position }
    }
  }

  private addPlace(found: FoundType): number {
    return this.types.push(found) - 1
  }

  private giveUp({ path, position }: At, reason: Problem['reason']): Ref {
    this.problems.push({ path, reason })
    if (position === 'checked') return 'never'
    return 'any'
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
  // With `Lowercase<string>`, whose letters aren't checked
  if (flags & (TypeFlags.String | TypeFlags.StringMapping)) return 'string'
  if (flags & (TypeFlags.Number | TypeFlags.Enum)) return 'number'
  if (flags & TypeFlags.BigInt) return 'bigint'
  // A symbol can't be sent
  if (flags & (TypeFlags.Never | TypeFlags.ESSymbolLike)) return 'never'
  return undefined
}
