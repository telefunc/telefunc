export { Generics, enter }
export type { Way }

import type { Type } from 'typescript/sync'
import type { Program, Questions } from './Program.js'

/** From a telefunc file to a type inside it: the steps to take in the file's `Inside`, see helperTypes.ts */
type Way = { root: Type } | { from: Way; step: Step }
type Step = { key: string } | { member: Type } | 'item' | 'args' | 'answer' | 'result'

function enter(from: Way, ...steps: Step[]): Way {
  let way = from
  for (const step of steps) way = { from: way, step }
  return way
}

/** Finds a type again, with its type parameters replaced by their constraints: only TypeScript's own inference does
 *  that. */
class Generics {
  /** The `Inside` at the end of each way that was followed: the parts of a type start with the same steps. */
  private readonly followed = new Map<Way, Type | undefined>()

  constructor(private readonly program: Program) {}

  *getType(way: Way): Questions<Type | undefined> {
    const inside = yield* this.follow(way)
    return yield* this.getMember(inside, 'type')
  }

  private *follow(way: Way): Questions<Type | undefined> {
    if ('root' in way) return way.root
    if (this.followed.has(way)) return this.followed.get(way)
    const inside = yield* this.takeStep(yield* this.follow(way.from), way.step)
    this.followed.set(way, inside)
    return inside
  }

  private *takeStep(from: Type | undefined, step: Step): Questions<Type | undefined> {
    if (typeof step === 'string') return yield* this.getMember(from, step)
    if ('key' in step) return yield* this.getMember(yield* this.getMember(from, 'keys'), step.key)
    return yield* this.findMember(yield* this.getMember(from, 'members'), step.member)
  }

  private *findMember(members: Type | undefined, wanted: Type): Questions<Type | undefined> {
    if (!members?.isUnionType()) return members
    for (const member of yield* members.getTypes.gen()) {
      const type = yield* this.getMember(member, 'type')
      if (type?.id === wanted.id) return member
    }
    return members
  }

  private *getMember(type: Type | undefined, name: string): Questions<Type | undefined> {
    if (!type) return undefined
    return yield* this.program.checker.getTypeOfPropertyOfType.gen(type, name)
  }
}
