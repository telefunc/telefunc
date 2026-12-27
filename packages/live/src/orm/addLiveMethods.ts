export { addLiveMethods }
export type { Method }

import { assert } from '../util/assert.js'
import { readLive } from '../engine/liveQuery.js'

type Method = (...args: any[]) => any

/** Gives the reads of class `kind` `live`: `read.live()` runs `read[run]()`, and `read.live.first()` runs `read.first()`
 *  for each of `others`. `wrapper` names the function that wraps the app's database. */
function addLiveMethods(kind: object, wrapper: string, others: string[], run?: string): void {
  if ('live' in kind) return
  Object.defineProperty(kind, 'live', {
    get(this: Record<string, Method>) {
      const liveMethod = (name: string) => {
        const method = this[name]
        assert(method)
        return (...args: unknown[]) => readLive(async () => await method.apply(this, args), wrapper)
      }
      const methods = Object.fromEntries(others.map((name) => [name, liveMethod(name)]))
      if (!run) return methods
      return Object.assign(liveMethod(run), methods)
    },
  })
}
