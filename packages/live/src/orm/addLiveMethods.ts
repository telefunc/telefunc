export { addLiveMethods }
export type { Method }

import { assert } from '../util/assert.js'
import { isReadRunning, startRead } from '../engine/liveQuery.js'
import { processWide } from '../util/processWide.js'

type Method = (...args: any[]) => any

/** The classes whose reads have `live()`, whichever copy of this package gave it to them. */
const kinds = processWide('kindsWithLive', () => new WeakSet<object>())

/** Gives what the methods `names` of the class `kind` return `live()`: `todos.first().live()`. `wrapper` names the
 *  function that wraps the app's database. Returns whether they didn't have it yet. */
function addLiveMethods(kind: object, wrapper: string, names: string[]): boolean {
  if (kinds.has(kind)) return false
  kinds.add(kind)
  const methods = kind as Record<string, Method>
  for (const name of names) {
    const method = methods[name]
    assert(method)
    methods[name] = function (...args) {
      const query = () => method.apply(this, args)
      // One that another read runs (`executeTakeFirst()` runs `execute()`) is part of it.
      if (isReadRunning()) return query()
      return startRead(query, wrapper)
    }
  }
  return true
}
