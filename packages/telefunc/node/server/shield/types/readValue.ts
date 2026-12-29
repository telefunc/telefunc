export { readValue }
export type { Read }

import type { Type } from './Type.js'
import { REFUSED, Walk, type Issue, type Live, type Undeclared } from './Walk.js'

type Read = { value: unknown; live: Live; issues?: undefined } | { issues: [Issue] }

/** `value` as `type` reads it, with the functions and channels in it, or why it's refused */
function readValue(type: Type, value: unknown, undeclared: Undeclared): Read {
  const walk = new Walk(undeclared)
  try {
    const read = type.read(value, walk)
    if (read === REFUSED) return { issues: [walk.getIssue()] }
    return { value: read, live: walk.live }
  } catch (err) {
    if (!(err instanceof RangeError)) throw err
    // The call stack is full: no value of an app is that deep.
    return { issues: [{ message: 'Nested too deeply', path: [] }] }
  }
}
