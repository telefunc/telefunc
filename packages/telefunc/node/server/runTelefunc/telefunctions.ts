export { assertTelefunctions }
export type { Telefunctions }

import { assertUsage } from '../../../utils/assert.js'
import { isCallable } from '../../../utils/isCallable.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'

/** The telefunctions passed to `serve()`, by name: a call that names no `.telefunc.js` file runs one of them. */
type Telefunctions = Record<string, (...args: any[]) => PromiseLike<unknown> | AsyncGenerator<unknown, any, any>>

function assertTelefunctions(telefunctions: unknown): asserts telefunctions is Telefunctions {
  assertUsage(isPlainObject(telefunctions), '`telefunctions` should be a plain object of functions.')
  for (const [name, telefunction] of Object.entries(telefunctions)) {
    assertUsage(isCallable(telefunction), `\`telefunctions.${name}\` should be a function.`)
    assertUsage(
      name !== 'then',
      'The telefunction name `then` is reserved: a `createClient()` client would be awaited as a promise.',
    )
  }
}
