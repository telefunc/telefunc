export { assertTelefunctions, bindTelefunctions }
export type { Telefunctions }

import { assertUsage } from '../../../utils/assert.js'
import { isCallable } from '../../../utils/isCallable.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'
import { getClientState } from '../../../client/createClient.js'
import { callDirect } from './callDirect.js'

/** The telefunctions passed to `serve()`, by name: a call that names no `.telefunc.js` file runs one of them. */
type Telefunctions<T = Record<string, unknown>> = {
  [K in keyof T]: (...args: any[]) => PromiseLike<unknown> | AsyncGenerator<unknown, any, any>
}

/** Checks `telefunctions`, and has `client`'s calls run them in this process. */
function bindTelefunctions({ telefunctions, client }: { telefunctions?: Telefunctions; client?: object }): void {
  assertTelefunctions(telefunctions)
  if (client === undefined) return
  assertUsage(telefunctions !== undefined, '`new Telefunc({ client })` needs the `telefunctions` its calls run.')
  const state = getClientState(client)
  assertUsage(state, '`new Telefunc({ client })`: `client` should be created by `createClient()`.')
  const url = state.telefuncUrl
  assertUsage(
    url.startsWith('/') && !url.startsWith('//'),
    `\`new Telefunc({ client })\` runs the client's calls in this process, so its \`url\` should be a pathname such as \`/_telefunc\`, while ${JSON.stringify(url)} may name another server.`,
  )
  state.invoke = (call) => callDirect(telefunctions, call)
}

function assertTelefunctions(telefunctions: unknown): asserts telefunctions is Telefunctions | undefined {
  if (telefunctions === undefined) return
  assertUsage(isPlainObject(telefunctions), '`telefunctions` should be a plain object of functions.')
  for (const [name, telefunction] of Object.entries(telefunctions)) {
    assertUsage(isCallable(telefunction), `\`telefunctions.${name}\` should be a function.`)
    assertUsage(
      name !== 'then',
      'The telefunction name `then` is reserved: a `createClient()` client would be awaited as a promise.',
    )
  }
}
