export { valueCatalog }
export { assertTelefunctions, configureTelefunctions }
export type { Telefunctions, TelefunctionsOption }

import { assertUsage } from '../../../utils/assert.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { isCallable } from '../../../utils/isCallable.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'
import type { Catalog } from './catalog.js'
import type { Client } from '../../../client/createClient.js'
import { bindLocalTelefunctions } from '../../../shared/localTelefunctions.js'
import { isObject } from '../../../utils/isObject.js'
import { getRawContext, restoreContext } from '../context/context.js'

type Telefunctions<T = Record<string, unknown>> = {
  [K in keyof T]: (...args: any[]) => PromiseLike<unknown> | AsyncGenerator<unknown, any, any>
}

type TelefunctionsOption<T extends Telefunctions<T> = Telefunctions> = {
  /** Telefunctions to serve without `.telefunc.js` files: the client calls them with `createClient()`, see https://telefunc.com/nestjs */
  telefunctions?: T
  /** A client that can call these telefunctions directly on the server. */
  client?: Client<NoInfer<T>>
}

const globalObject = getGlobalObject('valueCatalog.ts', {
  checked: new WeakSet<object>(),
})

function configureTelefunctions<T extends Telefunctions<T>>({ telefunctions, client }: TelefunctionsOption<T>): void {
  if (telefunctions !== undefined) assertTelefunctions(telefunctions)
  if (client === undefined) return
  assertUsage(telefunctions !== undefined, '`new Telefunc({ client })` requires `telefunctions` to be provided.')
  assertUsage(isObject(client), '`new Telefunc({ client })`: `client` must be created with `createClient()`.')
  bindLocalTelefunctions(client, telefunctions, () => {
    const context = getRawContext()
    return context ? (fn) => restoreContext(context, fn) : (fn) => fn()
  })
}

/** The telefunctions passed to `serve({ telefunctions })`, which `createClient()` calls with the file key `''`. */
function valueCatalog(telefunctions: Telefunctions): Catalog {
  return {
    source: '`telefunctions`',
    load: async (fileKey) => (fileKey === '' ? telefunctions : null),
    keys: () => [''],
  }
}

function assertTelefunctions(telefunctions: unknown): asserts telefunctions is Telefunctions {
  if (isPlainObject(telefunctions) && globalObject.checked.has(telefunctions)) return
  assertUsage(isPlainObject(telefunctions), '`telefunctions` should be a plain object of functions.')
  for (const [name, telefunction] of Object.entries(telefunctions)) {
    assertUsage(isCallable(telefunction), `\`telefunctions.${name}\` should be a function.`)
    assertUsage(!name.includes(':'), `The telefunction name \`${name}\` shouldn't contain \`:\`.`)
    assertUsage(
      name !== 'then',
      'The telefunction name `then` is reserved: `createClient()` would be awaited as a promise.',
    )
  }
  globalObject.checked.add(telefunctions)
}
