export { valueCatalog }
export { assertTelefunctions }
export type { Telefunctions, TelefunctionsOption }

import { assertUsage } from '../../../utils/assert.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { isCallable } from '../../../utils/isCallable.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'
import type { Catalog } from './catalog.js'

type Telefunctions = Record<string, (...args: any[]) => PromiseLike<unknown> | AsyncGenerator<unknown>>

type TelefunctionsOption = {
  /** Telefunctions to serve without `.telefunc.js` files: the client calls them with `createClient()`, see https://telefunc.com/nestjs */
  telefunctions?: Telefunctions
}

const globalObject = getGlobalObject('valueCatalog.ts', {
  checked: new WeakSet<object>(),
})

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
