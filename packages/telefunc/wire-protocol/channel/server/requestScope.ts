export { inRequestScope, setRequestScope }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'

/** Runs `fn` as code of the call `request` made runs. */
type RequestScope = <T>(request: Request, fn: () => T) => T

const globalObject = getGlobalObject<{ scope: RequestScope | null }>('requestScope.ts', { scope: null })

/** Runs `fn` as code of the call `request` made runs, in the scope the host
 *  gave that call: on Cloudflare, its session Durable Object. Elsewhere,
 *  and without `request`, it runs `fn`. */
function inRequestScope<T>(request: Request | undefined, fn: () => T): T {
  const { scope } = globalObject
  if (scope === null || request === undefined) return fn()
  return scope(request, fn)
}

/** The host's scope of a call's code: Cloudflare's adapter installs it. */
function setRequestScope(scope: RequestScope): void {
  globalObject.scope = scope
}
