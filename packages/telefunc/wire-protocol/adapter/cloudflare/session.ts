export { cloudflareSession, currentCloudflareSession, withCloudflareSession, servesRequest }
export type { CloudflareSession }

import { getRawContext, restoreContext } from '../../../node/server/context/context.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { isObject } from '../../../utils/isObject.js'
import { CHANNEL_MUX, type ChannelMux } from '../../channel/server/ChannelMux.js'
import { setRequestScope } from '../../channel/server/requestScope.js'
import type { CloudflareBroadcastMember } from './CloudflareBroadcastMember.js'

/** What a session DO lends the code it runs: its Broadcast membership and its channels,
 *  both of which end with this incarnation of the DO. */
type CloudflareSession = {
  readonly [SESSION_BRAND]: true
  broadcast: CloudflareBroadcastMember
  mux: ChannelMux
}

/** Marks a session, which a scope's context carries to any copy of telefunc's code. */
const SESSION_BRAND: unique symbol = Symbol.for('telefunc.cloudflare.session.brand')

function cloudflareSession(broadcast: CloudflareBroadcastMember, mux: ChannelMux): CloudflareSession {
  return { [SESSION_BRAND]: true, broadcast, mux }
}

function isCloudflareSession(value: unknown): value is CloudflareSession {
  return isObject(value) && SESSION_BRAND in value
}

const SESSION = Symbol.for('telefunc.cloudflare.session')

const globalObject = getGlobalObject<{
  requests: WeakMap<Request, CloudflareSession>
}>('wire-protocol/adapter/cloudflare/session.ts', {
  /** The session each request reached, so that a page's subscription its call
   *  brings runs in it (`inRequestScope`). */
  requests: new WeakMap<Request, CloudflareSession>(),
})

setRequestScope((request, fn) => {
  const session = globalObject.requests.get(request)
  if (session === undefined) return fn()
  return withCloudflareSession(session, fn)
})

function withCloudflareSession<T>(session: CloudflareSession, fn: () => T): T {
  return restoreContext({ [SESSION]: session, [CHANNEL_MUX]: session.mux }, fn)
}

/** `request` reached `session`. */
function servesRequest(session: CloudflareSession, request: Request): void {
  globalObject.requests.set(request, session)
}

function currentCloudflareSession(): CloudflareSession | undefined {
  const session = getRawContext()?.[SESSION]
  if (!isCloudflareSession(session)) return undefined
  return session
}
