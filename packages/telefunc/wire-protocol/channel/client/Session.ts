export { Session, getSession }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { GcRegistry, getGcRegistry } from '../../../utils/GcRegistry.js'
import { isBrowser } from '../../../utils/isBrowser.js'
import { isCloudflareWorkers } from '../../../utils/isCloudflareWorkers.js'
import { isReactNative } from '../../../utils/isReactNative.js'
import { randomUuid } from '../../../utils/randomUuid.js'
import { WIRE_VERSION } from '../../constants.js'
import { REQUEST_KIND, REQUEST_KIND_PARAM, type RequestKind } from '../../wire/requestKind.js'
import type { CallWant } from '../../wire/payloads.js'
import type { ClientConnection, MuxChannel } from './ClientConnection.js'

/** A client's session on a server: its token, named before its first request so that concurrent calls and their
 *  channels reach one session, and its home, once the server named it. A query parameter adds no header for a
 *  cross-origin server to allow. */
class Session {
  readonly token = randomUuid()
  home: string | null = null
  readonly url: string
  /** Its channels with a want the server hasn't confirmed. */
  readonly wanting = new Set<MuxChannel>()
  readonly connections = new Map<string, ClientConnection>()
  /** A call's own session closes its connection with its last channel. */
  readonly idleTimeout: 0 | undefined
  /** As on the server: a Worker can't clean up a request's values in another request. */
  private readonly ownGcRegistry: GcRegistry | null

  constructor({ url, perCall }: { url: string; perCall: boolean }) {
    this.url = url
    this.idleTimeout = perCall ? 0 : undefined
    this.ownGcRegistry = perCall && isCloudflareWorkers() ? new GcRegistry() : null
  }

  /** Where its values are tracked till the app lets them go. */
  get gcRegistry(): GcRegistry {
    // Looked up at the first value, not before: the page's registry listens for `pagehide`, which a channel's
    // transports must hear first.
    return this.ownGcRegistry ?? getGcRegistry()
  }

  /** The URL of a request of `kind` to its server. */
  requestUrl(kind: RequestKind): string {
    let params = `${REQUEST_KIND_PARAM}=${kind}&session=${this.token}`
    if (this.home !== null) params += `&home=${encodeURIComponent(this.home)}`
    if (kind === REQUEST_KIND.SSE || kind === REQUEST_KIND.WS) params += `&wire=${WIRE_VERSION}`
    return withParams(this.url, params)
  }

  /** The wants a call carries, so that its server applies them before the telefunction runs. Undefined where there are
   *  none. */
  unconfirmedWants(): CallWant[] | undefined {
    const wants: CallWant[] = []
    for (const channel of this.wanting) {
      const want = channel.isClosed ? null : channel._attach.unconfirmedWant
      if (want !== null) wants.push({ channel: channel.id, ...want })
    }
    // A broadcast closing before its want was confirmed stays here until it sends nothing more.
    return wants.length === 0 ? undefined : wants
  }
}

const globalObject = getGlobalObject('channel/client/Session.ts', () => ({ sessions: new Map<string, Session>() }))

/** The session of a call to `url`. An app's page shares one per URL: its stubs share one, and each `createClient()`
 *  client its own. A server calls for many users: each call has its own. */
function getSession(url: string, client: { sessions: Map<string, Session> } | null): Session {
  if (!isBrowser() && !isReactNative()) return new Session({ url, perCall: true })
  const { sessions } = client ?? globalObject
  let session = sessions.get(url)
  if (!session) sessions.set(url, (session = new Session({ url, perCall: false })))
  return session
}

/** `url` with `params` in its query, ahead of a fragment, which a request never sends. */
function withParams(url: string, params: string): string {
  const hashAt = url.indexOf('#')
  const beforeHash = hashAt === -1 ? url : url.slice(0, hashAt)
  const hash = hashAt === -1 ? '' : url.slice(hashAt)
  return `${beforeHash}${beforeHash.includes('?') ? '&' : '?'}${params}${hash}`
}
