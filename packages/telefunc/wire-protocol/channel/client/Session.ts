export { Session, getCallSession, canonicalHeaders }
export type { ClientSessions }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { GcRegistry, getGcRegistry } from '../../../utils/GcRegistry.js'
import { randomUuid } from '../../../utils/randomUuid.js'
import { setUrlParams } from '../../../utils/setUrlParams.js'
import { WIRE_VERSION } from '../../constants.js'
import { REQUEST_KIND, getMarkedRequestUrl, type RequestKind } from '../../wire/requestKind.js'
import { MacrotaskYield, macrotaskYield } from '../../flowControl/macrotaskYield.js'
import type { CallWant } from '../../wire/payloads.js'
import type { ClientConnection, MuxChannel } from './ClientConnection.js'

type ClientSessions = WeakMap<typeof globalThis.fetch, Map<string, Session>>
/** Whose session: the page's stubs', a `createClient()` client's on the page, or one off-page call's own. */
type SessionKind = 'page' | 'client' | 'call'

class Session {
  readonly token = typeof globalThis.crypto?.getRandomValues === 'function' ? randomUuid() : undefined
  home: string | null = null
  readonly wanting = new Set<MuxChannel>()
  readonly connections = new Map<string, ClientConnection>()
  readonly url: string
  /** An off-page call's session ends with its last channel. */
  readonly endsWhenIdle: boolean
  private readonly evict?: () => void
  private registry?: GcRegistry
  private scheduler?: MacrotaskYield
  private calls = 0

  constructor({ url, kind, evict }: { url: string; kind: SessionKind; evict?: () => void }) {
    this.url = url
    this.endsWhenIdle = kind === 'call'
    this.evict = evict
  }

  get gcRegistry(): GcRegistry {
    return (this.registry ??= this.endsWhenIdle ? new GcRegistry() : getGcRegistry())
  }

  get yieldScheduler(): MacrotaskYield {
    if (!this.endsWhenIdle) return macrotaskYield
    return (this.scheduler ??= new MacrotaskYield())
  }

  /** The URL of a request of `kind` to this session's server. */
  requestUrl(kind: RequestKind): string {
    const params: Record<string, string> = {}
    if (this.token) params.session = this.token
    if (this.home !== null) params.home = this.home
    if (kind === REQUEST_KIND.SSE || kind === REQUEST_KIND.WS) params.wire = String(WIRE_VERSION)
    const url = setUrlParams(this.url, params)
    return getMarkedRequestUrl(url, kind)
  }

  /** The wants of this session's broadcasts that the server hasn't confirmed: a call carries them, so its server applies
   *  them before the telefunction runs. Undefined where there are none. */
  unconfirmedWants(): CallWant[] | undefined {
    if (this.wanting.size === 0) return undefined
    const wants: CallWant[] = []
    for (const channel of this.wanting) {
      const want = channel.isClosed ? null : channel._attach.unconfirmedWant
      if (want !== null) wants.push({ channel: channel.id, ...want })
    }
    // A broadcast closing before its want was confirmed stays here until it sends nothing more.
    return wants.length === 0 ? undefined : wants
  }

  startCall(): void {
    this.calls++
  }

  finishCall(): void {
    this.calls--
    this.evictIfIdle()
  }

  evictIfIdle(): void {
    if (this.calls !== 0 || this.connections.size !== 0) return
    this.scheduler?.dispose()
    this.evict?.()
  }
}

/** The session of a call to `url`: off the page, the call's own; on it, the page's stubs share one per URL, and a
 *  `createClient()` client one per fetch, URL, connection key and headers. */
function getCallSession(route: {
  url: string
  fetch: typeof globalThis.fetch
  headers?: Record<string, string>
  connectionKey?: string
  /** A `createClient()` client's sessions. */
  sessions?: ClientSessions
  onPage: boolean
}): Session {
  const { url } = route
  if (!route.onPage) return new Session({ url, kind: 'call' })
  if (!route.sessions) return getPageSession(url)
  const key = JSON.stringify([url, route.connectionKey, canonicalHeaders(route.headers)])
  let sessions = route.sessions.get(route.fetch)
  if (!sessions) route.sessions.set(route.fetch, (sessions = new Map()))
  const existing = sessions.get(key)
  if (existing) return existing
  const session = new Session({ url, kind: 'client', evict: () => sessions.delete(key) })
  sessions.set(key, session)
  return session
}

function getPageSession(url: string): Session {
  const { sessions } = getGlobalObject('channel/client/Session.ts', () => ({ sessions: new Map<string, Session>() }))
  let session = sessions.get(url)
  if (!session) {
    session = new Session({ url, kind: 'page' })
    sessions.set(url, session)
  }
  return session
}

function canonicalHeaders(headers: Record<string, string> | undefined): string {
  return headers ? JSON.stringify(Array.from(new Headers(headers))) : ''
}
