export { Session, getSession }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { type GcRegistry, getGcRegistry, getRequestGcRegistry } from '../../../utils/GcRegistry.js'
import { isBrowser } from '../../../utils/isBrowser.js'
import { isReactNative } from '../../../utils/isReactNative.js'
import { randomUuid } from '../../../utils/randomUuid.js'
import { WIRE_VERSION } from '../../constants.js'
import { REQUEST_KIND_PARAM, isChannelRequestKind, type RequestKind } from '../../wire/requestKind.js'
import type { CallWant } from '../../wire/payloads.js'
import type { ClientConnection, DueWant, MuxChannel } from './ClientConnection.js'

/** A client's session on a server: its token, named before its first request so that concurrent calls and their
 *  channels reach one session, and its home, once the server named it. A query parameter adds no header for a
 *  cross-origin server to allow. */
class Session {
  readonly token = randomUuid()
  home: string | null = null
  readonly url: string
  /** Its channels with a want the server hasn't confirmed. */
  readonly wanting = new Set<MuxChannel>()
  /** Its channels whose want changed in this task and isn't declared yet. */
  private wantsDue = new Set<DueWant>()
  readonly connections = new Map<string, ClientConnection>()
  /** A call's own session closes its connection with its last channel. */
  readonly idleTimeout: 0 | undefined
  private readonly perCall: boolean
  private registry: GcRegistry | undefined

  constructor({ url, perCall }: { url: string; perCall: boolean }) {
    this.url = url
    this.perCall = perCall
    this.idleTimeout = perCall ? 0 : undefined
  }

  /** Where its values are tracked till the app lets them go. */
  get gcRegistry(): GcRegistry {
    return (this.registry ??= this.perCall ? getRequestGcRegistry() : getGcRegistry())
  }

  /** A connection's code is still loading. */
  get loading(): boolean {
    return [...this.connections.values()].some((connection) => connection.loading)
  }

  /** Settles once its connections have loaded their code, and rejects where one can't. */
  async connectionsLoaded(): Promise<void> {
    const connections = [...this.connections.values()]
    await Promise.all(connections.map((connection) => connection.loaded))
  }

  /** The URL of a request of `kind` to its server. */
  requestUrl(kind: RequestKind): string {
    const params: Record<string, string> = { [REQUEST_KIND_PARAM]: kind, session: this.token }
    if (this.home !== null) params.home = this.home
    if (isChannelRequestKind(kind)) params.wire = String(WIRE_VERSION)
    return withParams(this.url, params)
  }

  /** The wants a call carries, so that its server applies them before the telefunction runs. Undefined where there are
   *  none. */
  unconfirmedWants(): CallWant[] | undefined {
    this.declareWantsDue()
    const wants: CallWant[] = []
    for (const channel of this.wanting) {
      const want = channel.isClosed ? null : channel._attach.unconfirmedWant
      if (want !== null) wants.push({ channel: channel.id, ...want })
    }
    // A broadcast closing before its want was confirmed stays here until it sends nothing more.
    return wants.length === 0 ? undefined : wants
  }

  /** `channel` declares its want as this task ends, or before the session sends a
   *  channel's frame or calls the server. */
  wantDue(channel: DueWant): void {
    if (this.wantsDue.size === 0) queueMicrotask(() => this.declareWantsDue())
    this.wantsDue.add(channel)
  }

  /** Declares the wants that changed in this task. */
  declareWantsDue(): void {
    const due = this.wantsDue
    if (due.size === 0) return
    this.wantsDue = new Set()
    for (const channel of due) channel._declareWant()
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

/** `url` with `params` set in its query, ahead of a fragment, which a request never sends. */
function withParams(url: string, params: Record<string, string>): string {
  const hashAt = url.indexOf('#')
  const beforeHash = hashAt === -1 ? url : url.slice(0, hashAt)
  const hash = hashAt === -1 ? '' : url.slice(hashAt)
  const queryAt = beforeHash.indexOf('?')
  const path = queryAt === -1 ? beforeHash : beforeHash.slice(0, queryAt)
  // The app's parameters stay as written: React Native's `URLSearchParams` cuts a value at its second `=`.
  const query = (queryAt === -1 ? '' : beforeHash.slice(queryAt + 1)).split('&').filter((part) => {
    const equalsAt = part.indexOf('=')
    return part !== '' && !Object.hasOwn(params, equalsAt === -1 ? part : part.slice(0, equalsAt))
  })
  for (const [name, value] of Object.entries(params)) query.push(`${name}=${encodeURIComponent(value)}`)
  return `${path}?${query.join('&')}${hash}`
}
