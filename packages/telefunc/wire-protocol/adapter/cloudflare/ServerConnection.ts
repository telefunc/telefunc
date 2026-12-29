export { ServerConnection, ScopeRefused, SERVERS_EXTENSION, serverMethodsOf }
export type { ScopeAttempt, ServerMethods, WebSocketEnd }

import { DriverAttempt, type BackendReceiver, type BroadcastRoute } from '../../backend/driver.js'
import { hasProp } from '../../../utils/hasProp.js'
import { markHandled } from '../../../utils/markHandled.js'
import { raceTimeout } from '../../../utils/raceTimeout.js'
import { extensionStub } from './extensions.js'
import { viewedInvoke, type CallOptions, type Invoke, type Links, type LinkTarget } from './Links.js'
import type { TelefuncExtensionStub } from './linkProtocol.js'
import { SERVER_LEFT, type ServerHello } from './ConnectedServers.js'
import { CallTimedOut, CLOUDFLARE_RETRY_WINDOW_MS, TransientRetry } from './transientRetry.js'

// A session Durable Object's connection to an object it takes messages from. It tells the
// object that this server is there, for as long as it is, and each write of what the
// server takes names it: the object refuses one that comes after its connection ended.

const SERVERS_EXTENSION = 'telefunc:servers'
const SERVER_METHODS = ['take', 'release', 'isHere'] as const satisfies readonly (keyof ServerMethods)[]

type ServerMethods = {
  /** The connection's server takes `scopes` too: those refused, as nothing more comes on
   *  them, or null where the connection isn't open. */
  take(connection: string, scopes: string[]): Promise<string[] | null>
  release(connection: string, scopes: string[]): Promise<boolean>
  /** Asked of a session Durable Object: whether it still is the run `server`. */
  isHere(server: string): Promise<boolean>
}

/** The close code of a connection this server replaces with another. */
const REPLACED = 4001
/** How long a scope nobody wants stays taken, and the connection of the last one open: a
 *  page that leaves and comes back takes it again for nothing. */
const UNWANTED_MS = 1_000

type Opened = {
  name: string
  ready: Promise<WebSocketEnd>
  established: boolean
  /** The scopes it was asked to take, and those of them the object took. */
  asked: Set<string>
  taken: Set<string>
}

type WebSocketEnd = { close(code: number, reason: string): void }

type Subscription = {
  scope: string
  /** Where the object's messages on the scope reach this server. */
  route: BroadcastRoute
  receiver: BackendReceiver
  /** An operation takes the scope in its own write (`runTaking()`), not a call of its own. */
  takenByOperation?: boolean
  /** Messages may be missing until the scope is taken again. */
  onLost?: () => void
}

type ServerConnectionOptions = {
  links: Links
  target: LinkTarget
  /** Whose object `target` is, null for Broadcast's. */
  extension: string | null
  newName: () => string
  /** `onEnd` is told once the socket ends, from when it is accepted. */
  connect: (hello: Omit<ServerHello, 'bucket'>, onEnd: () => void) => Promise<WebSocketEnd>
  /** Passes the route's messages to the receiver, until the function returned is called. */
  receive: (route: BroadcastRoute, receiver: BackendReceiver) => () => void
  onClosed: () => void
}

class ServerConnection {
  private readonly options: ServerConnectionOptions
  private readonly attempts = new Map<string, ScopeAttempt>()
  private current: Opened | null = null
  /** The attempts to open it in one `CLOUDFLARE_RETRY_WINDOW_MS`, from when the first is sent:
   *  null until then, and after a run of failures. */
  private retry: TransientRetry | null = null
  /** Whether it opened in that window: then the next one follows it, where a first opening gives up. */
  private openedInWindow = false
  private reopenTimer: ReturnType<typeof setTimeout> | undefined
  private unwantedTimer: ReturnType<typeof setTimeout> | undefined

  constructor(options: ServerConnectionOptions) {
    this.options = options
  }

  subscribe({ scope, route, receiver, takenByOperation = false, onLost }: Subscription): ScopeAttempt {
    const stopReceiving = this.options.receive(route, receiver)
    const attempt = new ScopeAttempt({ connection: this, scope, takenByOperation, stopReceiving, onLost })
    this.attempts.set(scope, attempt)
    if (!takenByOperation) this.take(attempt)
    return attempt
  }

  attemptOf(scope: string): ScopeAttempt | undefined {
    return this.attempts.get(scope)
  }

  private take(attempt: ScopeAttempt): void {
    const opened = this.current
    if (opened === null) this.open()
    else if (opened.taken.has(attempt.scope)) attempt.taken()
    else if (!opened.asked.has(attempt.scope)) void this.takeScopes(opened, [attempt.scope])
  }

  /** `attempt` closed. */
  unwanted(attempt: ScopeAttempt): void {
    if (this.attempts.get(attempt.scope) === attempt) this.attempts.delete(attempt.scope)
    this.unwantedTimer ??= setTimeout(() => {
      this.unwantedTimer = undefined
      void this.releaseUnwanted()
    }, UNWANTED_MS)
  }

  private async releaseUnwanted(): Promise<void> {
    const opened = this.current
    if (this.attempts.size === 0) {
      this.current = null
      clearTimeout(this.reopenTimer)
      this.options.onClosed()
      if (opened !== null) await closeOnceOpen(opened, SERVER_LEFT, 'left')
      return
    }
    if (opened === null) return
    const scopes = [...opened.asked].filter((scope) => !this.attempts.has(scope))
    if (scopes.length === 0) return
    for (const scope of scopes) {
      opened.asked.delete(scope)
      opened.taken.delete(scope)
    }
    try {
      const released = await this.call(opened, (object) => object.release(opened.name, scopes))
      if (!released) this.broke(opened, new ConnectionBroken(this.options.target.name))
    } catch (error) {
      this.broke(opened, error)
    }
  }

  /** Runs `write`, which takes `attempt`'s scope at the object if `tookBy` says so of its
   *  answer, on the open connection; again where a call that was sent failed as Cloudflare
   *  says to retry, or its connection isn't open there, which `write` answers with null. */
  async runTaking<T>(
    attempt: ScopeAttempt,
    write: (peer: TelefuncExtensionStub, connection: string) => Promise<T | null>,
    { tookBy, ...options }: CallOptions & { tookBy: (answer: T) => boolean },
  ): Promise<T> {
    const retry = new TransientRetry()
    for (;;) {
      const opened = this.current ?? this.open()
      let sent = false
      const writeWhenOpen = whenOpen(opened, (peer: TelefuncExtensionStub) => {
        sent = true
        return write(peer, opened.name)
      })
      try {
        const answer = await this.options.links.call(this.options.target, writeWhenOpen, options)
        if (answer === null) throw new ConnectionBroken(this.options.target.name)
        if (tookBy(answer)) this.tookByOperation(opened, attempt)
        return answer
      } catch (error) {
        const reason = retry.reasonFor(error)
        const delay = retry.delayAfter(error)
        // A copy of a call the object didn't answer may still reach it, on this connection.
        if (sent && !isAnswer(error)) this.broke(opened, error)
        // Its page left: it isn't sent again, so it needs no connection.
        if (delay === null || attempt.state() === 'closed') throw reason
        await new Promise((resolve) => setTimeout(resolve, delay))
      }
    }
  }

  private tookByOperation(opened: Opened, attempt: ScopeAttempt): void {
    attempt.takenByOperation = false
    opened.asked.add(attempt.scope)
    opened.taken.add(attempt.scope)
    if (attempt.state() === 'closed') return
    if (this.current === opened) attempt.taken()
    else this.take(attempt)
  }

  /** Opens it with the first scope wanted, and takes the others once it is open. */
  private open(): Opened {
    clearTimeout(this.reopenTimer)
    const { links, target, extension, newName, connect } = this.options
    const scopes = this.wantedScopes()
    const name = newName()
    const hello = { connection: name, extension, scope: scopes[0] ?? null }
    const closeLate = (socket: WebSocketEnd) => socket.close(REPLACED, 'late')
    const onEnd = () => this.broke(opened, new ConnectionBroken(target.name))
    const ready = links.openFirst(target, () => this.windowNow().attempt(() => connect(hello, onEnd)), closeLate)
    const opened: Opened = {
      name,
      ready: markHandled(ready),
      established: false,
      asked: new Set(scopes),
      taken: new Set(),
    }
    this.current = opened
    void this.establish(opened, scopes)
    return opened
  }

  /** The window an attempt is in as it is sent. */
  private windowNow(): TransientRetry {
    if (this.openedInWindow && this.windowOver()) this.retry = null
    if (this.retry === null) this.openedInWindow = false
    this.retry ??= new TransientRetry()
    return this.retry
  }

  private windowOver(): boolean {
    return this.retry !== null && Date.now() >= this.retry.deadline
  }

  private wantedScopes(): string[] {
    return [...this.attempts.values()].filter((attempt) => !attempt.takenByOperation).map((attempt) => attempt.scope)
  }

  private async establish(opened: Opened, [first, ...others]: string[]): Promise<void> {
    try {
      await opened.ready
    } catch (error) {
      if (error instanceof ScopeRefused && first !== undefined) return this.refused(opened, first)
      return this.broke(opened, error)
    }
    if (this.current !== opened) return
    opened.established = true
    this.openedInWindow = true
    if (first !== undefined) this.took(opened, [first])
    if (others.length > 0) await this.takeScopes(opened, others)
  }

  private refused(opened: Opened, scope: string): void {
    if (this.current !== opened) return
    this.current = null
    this.attempts.get(scope)?.ended()
    this.reopen()
  }

  private reopen(): void {
    if (this.wantedScopes().length > 0) this.open()
  }

  private async takeScopes(opened: Opened, scopes: string[]): Promise<void> {
    for (const scope of scopes) opened.asked.add(scope)
    let refused: string[] | null
    try {
      refused = await this.call(opened, (object) => object.take(opened.name, scopes))
    } catch (error) {
      return this.broke(opened, error)
    }
    if (refused === null) return this.broke(opened, new ConnectionBroken(this.options.target.name))
    if (this.current !== opened) return
    for (const scope of refused) {
      opened.asked.delete(scope)
      this.attempts.get(scope)?.ended()
    }
    this.took(opened, scopes)
  }

  private took(opened: Opened, scopes: string[]): void {
    for (const scope of scopes) {
      if (!opened.asked.has(scope)) continue
      opened.taken.add(scope)
      this.attempts.get(scope)?.taken()
    }
  }

  /** In its place among what this server sends the object; its time runs from when the
   *  connection is open. */
  private async call<T>(opened: Opened, invoke: Invoke<ServerMethods, T>): Promise<T> {
    const { links, target } = this.options
    const answer = markHandled(links.call(target, viewedInvoke(serverMethodsOf, whenOpen(opened, invoke))))
    await opened.ready
    return await raceTimeout(answer, CLOUDFLARE_RETRY_WINDOW_MS, () => {
      throw new CallTimedOut(target.name)
    })
  }

  /** It ended, or what the object holds of it isn't known: another one opens at once, then
   *  after waits (`TransientRetry`) while it fails, and once per window after those. */
  private broke(opened: Opened, error: unknown): void {
    if (this.current !== opened) return
    const { links, target } = this.options
    this.current = null
    void closeOnceOpen(opened, REPLACED, 'replaced')
    links.reopen(target.name)
    for (const attempt of [...this.attempts.values()]) attempt.lost()
    if (opened.established && this.windowOver()) return this.reopen()
    const retry = this.retry ?? new TransientRetry()
    const reason = retry.reasonFor(error)
    let delay = retry.delayAfter(error)
    if (delay === null) {
      this.retry = null
      delay = Math.max(CLOUDFLARE_RETRY_WINDOW_MS, links.pausedFor(target.name))
      const attempts = [...this.attempts.values()]
      if (attempts.some((attempt) => attempt.state() === 'lost')) {
        console.error(new Error(`No connection to the Durable Object '${target.name}'`, { cause: reason }))
      }
      for (const attempt of attempts) attempt.failed(reason)
    }
    this.reopenTimer = setTimeout(() => this.reopen(), delay)
  }
}

type ScopeAttemptOptions = {
  connection: ServerConnection
  scope: string
  takenByOperation: boolean
  stopReceiving: () => void
  onLost?: () => void
}

/** A subscription to what an object sends on a scope: ready while the scope is taken on
 *  this server's connection to the object. */
class ScopeAttempt extends DriverAttempt {
  readonly scope: string
  /** Until the operation that takes the scope did. */
  takenByOperation: boolean
  private readonly options: ScopeAttemptOptions

  constructor(options: ScopeAttemptOptions) {
    super()
    this.options = options
    this.scope = options.scope
    this.takenByOperation = options.takenByOperation
  }

  taken(): void {
    this.transition('ready')
  }

  lost(): void {
    if (this.state() !== 'ready') return
    this.transition('lost')
    this.options.onLost?.()
  }

  /** The object refused the scope: nothing more comes on it. */
  ended(): void {
    this.stop()
  }

  /** The connection didn't open in time: one that never took its scope ends with why. */
  failed(reason: unknown): void {
    if (this.state() === 'establishing' && !this.takenByOperation) this.stop(reason)
  }

  async unsubscribe(): Promise<void> {
    this.stop()
  }

  private stop(reason?: unknown): void {
    this.transition('closed', reason)
    this.options.stopReceiving()
    this.options.connection.unwanted(this)
  }
}

/** The object no longer has the connection, or its socket closed: another one can open. */
class ConnectionBroken extends Error {
  readonly retryable = true
  constructor(target: string) {
    super(`The connection to the Durable Object '${target}' ended`)
  }
}

/** The object refused the connection for its first scope. */
class ScopeRefused extends Error {}

/** Whether the object itself threw `error`: then it ran the call, once. */
function isAnswer(error: unknown): boolean {
  return (
    hasProp(error, 'remote', 'boolean') && error.remote && !(hasProp(error, 'retryable', 'boolean') && error.retryable)
  )
}

function serverMethodsOf(peer: TelefuncExtensionStub): ServerMethods {
  return extensionStub<ServerMethods>(peer, SERVERS_EXTENSION, SERVER_METHODS)
}

async function whenOpen<Stub, T>({ ready }: Opened, invoke: Invoke<Stub, T>): Promise<Invoke<Stub, T>> {
  await ready
  return invoke
}

async function closeOnceOpen({ ready }: Opened, code: number, reason: string): Promise<void> {
  try {
    const socket = await ready
    socket.close(code, reason)
  } catch {
    // It never opened, or ended by itself.
  }
}
