export { ServerConnection, ScopeRefused, SERVERS_EXTENSION, serverMethodsOf }
export type { MissedAfter, OpenedSocket, ScopeReceiver, ServerMethods, TakenScopes, WebSocketEnd }

import { getBroadcastConfig } from '../../../node/server/serverConfig.js'
import { DriverAttempt, type BackendPayload, type BackendReceiver, type BroadcastRoute } from '../../backend/driver.js'
import type { OrderingInfo } from '../../backend/driverOrdering.js'
import { HeardSenders, type MessageId } from '../../backend/HeardSenders.js'
import { channelMemory, MemoryAccount } from '../../channel/server/channelMemory.js'
import { markHandled } from '../../../utils/markHandled.js'
import { raceTimeout } from '../../../utils/raceTimeout.js'
import { extensionStub } from './extensions.js'
import { viewedInvoke, type CallOptions, type Invoke, type Links, type LinkTarget } from './Links.js'
import type { TelefuncExtensionStub } from './linkProtocol.js'
import { SERVER_LEFT, type ServerHello } from './ConnectedServers.js'
import { FIRST_PLACE, isUpTo, payloadBytes, type MissedMessages, type Place } from './KeptMessages.js'
import {
  CallNotSent,
  CallTimedOut,
  CLOUDFLARE_RETRY_WINDOW_MS,
  isAnswer,
  notConnected,
  TransientRetry,
} from './transientRetry.js'

// A session Durable Object's connection to an object it takes messages from. It tells the
// object that this server is there, for as long as it is, and each write of what the
// server takes names it: the object refuses one that comes after its connection ended. Once
// another is open, the server first gets what the object kept for it meanwhile.

const SERVERS_EXTENSION = 'telefunc:servers'
const SERVER_METHODS = ['take', 'release', 'isHere'] as const satisfies readonly (keyof ServerMethods)[]

type ServerMethods = {
  /** The connection's server takes `scopes` too, and gets what it missed on each after its
   *  place in `after`: where there is `more`, it takes them only once it asked for the last.
   *  Null where the connection isn't open. */
  take(connection: string, scopes: string[], after: MissedAfter): Promise<TakenScopes | null>
  release(connection: string, scopes: string[]): Promise<boolean>
  /** Asked of a session Durable Object: whether it still is the run `server`. */
  isHere(server: string): Promise<boolean>
}

/** Up to where a server had what came on each of its scopes, and when the object opened its last connection
 *  on which it got all it had missed before. */
type MissedAfter = { places: Map<string, Place>; since: number }
/** `refused`: the scopes nothing more comes on. */
type TakenScopes = MissedMessages & { refused: string[] }

/** The close code of a connection this server replaces with another. */
const REPLACED = 4001
/** How long a scope nobody wants stays taken, and the connection of the last one open: a
 *  page that leaves and comes back takes it again for nothing. */
const UNWANTED_MS = 1_000

type Opened = {
  name: string
  ready: Promise<OpenedSocket>
  established: boolean
  /** The scopes it was asked to take, and of those the object took, up to where this server
   *  had what came on them as it took them, or as it last stopped wanting them. */
  asked: Set<string>
  taken: Map<string, Place>
}

type WebSocketEnd = { close(code: number, reason: string): void }

/** A connection's socket, when the object opened it, and the object's last message then. */
type OpenedSocket = { socket: WebSocketEnd; place: Place; openedAt: number }

/** A scope's message, with its place where the object keeps it, and the number of the one
 *  kept before it there (`BroadcastDelivery.before`). */
type ScopeMessage = {
  payload: BackendPayload
  info: OrderingInfo
  id?: MessageId
  place?: Place
  before?: number
}
type ScopeReceiver = { deliver(message: ScopeMessage): void }

type Subscription = {
  scope: string
  /** Where the object's messages on the scope reach this server. */
  route: BroadcastRoute
  receiver: BackendReceiver
  /** An operation takes the scope in its own write (`runTaking()`), not a call of its own. */
  takenByOperation?: boolean
  /** Messages it missed are gone. */
  onGap?: () => void
}

type ServerConnectionOptions = {
  links: Links
  target: LinkTarget
  /** Whose object `target` is, null for Broadcast's. */
  extension: string | null
  newName: () => string
  /** `onEnd` is told once the socket ends, from when it is accepted. */
  connect: (hello: Omit<ServerHello, 'bucket'>, onEnd: () => void) => Promise<OpenedSocket>
  /** Passes the route's messages to the receiver, until the function returned is called. */
  receive: (route: BroadcastRoute, receiver: ScopeReceiver) => () => void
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
  /** When the object opened the last one on which this server got all it had missed. */
  private completeSince = 0
  private reopenTimer: ReturnType<typeof setTimeout> | undefined
  private unwantedTimer: ReturnType<typeof setTimeout> | undefined

  constructor(options: ServerConnectionOptions) {
    this.options = options
  }

  subscribe(subscription: Subscription): ScopeAttempt {
    const attempt = new ScopeAttempt(this, subscription, this.options.receive)
    this.attempts.set(attempt.scope, attempt)
    if (!attempt.takenByOperation) this.take(attempt)
    return attempt
  }

  attemptOf(scope: string): ScopeAttempt | undefined {
    return this.attempts.get(scope)
  }

  private take(attempt: ScopeAttempt): void {
    const opened = this.current
    if (opened === null) {
      this.open()
      return
    }
    const place = opened.taken.get(attempt.scope)
    if (place !== undefined) attempt.takenAgain(place)
    else if (!opened.asked.has(attempt.scope)) void this.takeScopes(opened, [attempt.scope])
  }

  /** `attempt` missed a message. */
  missedBy({ scope }: ScopeAttempt): void {
    if (this.current !== null) void this.takeScopes(this.current, [scope])
  }

  /** `attempt` closed. */
  unwanted(attempt: ScopeAttempt): void {
    const { scope, last } = attempt
    if (this.attempts.get(scope) === attempt) this.attempts.delete(scope)
    if (last !== null && this.current?.taken.has(scope)) this.current.taken.set(scope, last)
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
    let sentOn: Opened | undefined
    for (;;) {
      const opened = this.current ?? this.open()
      const previous = sentOn
      const writeWhenOpen = whenOpen(opened, (peer: TelefuncExtensionStub) => {
        sentOn = opened
        return write(peer, opened.name)
      })
      try {
        const answer = await this.options.links.call(this.options.target, writeWhenOpen, options)
        if (answer === null) throw new ConnectionBroken(this.options.target.name)
        if (tookBy(answer)) this.tookByOperation(opened, attempt)
        return answer
      } catch (error) {
        // The scope refused is another attempt's, which ended: the next connection opens without it.
        if (error instanceof ScopeRefused) continue
        // A later pause says nothing about a write sent on an earlier connection.
        if (!previous && error instanceof CallNotSent) throw error
        if (!sentOn) throw notConnected(this.options.target.name, error)
        const reason = retry.reasonFor(error)
        const delay = retry.delayAfter(error)
        // A copy of a call the object didn't answer may still reach it, on this connection.
        if (sentOn === opened && !isAnswer(error)) this.broke(opened, error)
        // Its page left: it isn't sent again, so it needs no connection.
        if (delay === null || attempt.state() === 'closed') throw reason
        await new Promise((resolve) => setTimeout(resolve, delay))
      }
    }
  }

  private tookByOperation(opened: Opened, attempt: ScopeAttempt): void {
    attempt.takenByOperation = false
    // The operation made the scope, so all that came on it is this server's.
    attempt.last ??= FIRST_PLACE
    opened.asked.add(attempt.scope)
    opened.taken.set(attempt.scope, attempt.last)
    if (attempt.state() === 'closed') return
    if (this.current === opened) attempt.taken(attempt.last)
    else this.take(attempt)
  }

  /** Opens it with the first scope wanted that is new, and takes the others once it is open. */
  private open(wanted = this.wanted()): Opened {
    clearTimeout(this.reopenTimer)
    const { links, target, extension, newName, connect } = this.options
    const first = wanted.find(({ last }) => last === null)
    const scopes = wanted.map(({ scope }) => scope)
    const name = newName()
    const hello = { connection: name, extension, scope: first?.scope ?? null }
    const closeLate = ({ socket }: OpenedSocket) => socket.close(REPLACED, 'late')
    const onEnd = () => this.broke(opened, new ConnectionBroken(target.name))
    const ready = links.openFirst(target, () => this.windowNow().attempt(() => connect(hello, onEnd)), closeLate)
    const opened: Opened = {
      name,
      ready: markHandled(ready),
      established: false,
      asked: new Set(scopes),
      taken: new Map(),
    }
    this.current = opened
    void this.establish(opened, hello.scope)
    return opened
  }

  /** The window an attempt is in as it is sent. */
  private windowNow(): TransientRetry {
    if (this.openedInWindow && this.windowOver()) this.retry = null
    if (this.retry === null) this.openedInWindow = false
    this.retry ??= new TransientRetry(() => {
      if (this.options.extension === null || !getBroadcastConfig().reconnectTimeout) return false
      return this.wanted().some((attempt) => {
        if (attempt.state() === 'establishing') return true
        return attempt.state() === 'away' && !attempt.outlasted()
      })
    })
    return this.retry
  }

  private windowOver(): boolean {
    return this.retry !== null && Date.now() >= this.retry.deadline
  }

  private wanted(): ScopeAttempt[] {
    return [...this.attempts.values()].filter((attempt) => !attempt.takenByOperation)
  }

  private async establish(opened: Opened, first: string | null): Promise<void> {
    const others = [...opened.asked].filter((scope) => scope !== first)
    let answer: OpenedSocket
    try {
      answer = await opened.ready
    } catch (error) {
      if (error instanceof ScopeRefused && first !== null) return this.refused(opened, first)
      return this.broke(opened, error)
    }
    if (this.current !== opened) return
    opened.established = true
    this.openedInWindow = true
    if (first !== null) this.took(opened, [first], answer.place)
    for (const scope of others) this.attempts.get(scope)?.beginReplay(answer.place.run)
    if (others.length > 0) await this.takeScopes(opened, others)
    if (this.current === opened) this.completeSince = answer.openedAt
  }

  private refused(opened: Opened, scope: string): void {
    if (this.current !== opened) return
    this.current = null
    this.attempts.get(scope)?.stop()
    this.reopen()
  }

  private reopen(): void {
    const wanted = this.wanted()
    if (wanted.length > 0) this.open(wanted)
  }

  private async takeScopes(opened: Opened, scopes: string[]): Promise<void> {
    for (const scope of scopes) opened.asked.add(scope)
    let answer: TakenScopes | null
    do {
      try {
        const after = { places: this.lastPlaces(scopes), since: this.completeSince }
        answer = await this.call(opened, (object) => object.take(opened.name, scopes, after))
      } catch (error) {
        return this.broke(opened, error)
      }
      if (answer === null) return this.broke(opened, new ConnectionBroken(this.options.target.name))
      if (this.current !== opened) return
      this.catchUp(scopes, answer)
    } while (answer.more)
    for (const scope of answer.refused) {
      opened.asked.delete(scope)
      this.attempts.get(scope)?.stop()
    }
    this.took(opened, scopes, answer.place)
  }

  /** Of the scopes this server had before. */
  private lastPlaces(scopes: string[]): Map<string, Place> {
    const places = new Map<string, Place>()
    for (const scope of scopes) {
      const last = this.attempts.get(scope)?.last
      if (last) places.set(scope, last)
    }
    return places
  }

  private catchUp(scopes: string[], { gapped, messages, place }: MissedMessages): void {
    const resuming = new Map<string, ScopeAttempt>()
    for (const scope of scopes) {
      const attempt = this.attempts.get(scope)
      if (attempt === undefined || attempt.last === null) continue
      resuming.set(scope, attempt)
      attempt.passEarlierRuns(place)
      if (gapped.includes(scope) || attempt.outlasted()) attempt.gap()
    }
    for (const message of messages) {
      for (const scope of message.scopes) resuming.get(scope)?.pass(message)
    }
    for (const attempt of resuming.values()) attempt.reached(place)
  }

  private took(opened: Opened, scopes: string[], place: Place): void {
    for (const scope of scopes) {
      if (!opened.asked.has(scope)) continue
      opened.taken.set(scope, place)
      this.attempts.get(scope)?.taken(place)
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
    for (const attempt of [...this.attempts.values()]) attempt.cut()
    if (opened.established && this.windowOver()) return this.reopen()
    const retry = this.retry ?? new TransientRetry()
    const reason = retry.reasonFor(error)
    let delay = retry.delayAfter(error)
    if (delay === null) {
      this.retry = null
      delay = Math.max(CLOUDFLARE_RETRY_WINDOW_MS, links.pausedFor(target.name))
      const attempts = [...this.attempts.values()]
      if (attempts.some((attempt) => attempt.state() === 'away')) {
        console.error(new Error(`No connection to the Durable Object '${target.name}'`, { cause: reason }))
      }
      for (const attempt of attempts) attempt.failed(reason)
    }
    this.reopenTimer = setTimeout(() => this.reopen(), delay)
  }
}

/** A subscription to what an object sends on a scope: ready while the scope is taken on
 *  this server's connection to the object, and it got what it missed before. */
class ScopeAttempt extends DriverAttempt implements ScopeReceiver {
  readonly scope: string
  /** Until the operation that takes the scope did. */
  takenByOperation: boolean
  /** Up to where it has what came on the scope: null until the scope was taken. */
  last: Place | null = null
  /** The last run that ended, as the object told. What still comes of it has no answer, so its sender sends it again. */
  private earlierRun: string | null = null
  /** Whether messages came while nobody wanted them, up to the next one. */
  private skipped = false
  /** A message it missed, until it gets it. */
  private missing: Place | null = null
  private readonly senders = new HeardSenders()
  private awaySince = 0
  private replayRun: string | null = null
  /** What came while it wasn't back: it waits for what was missed before it. */
  private early: { message: ScopeMessage; bytes: number }[] = []
  private readonly memory = new MemoryAccount()
  private readonly stopReceiving: () => void

  constructor(
    private readonly connection: ServerConnection,
    private readonly subscription: Subscription,
    receive: ServerConnectionOptions['receive'],
  ) {
    super()
    this.scope = subscription.scope
    this.takenByOperation = subscription.takenByOperation ?? false
    this.stopReceiving = receive(subscription.route, this)
  }

  /** What comes after one it missed waits until it has that one. */
  deliver(message: ScopeMessage): void {
    if (message.place?.run === this.earlierRun) return
    if (this.state() === 'ready') this.missing = this.missedBefore(message)
    if (this.missing !== null && this.state() === 'ready') {
      this.cut()
      this.connection.missedBy(this)
    }
    if (this.state() !== 'away' && this.state() !== 'gapped') return this.pass(message)
    const bytes = channelMemory.heldFrameBytes(payloadBytes(message.payload))
    if (!this.memory.tryHold(bytes)) return this.gap()
    this.early.push({ message, bytes })
  }

  private missedBefore({ place, before = 0 }: ScopeMessage): Place | null {
    if (place === undefined) return null
    const { skipped, last } = this
    this.skipped = false
    const missed = { run: place.run, at: before }
    if (skipped || last === null || before === 0 || isUpTo(missed, last)) return null
    return missed
  }

  /** Hands on a message it doesn't have yet. */
  pass({ payload, info, id, place }: ScopeMessage): void {
    if (place !== undefined) {
      if (isUpTo(place, this.last)) return
      this.last = place
      if (this.missing?.run === place.run && this.missing.at === place.at) this.missing = null
    }
    if (id !== undefined) {
      if (id.count <= this.senders.lastOf(id.sender)) return
      this.senders.hear(id)
    }
    // A receiver's bug is no lost message, and those after it still arrive.
    try {
      this.subscription.receiver.deliver(payload, info)
    } catch (error) {
      console.error(error)
    }
  }

  /** What came of a run before `place`'s was sent before all of that run. One that lacks a message before
   *  it is dropped: neither has an answer, so both are sent again. */
  passEarlierRuns({ run }: Place): void {
    if (this.missing?.run !== run) this.missing = null
    const early = this.early
    this.early = []
    for (const entry of early) {
      const { message, bytes } = entry
      if (message.place === undefined || message.place.run === run) {
        this.early.push(entry)
        continue
      }
      this.memory.letGo(bytes)
      if (this.missedBefore(message) === null) this.pass(message)
    }
    if (this.last !== null && this.last.run !== run) this.earlierRun = this.last.run
  }

  /** The object told all it still has up to `place`. */
  reached(place: Place): void {
    if (!isUpTo(place, this.last)) this.last = place
    const { missing } = this
    if (missing === null || missing.at > place.at) return
    this.missing = null
    this.gap()
  }

  /** A replacement socket can open before replay finishes. A new run has lost the old run's messages. */
  beginReplay(run: string): void {
    if (this.last === null) return
    if (this.replayRun !== null && this.replayRun !== run) this.gap()
    this.replayRun = run
  }

  taken(place: Place): void {
    this.replayRun = null
    this.skipped = false
    this.reached(place)
    this.transition('ready')
    const early = this.early
    this.early = []
    for (const { message, bytes } of early) {
      this.memory.letGo(bytes)
      this.deliver(message)
    }
  }

  /** Taken since before this server stopped wanting it for a moment, at `place`: what came
   *  meanwhile isn't missed. */
  takenAgain(place: Place): void {
    this.taken(place)
    this.skipped = true
  }

  /** Its connection ended. */
  cut(): void {
    if (this.state() !== 'ready') return
    this.awaySince = Date.now()
    this.transition('away')
  }

  /** Whether it was away for longer than the object keeps messages for certain. */
  outlasted(): boolean {
    return this.state() === 'away' && Date.now() - this.awaySince > getBroadcastConfig().reconnectTimeout
  }

  /** Messages it missed are gone, which it tells once per absence. */
  gap(): void {
    if (this.state() === 'gapped') return
    this.subscription.onGap?.()
    this.transition('gapped')
  }

  /** The connection didn't open in time: one that never took its scope ends with why. */
  failed(reason: unknown): void {
    if (this.state() === 'establishing' && !this.takenByOperation) this.stop(reason)
  }

  async unsubscribe(): Promise<void> {
    this.stop()
  }

  stop(reason?: unknown): void {
    this.transition('closed', reason)
    this.early = []
    this.memory.release()
    this.stopReceiving()
    this.connection.unwanted(this)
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

function serverMethodsOf(peer: TelefuncExtensionStub): ServerMethods {
  return extensionStub<ServerMethods>(peer, SERVERS_EXTENSION, SERVER_METHODS)
}

async function whenOpen<Stub, T>({ ready }: Opened, invoke: Invoke<Stub, T>): Promise<Invoke<Stub, T>> {
  await ready
  return invoke
}

async function closeOnceOpen({ ready }: Opened, code: number, reason: string): Promise<void> {
  try {
    const { socket } = await ready
    socket.close(code, reason)
  } catch {
    // It never opened, or ended by itself.
  }
}
