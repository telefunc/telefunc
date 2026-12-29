export { WaitingSends }
export type { KeptMessage, Send, SendPlace }

import {
  BackendError,
  ChannelOverflowError,
  createDeferred,
  getBroadcastConfig,
  markHandled,
  raceTimeout,
  unrefTimer,
  type OrderingInfo,
} from 'telefunc/__internal'
import { assert } from './assert.js'
import { REDIS_COMMANDS, type KeptLane } from './commands.js'
import { isCluster } from './ioredis.js'
import { decodeMessageId, nameOf, type OutgoingMessage } from './messageId.js'
import { decodeKeptOrdering } from './orderingFrame.js'
import { Package } from './Package.js'
import type { RedisConnection } from './RedisConnection.js'
import { isAway } from './redisFailure.js'

/** Where a send waits: behind the waiting sends of its `queue` (what one seq counts), and while
 *  one of our subscriptions on `channels` is new. It fails where Redis refuses one on `failsOn`. */
type SendPlace = { queue: string; channels: readonly string[]; failsOn: readonly string[] }

/** Where Redis keeps a message for the servers that miss it. */
type KeptMessage<Result> = {
  lane: () => KeptLane
  /** What its send answers. */
  answer: (ordering: OrderingInfo) => Result
}

type Send<Result> = {
  place: () => SendPlace
  bytes: () => number
  /** Whether it waits for Redis to be back, and goes again after a try that may have run. */
  outlastsOutage: boolean
  /** How it goes to a Cluster, which can refuse one now and take the next: `'package'`, with the ones
   *  before and after it, or `'alone'`, each once the one before it was answered; `'free'`, once
   *  no other kind of its queue is before it. */
  turn: 'package' | 'alone' | 'free'
  /** Hands it to Redis: each time the same bytes. */
  run: (redis: Pick<RedisConnection, 'run'>) => Promise<Result>
  /** Null for one that commits no message. */
  message: OutgoingMessage | null
  /** Null where Redis doesn't keep it. */
  kept: KeptMessage<Result> | null
}

/** A send that waits. */
interface Waiting {
  /** Its number among the sends made. */
  readonly number: number
  readonly madeAt: number
  readonly place: SendPlace
  readonly bytes: number
  readonly outlastsOutage: boolean
  readonly turn: Send<unknown>['turn']
  readonly message: OutgoingMessage | null
  readonly kept: KeptMessage<unknown> | null
  /** Why its last try got nowhere. */
  readonly failure: BackendError | null
  /** Its last try may have run, and nobody looked yet. */
  mayBeKept: boolean
  /** Tries it: null once it is settled, else why Redis is away. */
  go(redis: Pick<RedisConnection, 'run'>): Promise<BackendError | null>
  ran(ordering: OrderingInfo): void
  /** Of one that may have run, it says that first. */
  reject(error: unknown): void
}

type SendMade = { number: number; madeAt: number; failure: BackendError | null }

/** The waiting sends of one queue, in the order they were made. */
type Line = {
  readonly queue: string
  readonly channels: readonly string[]
  readonly sends: Waiting[]
  /** Why Redis couldn't take its last try: the next one goes alone. */
  outage: BackendError | null
  /** Since when it waits for a Redis that is away, null while it doesn't: a first connect isn't one. */
  awaySince: number | null
  retryDelay: number
}

/** What a waiting send takes beyond its message, its promises and callbacks, measured and rounded up. A participant's
 *  publish takes the most. */
const WAITING_SEND_OVERHEAD_BYTES = 8 * 1024
/** How long a send waits for our own new subscriptions on its channels. */
const NEW_SUBSCRIPTION_WAIT_MS = 60_000
const RETRY_DELAY_MIN_MS = 50
const RETRY_DELAY_MAX_MS = 2_000
/** The most a package takes, `WAITING_SEND_OVERHEAD_BYTES` counted for each message: 100 small messages or so,
 *  as Redis serves nobody else while it runs one. */
const PACKAGE_MAX_BYTES = 1024 * 1024

/**
 * Where a send waits for its turn, in its queue's order, for one of two reasons:
 * - Redis is away: it goes once Redis is back. One that got no answer may have run, so its id is
 *   first looked for among the messages Redis keeps. Not found, it goes again under the same id,
 *   by which who got it drops the copy.
 * - Our subscription on its channel is new. The SUBSCRIBE goes out on another connection, so the
 *   send could reach Redis before it, and our subscription would miss the message.
 *
 * Past `config.broadcast.reconnectTimeout` for a Redis that is away it rejects. Past
 * `NEW_SUBSCRIPTION_WAIT_MS` for a subscription it goes, and that one reports what it may have
 * missed. What waits takes at most `config.broadcast.maxMemory`, though a send may wait alone
 * whatever its size.
 */
class WaitingSends {
  private readonly lines = new Map<string, Line>()
  /** On a Cluster, by queue: what waits for the answer of the one, or the package, on its way. */
  private readonly turns = new Map<string, Waiting[]>()
  private sendsMade = 0
  private heldBytes = 0
  private outageReported = false

  constructor(private readonly connection: RedisConnection) {}

  /** What `send` answers, once it had its turn. */
  async send<Result>(send: Send<Result>): Promise<Result> {
    const number = ++this.sendsMade
    const madeAt = performance.now()
    let failure: BackendError | null = null
    if (this.goesAtOnce(send)) {
      if (isCluster(this.connection.client)) {
        const inTurn = new WaitingSend(send, { number, madeAt, failure })
        this.goInTurn(inTurn)
        return inTurn.answer
      }
      try {
        return await send.run(this.connection)
      } catch (error) {
        if (!canGoLater(send, error)) throw error
        failure = error
      }
    }
    const waiting = new WaitingSend(send, { number, madeAt, failure })
    this.join(waiting)
    return waiting.answer
  }

  private goesAtOnce({ place }: Send<unknown>): boolean {
    if (!this.connection.isReady) return false
    const { establishing } = this.connection.subscriptions
    if (this.lines.size === 0 && !establishing) return true
    const { queue, channels } = place()
    return !this.lines.has(queue) && !channels.some((channel) => this.isNew(channel))
  }

  private isNew(channel: string): boolean {
    return this.connection.subscriptions.establishingOn(channel).length > 0
  }

  private join(waiting: Waiting): void {
    const { failure, place, bytes } = waiting
    const { queue, channels } = place
    if (this.heldBytes > 0 && this.heldBytes + bytes > getBroadcastConfig().maxMemory) {
      return waiting.reject(overflowError())
    }
    const known = this.lines.get(queue)
    const line = known ?? { queue, channels, sends: [], outage: null, awaySince: null, retryDelay: RETRY_DELAY_MIN_MS }
    this.heldBytes += bytes
    // One that was on its way can fail after a later one began to wait.
    const before = line.sends.findLastIndex(({ number }) => number < waiting.number)
    line.sends.splice(before + 1, 0, waiting)
    if (failure !== null) this.foundAway(line, failure)
    else if (line.outage !== null && !waiting.outlastsOutage) this.giveUp(line, waiting, line.outage)
    if (known !== undefined) return
    this.lines.set(queue, line)
    void this.serve(line)
  }

  private leave(line: Line, waiting: Waiting): void {
    line.sends.splice(line.sends.indexOf(waiting), 1)
    this.heldBytes -= waiting.bytes
  }

  /** Lets the line's sends go in their turn, until none waits. */
  private async serve(line: Line): Promise<void> {
    while (line.sends.length > 0) {
      try {
        await this.passable(line)
        await this.letGo(line)
      } catch (error) {
        // Redis refuses the backend, or the app ended its client.
        for (const waiting of [...line.sends]) this.giveUp(line, waiting, error)
      }
    }
    this.lines.delete(line.queue)
    if (this.lines.size === 0) this.outageReported = false
  }

  /** Once Redis is back and no subscription is new, or none of the line's sends is left. */
  private async passable(line: Line): Promise<void> {
    if (line.outage !== null) {
      await this.untilExpired(line, sleep(line.retryDelay))
      line.retryDelay = Math.min(line.retryDelay * 2, RETRY_DELAY_MAX_MS)
    }
    while (!this.connection.isReady && line.sends.length > 0) {
      if (this.connection.wasReady) line.awaySince ??= performance.now()
      try {
        await this.untilExpired(line, this.connection.nextReady())
      } catch (error) {
        if (!isAway(error) || this.connection.hasEnded) throw error
        this.foundAway(line, error)
      }
    }
    if (line.sends.length === 0) return
    // A refusal that comes after the wait finds none of these sends: they may be on their way.
    const refusals = new Map<string, unknown>()
    await raceTimeout(this.subscriptionsReady(line, refusals), NEW_SUBSCRIPTION_WAIT_MS, () => {
      const passed = line.sends.flatMap(({ place }) => place.failsOn)
      this.connection.subscriptions.passedBySends(new Set(passed))
    })
    for (const [channel, refusal] of refusals) this.refuse(line, channel, refusal)
  }

  /** Once `back` settles, or each of the line's sends waited for Redis as long as it may. */
  private async untilExpired(line: Line, back: Promise<void>): Promise<void> {
    if (line.awaySince === null) return back
    const isBack = markHandled(back.then(() => true))
    for (;;) {
      const [first] = line.sends
      if (first === undefined) return
      const left = expiryOf(first, line.awaySince) - performance.now()
      if (await raceTimeout(isBack, Math.max(0, left), () => false)) return
      this.expire(line, line.awaySince)
    }
  }

  /** Once each of our new subscriptions on the line's channels, including ones made meanwhile,
   *  was ready once, ended or was refused, which `refusals` then says. */
  private async subscriptionsReady(line: Line, refusals: Map<string, unknown>): Promise<void> {
    for (;;) {
      const pending: Promise<void>[] = []
      for (const channel of line.channels) {
        const refused = (refusal: unknown) => void refusals.set(channel, refusal)
        for (const ready of this.connection.subscriptions.establishingOn(channel)) pending.push(ready.catch(refused))
      }
      if (pending.length === 0) return
      await Promise.all(pending)
    }
  }

  private refuse(line: Line, channel: string, refusal: unknown): void {
    for (const waiting of [...line.sends]) {
      if (!waiting.place.failsOn.includes(channel)) continue
      this.leave(line, waiting)
      waiting.reject(refusal)
    }
  }

  /** After an outage the first send goes alone, and the others once Redis took it. */
  private async letGo(line: Line): Promise<void> {
    if (!(await this.settleUnanswered(line))) return
    const [first] = line.sends
    if (line.outage === null || first === undefined) {
      line.awaySince = null
      for (const waiting of line.sends.splice(0)) {
        this.heldBytes -= waiting.bytes
        this.goInTurn(waiting)
      }
      return
    }
    const failure = await first.go(this.connection)
    if (failure !== null) return this.foundAway(line, failure)
    this.leave(line, first)
    line.outage = null
    line.awaySince = null
    line.retryDelay = RETRY_DELAY_MIN_MS
  }

  private async goAgain(waiting: Waiting): Promise<void> {
    if ((await waiting.go(this.connection)) !== null) this.join(waiting)
  }

  private goInTurn(waiting: Waiting): void {
    const { queue } = waiting.place
    const behind = this.turns.get(queue)
    if (behind !== undefined) return void behind.push(waiting)
    if (waiting.turn === 'free' || !isCluster(this.connection.client)) return void this.goAgain(waiting)
    const sends = [waiting]
    this.turns.set(queue, sends)
    void this.takeTurns(queue, sends)
  }

  private async takeTurns(queue: string, sends: Waiting[]): Promise<void> {
    while (sends.length > 0) {
      const going = sends.splice(0, sizeOfNext(sends))
      const [first] = going
      if (first?.turn === 'free') {
        void this.goAgain(first)
        continue
      }
      const failed = await this.goTogether(going)
      if (failed.length === 0) continue
      for (const waiting of [...failed, ...sends.splice(0)]) this.join(waiting)
    }
    this.turns.delete(queue)
  }

  /** Those of `going` that found Redis away. */
  private async goTogether(going: Waiting[]): Promise<Waiting[]> {
    const [first] = going
    if (first?.turn === 'alone') {
      await first.go(this.connection)
    } else {
      const together = new Package(this.connection)
      const tries = going.map((waiting) => waiting.go(together))
      await Promise.all([together.go(), ...tries])
    }
    return going.filter(({ failure }) => failure !== null)
  }

  /** Settles the sends that Redis keeps; the others can go. False where Redis is away again. */
  private async settleUnanswered(line: Line): Promise<boolean> {
    for (;;) {
      const lane = line.sends.find(({ mayBeKept }) => mayBeKept)?.kept?.lane()
      if (lane === undefined) return true
      try {
        await this.lookUp(line, lane)
      } catch (error) {
        if (!isAway(error)) throw error
        this.foundAway(line, error)
        return false
      }
    }
  }

  /** Looks for the line's sends without an answer among the messages `lane` keeps. */
  private async lookUp(line: Line, lane: KeptLane): Promise<void> {
    const sends = new Map<string, Waiting>()
    const ids: Buffer[] = []
    for (const waiting of line.sends) {
      if (!waiting.mayBeKept || waiting.kept?.lane().kind !== lane.kind) continue
      assert(waiting.message !== null)
      const [first, later] = waiting.message.keptIds()
      sends.set(nameOf(decodeMessageId(first, 0)), waiting)
      ids.push(first, later)
    }
    await this.connection.endLostConnections(lane.order)
    for (const message of await this.connection.run(REDIS_COMMANDS.keptOrderings, { lane, ids })) {
      const { id, info } = decodeKeptOrdering(message)
      const waiting = sends.get(nameOf(id))
      // A later try's, after the one that was delivered.
      if (waiting === undefined) continue
      sends.delete(nameOf(id))
      this.leave(line, waiting)
      waiting.ran(info)
    }
    for (const waiting of sends.values()) waiting.mayBeKept = false
  }

  private foundAway(line: Line, failure: BackendError): void {
    if (!this.outageReported) {
      this.outageReported = true
      console.error(failure)
    }
    if (line.outage === null) {
      for (const waiting of [...line.sends]) if (!waiting.outlastsOutage) this.giveUp(line, waiting, failure)
    }
    line.outage = failure
    line.awaySince ??= performance.now()
  }

  private expire(line: Line, awaySince: number): void {
    const now = performance.now()
    for (const waiting of [...line.sends]) {
      if (expiryOf(waiting, awaySince) <= now) this.giveUp(line, waiting, line.outage ?? this.connection.unreachable())
    }
  }

  /** Rejects a send with `error`, which says what keeps Redis from taking it. */
  private giveUp(line: Line, waiting: Waiting, error: unknown): void {
    this.leave(line, waiting)
    if (!(error instanceof BackendError)) return waiting.reject(error)
    const { code, message } = error
    waiting.reject(new BackendError({ code, message, outcome: 'not-run' }))
  }
}

class WaitingSend<Result> implements Waiting {
  readonly number: number
  readonly madeAt: number
  readonly place: SendPlace
  readonly bytes: number
  readonly outlastsOutage: boolean
  readonly turn: Send<unknown>['turn']
  readonly message: OutgoingMessage | null
  readonly kept: KeptMessage<unknown> | null
  failure: BackendError | null = null
  mayBeKept = false
  /** Why the first try that may have run got no answer. */
  private unanswered: BackendError | null = null
  readonly answer: Promise<Result>
  private readonly send: Send<Result>
  private readonly settled = createDeferred<Result>()

  constructor(send: Send<Result>, { number, madeAt, failure }: SendMade) {
    this.send = send
    this.number = number
    this.madeAt = madeAt
    this.place = send.place()
    this.bytes = send.bytes() + WAITING_SEND_OVERHEAD_BYTES
    this.outlastsOutage = send.outlastsOutage
    this.turn = send.turn
    this.message = send.message
    this.kept = send.kept
    this.answer = this.settled.promise
    if (failure !== null) this.failed(failure)
  }

  async go(redis: Pick<RedisConnection, 'run'>): Promise<BackendError | null> {
    this.failure = null
    try {
      this.settled.resolve(await this.send.run(redis))
    } catch (error) {
      if (canGoLater(this.send, error)) this.failed(error)
      else this.reject(error)
    }
    return this.failure
  }

  private failed(failure: BackendError): void {
    this.failure = failure
    const { message, kept } = this.send
    if (message === null || failure.outcome === 'not-run') return
    message.mayHaveRun()
    this.unanswered ??= failure
    this.mayBeKept = kept !== null
  }

  ran(ordering: OrderingInfo): void {
    const { kept } = this.send
    assert(kept !== null)
    this.settled.resolve(kept.answer(ordering))
  }

  reject(error: unknown): void {
    this.settled.reject(this.unanswered ?? error)
  }
}

/** Whether `send`, which failed with `error`, may go once Redis is back. */
function canGoLater({ outlastsOutage }: Send<unknown>, error: unknown): error is BackendError {
  return outlastsOutage && isAway(error)
}

/** How many of `sends`, from the first, go at once. */
function sizeOfNext(sends: readonly Waiting[]): number {
  let bytes = 0
  const end = sends.findIndex((waiting) => {
    bytes += waiting.bytes
    return waiting.turn !== 'package' || bytes > PACKAGE_MAX_BYTES
  })
  if (end === -1) return sends.length
  return Math.max(end, 1)
}

/** When `waiting` gave Redis, away since `awaySince`, `config.broadcast.reconnectTimeout`. */
function expiryOf({ madeAt }: Waiting, awaySince: number): number {
  return Math.max(madeAt, awaySince) + getBroadcastConfig().reconnectTimeout
}

function overflowError(): ChannelOverflowError {
  return new ChannelOverflowError(
    'Publish rejected: the messages waiting for Redis, or for a new subscription, would pass ' +
      'config.broadcast.maxMemory; await each publish',
  )
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => unrefTimer(setTimeout(resolve, ms)))
}
