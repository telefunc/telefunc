export { ChangeFeed, Watching }

import type { BroadcastTransport } from 'telefunc'
import {
  getBroadcastPlane,
  transportBroadcastPlane,
  unrefTimer,
  type BackendSubscription,
  type BroadcastPlane,
} from 'telefunc/__internal'
import { coarsen, PRECISION_BUDGET, SCHEMA_CHANGE, type Change } from '../core/vocabulary.js'

type Message = { origin: string; changes: Change[] }

/** A table's subscription, how many `Watching` hold it, and what stops following its state. */
type Listening = { subscription: BackendSubscription; holders: number; stopFollowing: () => void }

/** A subscription's highest sequence number received, and those of the last `RECEIVED_WINDOW`, each at its number
 *  modulo `RECEIVED_WINDOW`. */
type Received = { highest: number | undefined; recent: number[] }

/** A message not through by then counts as lost: it's sent again (a duplicate only refetches twice). */
const PUBLISH_DEADLINE_MS = 10_000
/** After a message was lost, the pause before it's sent again: it doubles on each loss in a row, up to the last. */
const RETRY_FIRST_MS = 100
const RETRY_LAST_MS = 10_000
/** How far below a table's highest sequence number a message is still told apart from one received already: a
 *  transport of the app's may reorder or repeat messages. */
const RECEIVED_WINDOW = 64

/** Sends this host's committed changes to the other hosts, and hands theirs to `onRemote`, one key per table. A host
 *  is a process, or a session Durable Object on Cloudflare: several of those in one isolate are other hosts. */
class ChangeFeed {
  /** What the feed publishes and subscribes through: the installed Broadcast, or the app's `transport`. */
  private readonly plane: () => BroadcastPlane
  private readonly database: string
  private readonly onRemote: (changes: Change[]) => void
  private readonly origin = crypto.randomUUID()
  /** By table. */
  private readonly listening = new Map<string, Listening>()
  /** Per table, while a message is on the way: the changes committed since, sent together once it's through, or
   *  with its own if it was lost. */
  private readonly waiting = new Map<string, Change[]>()

  constructor(transport: BroadcastTransport | undefined, database: string, onRemote: (changes: Change[]) => void) {
    const own = transport && transportBroadcastPlane(transport)
    // The installed one is looked up at each use: configuring a transport replaces it.
    this.plane = own ? () => own : getBroadcastPlane
    this.database = database
    this.onRemote = onRemote
  }

  /** Listens to `tables`' changes, a table until no `Watching` holds it. The schema's (`*`) stay listened to: the
   *  catalog kept here needs another host's schema change. */
  watch(tables: Iterable<string>): Watching {
    const subscriptions = new Set<BackendSubscription>()
    const held: [string, Listening][] = []
    for (const table of tables) {
      const listening = this.listening.get(table) ?? this.subscribe(table)
      if (table !== '*') {
        listening.holders++
        held.push([table, listening])
      }
      subscriptions.add(listening.subscription)
    }
    return new Watching(subscriptions, () => {
      for (const [table, listening] of held) if (--listening.holders === 0) this.stop(table, listening)
    })
  }

  publish(changes: Change[]): void {
    for (const [table, committed] of Map.groupBy(changes, (change) => change.table)) {
      const waiting = this.waiting.get(table)
      if (waiting) enqueue(waiting, committed)
      else void this.send(table, committed)
    }
  }

  /** Sends `changes`, then those committed meanwhile, one message of `table` on the way at a time, until all got
   *  through. */
  private async send(table: string, changes: Change[]): Promise<void> {
    const waiting = [...changes]
    this.waiting.set(table, waiting)
    for (let lost = 0; waiting.length > 0; ) {
      const next = waiting.splice(0)
      if (await this.sent(table, next)) lost = 0
      else {
        // Before those committed since, in the order they committed.
        enqueue(waiting, [...next, ...waiting.splice(0)])
        await pause(Math.min(RETRY_FIRST_MS * 2 ** lost++, RETRY_LAST_MS))
      }
    }
    this.waiting.delete(table)
  }

  /** Whether the message of `changes` got through by `PUBLISH_DEADLINE_MS`. */
  private async sent(table: string, changes: Change[]): Promise<boolean> {
    const message: Message = { origin: this.origin, changes }
    let timer: ReturnType<typeof setTimeout> | undefined
    const deadline = new Promise<never>((_, reject) => {
      const overdue = () =>
        reject(
          new Error(
            `@telefunc/live: ${table}'s changes weren't published within ${PUBLISH_DEADLINE_MS / 1000} s: sending them again.`,
          ),
        )
      timer = unrefTimer(setTimeout(overdue, PUBLISH_DEADLINE_MS))
    })
    try {
      await Promise.race([this.plane().publish(this.route(table), JSON.stringify(message)), deadline])
      return true
    } catch (err) {
      console.error(err)
      return false
    } finally {
      clearTimeout(timer)
    }
  }

  private subscribe(table: string): Listening {
    // Numbered by this subscription's transport: one replacing it numbers its messages anew.
    const received: Received = { highest: undefined, recent: [] }
    const subscription = this.plane().subscribe({
      route: this.route(table),
      listener: (payload, { seq }) => this.receive(table, payload, seq, received),
    })
    // Closed at once, it failed: the next read subscribes again.
    if (subscription.state() === 'closed') return { subscription, holders: 0, stopFollowing: () => {} }
    const listening: Listening = {
      subscription,
      holders: 0,
      stopFollowing: subscription.onStateChange((state) => {
        if (state === 'ready') return
        // It may have missed messages: any row of the table may have changed.
        this.onRemote([lost(table)])
        if (state === 'closed' && this.listening.get(table) === listening) this.listening.delete(table)
      }),
    }
    this.listening.set(table, listening)
    return listening
  }

  /** No read listens to `table` any more: closing its subscription misses nothing. */
  private stop(table: string, listening: Listening): void {
    if (this.listening.get(table) !== listening) return
    this.listening.delete(table)
    listening.stopFollowing()
    listening.subscription.unsubscribe()
  }

  private receive(table: string, serialized: string, seq: number, received: Received): void {
    // The first message follows on from none.
    const highest = received.highest ?? seq - 1
    const slot = seq % RECEIVED_WINDOW
    if (seq > highest) {
      // A message was lost on the way: any row of the table may have changed.
      if (seq !== highest + 1) this.onRemote([lost(table)])
      received.highest = seq
    } else if (highest - seq >= RECEIVED_WINDOW) {
      // Too old to tell whether it was received already: any row may have changed.
      return this.onRemote([lost(table)])
    } else if (received.recent[slot] === seq) {
      // Received already.
      return
    }
    received.recent[slot] = seq
    const message = JSON.parse(serialized) as Message
    if (message.origin !== this.origin) this.onRemote(message.changes)
  }

  private route(table: string) {
    return { key: `@telefunc/live:${this.database}:${table}`, kind: 'text' } as const
  }
}

/** Tables listened to until `release()`. */
class Watching {
  private readonly subscriptions: Set<BackendSubscription>
  private readonly letGo: () => void
  private isReleased = false
  /** What stops each `confirmAll()` of it still waiting. */
  private readonly confirming = new Set<() => void>()

  constructor(subscriptions: Set<BackendSubscription>, letGo: () => void) {
    this.subscriptions = subscriptions
    this.letGo = letGo
  }

  /** Whether another host's change to its tables reaches this one now. */
  get isConfirmed(): boolean {
    for (const subscription of this.subscriptions) if (subscription.state() !== 'ready') return false
    return true
  }

  /** Calls `onReady` once another host's change to its tables reaches this one, or `onError` once one never can.
   *  Returns what stops waiting. */
  confirm(onReady: () => void, onError: (err: unknown) => void): () => void {
    return Watching.confirmAll([this], onReady, onError)
  }

  /** `confirm()` of all of `watchings` at once: `onReady` once all are confirmed, `onError` once one never can be. It
   *  holds no promise, so a caller that stops is let go of. */
  static confirmAll(watchings: Iterable<Watching>, onReady: () => void, onError: (err: unknown) => void): () => void {
    const waiting = [...watchings]
    const subscriptions = new Set<BackendSubscription>()
    for (const watching of waiting) for (const subscription of watching.subscriptions) subscriptions.add(subscription)
    const stops: (() => void)[] = []
    const stop = () => {
      for (const watching of waiting) watching.confirming.delete(stop)
      for (const stopFollowing of stops) stopFollowing()
    }
    let remaining = 0
    for (const subscription of subscriptions) {
      const state = subscription.state()
      if (state === 'ready') continue
      if (state === 'closed') {
        if (!subscription.failure) continue
        stop()
        onError(subscription.failure)
        return stop
      }
      remaining++
      const stopFollowing = subscription.onStateChange((state) => {
        if (state !== 'ready' && state !== 'closed') return
        // Once: a subscription lost and ready again isn't counted twice.
        stopFollowing()
        if (state === 'closed' && subscription.failure) {
          stop()
          onError(subscription.failure)
        } else if (--remaining === 0) {
          stop()
          onReady()
        }
      })
      stops.push(stopFollowing)
    }
    if (remaining === 0) onReady()
    else for (const watching of waiting) watching.confirming.add(stop)
    return stop
  }

  release(): void {
    if (this.isReleased) return
    this.isReleased = true
    for (const stop of this.confirming) stop()
    this.letGo()
  }
}

/** Adds `changes` to those of a table waiting to be sent; past `PRECISION_BUDGET`, any row of it may have changed. */
function enqueue(waiting: Change[], changes: Change[]): void {
  for (const change of changes) waiting.push(change)
  if (waiting.length > PRECISION_BUDGET) waiting.splice(0, waiting.length, ...coarsen(waiting))
}

/** What a message of `table` that may have been lost held: any change to its rows; on `*`, a schema change too. */
function lost(table: string): Change {
  return table === '*' ? SCHEMA_CHANGE : { table, kind: 'unknown' }
}

function pause(ms: number): Promise<void> {
  return new Promise((resolve) => unrefTimer(setTimeout(resolve, ms)))
}
