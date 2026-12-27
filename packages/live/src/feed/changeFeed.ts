export { ChangeFeed, Watching, enqueue }

import type { BroadcastTransport } from 'telefunc'
import {
  getBroadcastPlane,
  raceTimeout,
  transportBroadcastPlane,
  type BackendSubscription,
  type BroadcastPlane,
} from 'telefunc/__internal'
import { coarsen, PRECISION_BUDGET, SCHEMA_CHANGE, type Change } from '../core/vocabulary.js'
import { backoff } from '../util/backoff.js'

/** `Change.since` counts from when the message was sent: servers share no clock. */
type Message = { origin: string; changes: Change[] }

type Listening = {
  readonly subscription: BackendSubscription
  /** How many `Watching` hold it. */
  holders: number
  /** When it started, or last stopped being ready. */
  unconfirmedSince: number
  /** Since when each change to the table reached this host; `Infinity` while it isn't ready. */
  heardSince: number
  stopFollowing(): void
}

/** A message not through by then counts as lost: it's sent again (a duplicate only refetches twice). */
const PUBLISH_DEADLINE_MS = 10_000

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
  /** The tables whose last message was lost. */
  private readonly failing = new Set<string>()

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
    const listenings = new Set<Listening>()
    const held: [string, Listening][] = []
    for (const table of tables) {
      const listening = this.listening.get(table) ?? this.subscribe(table)
      if (table !== '*') {
        listening.holders++
        held.push([table, listening])
      }
      listenings.add(listening)
    }
    return new Watching(listenings, () => {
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
        await backoff(++lost)
      }
    }
    this.waiting.delete(table)
  }

  /** Logs that messages are lost, and that they get through again, once each: an outage loses one per table and try. */
  private failed(table: string, err: unknown): void {
    if (this.failing.size === 0)
      console.error(
        new Error("@telefunc/live: changes don't reach the other servers. They're sent again until they do.", {
          cause: err,
        }),
      )
    this.failing.add(table)
  }

  private succeeded(table: string): void {
    if (this.failing.delete(table) && this.failing.size === 0)
      console.log('@telefunc/live: changes reach the other servers again.')
  }

  /** Whether the message of `changes` got through by `PUBLISH_DEADLINE_MS`. */
  private async sent(table: string, changes: Change[]): Promise<boolean> {
    const message: Message = { origin: this.origin, changes: shifted(changes, -performance.now()) }
    try {
      const published = this.plane().publish(this.route(table), JSON.stringify(message))
      await raceTimeout(Promise.resolve(published), PUBLISH_DEADLINE_MS, () => {
        throw new Error(`${table}'s changes weren't published within ${PUBLISH_DEADLINE_MS / 1000} s.`)
      })
      this.succeeded(table)
      return true
    } catch (err) {
      this.failed(table, err)
      return false
    }
  }

  private subscribe(table: string): Listening {
    const subscription = this.plane().subscribe({
      route: this.route(table),
      listener: (payload) => {
        const message = JSON.parse(payload) as Message
        if (message.origin === this.origin) return
        // It took up to the deadline to arrive.
        this.onRemote(shifted(message.changes, performance.now() - PUBLISH_DEADLINE_MS))
      },
    })
    const unconfirmedSince = performance.now()
    // Closed at once, it failed: the next read subscribes again.
    if (subscription.state() === 'closed')
      return { subscription, holders: 0, unconfirmedSince, heardSince: Infinity, stopFollowing() {} }
    const listening: Listening = {
      subscription,
      holders: 0,
      unconfirmedSince,
      heardSince: subscription.state() === 'ready' ? unconfirmedSince : Infinity,
      stopFollowing: subscription.onStateChange((state) => {
        if (state === 'ready') {
          listening.heardSince = performance.now()
          return
        }
        listening.unconfirmedSince = performance.now()
        listening.heardSince = Infinity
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

  private route(table: string) {
    return { key: `@telefunc/live:${this.database}:${table}`, kind: 'text' } as const
  }
}

/** Tables listened to until `release()`. */
class Watching {
  private readonly listenings: Set<Listening>
  private readonly letGo: () => void
  private isReleased = false

  constructor(listenings: Set<Listening>, letGo: () => void) {
    this.listenings = listenings
    this.letGo = letGo
  }

  /** Whether another host's change to its tables reaches this one now. */
  get isConfirmed(): boolean {
    return this.unconfirmedSince === Infinity
  }

  /** Since when another host's change to one of its tables may not reach this one; `Infinity` once each does. */
  get unconfirmedSince(): number {
    let since = Infinity
    for (const listening of this.listenings)
      if (listening.subscription.state() !== 'ready') since = Math.min(since, listening.unconfirmedSince)
    return since
  }

  /** Whether every change another host made to its tables after `time` reached this one. */
  heardSince(time: number): boolean {
    return [...this.listenings].every((listening) => listening.heardSince <= time)
  }

  /** Calls `onReady` once each subscription of `watchings`' tables finished the start it's making now (a change to its
   *  table reached this host from then on), or `onError` once one of them failed. Returns what stops waiting: it holds
   *  no promise, so a caller that stops is let go of. */
  static confirmAll(watchings: Iterable<Watching>, onReady: () => void, onError: (err: unknown) => void): () => void {
    const subscriptions = new Set<BackendSubscription>()
    for (const watching of watchings)
      for (const listening of watching.listenings) subscriptions.add(listening.subscription)
    const stops: (() => void)[] = []
    const stop = () => {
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
    return stop
  }

  release(): void {
    if (this.isReleased) return
    this.isReleased = true
    this.letGo()
  }
}

/** Adds `changes` to those `waiting`; past `PRECISION_BUDGET`, any row of their tables may have changed. */
function enqueue(waiting: Change[], changes: Change[]): void {
  for (const change of changes) waiting.push(change)
  if (waiting.length > PRECISION_BUDGET) waiting.splice(0, waiting.length, ...coarsen(waiting))
}

/** `changes`, with `by` added to each `Change.since`. */
function shifted(changes: Change[], by: number): Change[] {
  return changes.map((change) => (change.since === undefined ? change : { ...change, since: change.since + by }))
}

/** What a message of `table` that may have been lost held: any change to its rows; on `*`, a schema change too. */
function lost(table: string): Change {
  return table === '*' ? SCHEMA_CHANGE : { table, kind: 'unknown' }
}
