export { Hosts }

import type { BroadcastTransport } from 'telefunc'
import { hostLocal } from 'telefunc/__internal'
import type { Catalog } from '../core/catalog.js'
import { ANY_TABLE, type Change } from '../core/vocabulary.js'
import { ChangeFeed, type Watching } from '../feed/changeFeed.js'
import type { ReadShape } from '../match/readShape.js'
import { Router } from '../match/router.js'
import { withoutCurrentQuery } from './liveQuery.js'
import type { Schema } from './schema.js'
import { SharedReads } from './sharedReads.js'
import { Snapshot } from './snapshot.js'

/** A host's part of a database: one per process, one per session Durable Object on Cloudflare. What a host does on
 *  I/O, it does itself: workerd lets no Durable Object use the I/O of another (the WebSocket a stale signal goes out
 *  on), and a load another one started never settles once that one is reset. */
type Host = {
  /** Its live reads. */
  router: Router
  /** The reads running that others join. */
  shared: SharedReads
  /** Those of its open transactions (`Snapshot`): weakly, as a connection that breaks ends none. */
  snapshots: Set<WeakRef<Snapshot>>
  feed: ChangeFeed | undefined
  /** The catalog it loads, the generation it started in, and whether the connection loading it had the settings
   *  sessions start with. */
  loadingCatalog:
    | { generation: number; catalog: Promise<Catalog>; asSessionsStart: boolean; awaitsPool: boolean }
    | undefined
}

/** Tells the live reads of a database of its changes: those of this host, and through its feed those of the others. */
class Hosts {
  private readonly schema: Schema
  private readonly transport: BroadcastTransport | undefined
  private readonly channel: () => string
  private readonly key = Symbol('@telefunc/live host')

  /** `channel`: the name the database's changes go to the other hosts under, once the catalog loaded. */
  constructor(schema: Schema, transport: BroadcastTransport | undefined, channel: () => string) {
    this.schema = schema
    this.transport = transport
    this.channel = channel
  }

  current(): Host {
    return hostLocal(this.key, () => ({
      router: new Router(),
      shared: new SharedReads(),
      snapshots: new Set(),
      feed: undefined,
      loadingCatalog: undefined,
    }))
  }

  /** A transaction of this host took its snapshot. */
  takeSnapshot(): Snapshot {
    const { snapshots } = this.current()
    const snapshot = new Snapshot(() => snapshots.delete(ref))
    const ref = new WeakRef(snapshot)
    snapshots.add(ref)
    return snapshot
  }

  /** `committed`: changes a connection of this host committed; `generation`: of the oldest schema one was planned
   *  with. */
  announce(committed: Change[], generation: number): void {
    if (committed.length === 0) return
    let changes = committed
    // The schema changed before they committed: their tables may be others now, which the reads made since watch.
    if (generation !== this.schema.generation)
      changes = [ANY_TABLE, ...committed.filter((change) => change.kind === 'schema')]
    const host = this.current()
    this.changed(host, changes)
    this.feedOf(host).publish(changes)
  }

  /** What listens to the other hosts' changes to the tables `shape` reads, on each call (`ChangeFeed.watch()`): a
   *  row's change goes to its table only, a change to any row of any table to `*`. */
  listenerOf(shape: ReadShape): () => Watching {
    const channels = new Set(['*', ...this.tablesOf(shape)])
    const feed = this.feedOf(this.current())
    return () => withoutCurrentQuery(() => feed.watch(channels))
  }

  private tablesOf({ aliases, alsoReads }: ReadShape): Iterable<string> {
    if (alsoReads === 'all') return this.schema.loaded().catalog.tables.keys()
    return [...aliases.map((alias) => alias.table.id), ...alsoReads]
  }

  private feedOf(host: Host): ChangeFeed {
    host.feed ??= new ChangeFeed(this.transport, this.channel(), (changes) => this.changed(host, changes))
    return host.feed
  }

  /** A schema change, whoever made it, makes this host load the catalog again. */
  private changed(host: Host, changes: Change[]): void {
    if (changes.some((change) => change.kind === 'schema')) this.schema.forget()
    host.router.route(changes)
    for (const ref of host.snapshots) {
      const snapshot = ref.deref()
      if (snapshot) snapshot.miss(changes)
      else host.snapshots.delete(ref)
    }
  }
}
