export { RoomHosting }

import type { ServerBroadcastEnd } from 'telefunc/__internal'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { RoomIncarnation } from '../common/protocol.js'
import { reportRoomError } from '../common/reportRoomError.js'
import { getRoomPlane } from '../../backend/plane.js'
import { eachInFlight } from '../store/inFlight.js'
import { holdViews, removeView, renewLease } from '../store/lease.js'
import { RoomLease } from '../store/RoomLease.js'
import { evictMember } from '../store/members.js'
assertIsNotBrowser()

/** What this process hosts in a room incarnation under its lease: the members its
 *  handles join and the pages' views. The heartbeat calls `maintain()`, which
 *  renews the lease and redoes what failed. */
class RoomHosting {
  readonly lease = new RoomLease()
  private readonly incarnation: RoomIncarnation
  /** Each stub end's latest view write, from its attach or a rewrite, to the key it
   *  wrote, null if it failed; its removal comes after it. */
  private readonly views = new Map<ServerBroadcastEnd, Promise<string | null>>()
  /** A view write failed, or the lease hosting the views was lost:
   *  `maintain()` writes them again. */
  private viewsLost = false
  /** Members whose eviction failed: the lease would host them for as long as it lives. */
  private readonly unevicted = new Set<string>()

  constructor({ incarnation }: { incarnation: RoomIncarnation }) {
    this.incarnation = incarnation
  }

  /** The stub's page attached: its view is written. */
  hostView(end: ServerBroadcastEnd): void {
    this.views.set(end, viewKey(this.writeViews([end]), 0))
  }

  /** The stub's page detached: its view is removed, after its write. */
  async dropView(end: ServerBroadcastEnd): Promise<void> {
    const view = this.views.get(end)
    this.views.delete(end)
    try {
      const key = await view
      if (key) await removeView(getRoomPlane().direct, this.incarnation, key)
    } catch (error) {
      reportRoomError(error)
    }
  }

  /** `maintain()` evicts the member again, as `disconnected`. */
  evictLater(id: string): void {
    this.unevicted.add(id)
  }

  /** Renews the lease and evicts again whom it failed to; once the lease was
   *  lost, or a view write failed, writes every stub's view again in one
   *  write, after each one's earlier write. */
  async maintain(): Promise<void> {
    await Promise.all([this.renewOrMarkViewsLost(), eachInFlight(this.unevicted, (id) => this.evictAgain(id))])
    if (!this.viewsLost) return
    this.viewsLost = false
    const ends = [...this.views.keys()]
    if (ends.length === 0) return
    const keys = this.writeViewsAfter(Promise.all(this.views.values()), ends)
    ends.forEach((end, i) => this.views.set(end, viewKey(keys, i)))
    await keys
  }

  private async writeViewsAfter(earlier: Promise<unknown>, ends: ServerBroadcastEnd[]): Promise<string[]> {
    await earlier
    return this.writeViews(ends)
  }

  private async renewOrMarkViewsLost(): Promise<void> {
    if (!(await renewLease(getRoomPlane().direct, this.incarnation, this.lease))) {
      this.viewsLost = true
    }
  }

  /** Where it fails, the lease that hosts them lapses, as nothing renews it any more. */
  async evictDisconnected(ids: readonly string[]): Promise<void> {
    await eachInFlight(ids, (id) => this.evict(id))
  }

  private async evictAgain(id: string): Promise<void> {
    await this.evict(id)
    this.unevicted.delete(id)
  }

  private async evict(id: string): Promise<void> {
    await getRoomPlane().call((store) => evictMember(store, this.incarnation, { id }, { type: 'disconnected' }))
  }

  /** The stub ends' views' keys, in order; none and the views lost if the write failed. */
  private async writeViews(ends: ServerBroadcastEnd[]): Promise<string[]> {
    try {
      return await holdViews(
        getRoomPlane().direct,
        this.incarnation,
        this.lease,
        ends.map((end) => end.id),
      )
    } catch (error) {
      this.viewsLost = true
      reportRoomError(error)
      return []
    }
  }
}

async function viewKey(written: Promise<string[]>, i: number): Promise<string | null> {
  return (await written)[i] ?? null
}
