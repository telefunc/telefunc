export { ReplicaLease }

import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { RoomIncarnation } from '../common/protocol.js'
import { reportRoomError } from '../common/reportRoomError.js'
import { getRoomPlane } from '../../backend/plane.js'
import { eachInFlight } from '../store/inFlight.js'
import { checkIn, type RoomCheck } from '../store/checkIn.js'
import { holdViews, removeView } from '../store/lease.js'
import { RoomLease } from '../store/RoomLease.js'
import { evictMember } from '../store/members.js'
assertIsNotBrowser()

/** What holds the room open: a page's stub end, or what `RoomParts` holds it by. */
type View = { readonly id: string }

/** What this process hosts in a room incarnation under its lease: the members its
 *  handles join, the pages' views, and that of the parts open here (`RoomParts`). The
 *  heartbeat calls `checkIn()`, which renews the lease, then `maintain()`, which redoes
 *  what failed. */
class ReplicaLease {
  readonly lease = new RoomLease()
  private readonly incarnation: RoomIncarnation
  /** Each stub end's latest view write, from its attach or a rewrite, to the key it
   *  wrote, null if it failed; its removal comes after it. */
  private readonly views = new Map<View, Promise<string | null>>()
  /** A view write failed, or the lease hosting the views was lost:
   *  `maintain()` writes them again. */
  private viewsLost = false
  /** Members whose eviction failed: the lease would host them for as long as it lives. */
  private readonly unevicted = new Set<string>()
  private readonly onFailed: () => void

  /** `onFailed`: a write failed that `maintain()` redoes. */
  constructor({ incarnation, onFailed }: { incarnation: RoomIncarnation; onFailed: () => void }) {
    this.incarnation = incarnation
    this.onFailed = onFailed
  }

  /** Whether `maintain()` has something to redo. */
  get owes(): boolean {
    return this.viewsLost || this.unevicted.size > 0
  }

  /** The stub's page attached: its view is written. */
  hostView(end: View): void {
    this.views.set(end, viewKey(this.writeViews([end]), 0))
  }

  /** The stub's page detached: its view is removed, after its write. */
  async dropView(end: View): Promise<void> {
    const view = this.views.get(end)
    this.views.delete(end)
    try {
      const key = await view
      if (key) await removeView(getRoomPlane().call(), this.incarnation, key)
    } catch (error) {
      reportRoomError(error)
    }
  }

  /** `maintain()` evicts the member again, as `disconnected`. */
  evictLater(id: string): void {
    this.unevicted.add(id)
    this.onFailed()
  }

  /** Checks in with the room, which renews the lease and answers the cells `asked`. */
  async checkIn(asked: string[]): Promise<RoomCheck | null> {
    const { id, created } = this.lease
    const check = await checkIn(getRoomPlane().direct, this.incarnation, { id, created }, asked)
    if (check !== null && created && !check.kept) {
      this.lease.lost(id)
      this.viewsLost = true
    }
    return check
  }

  /** Evicts again whom it failed to; once the lease was lost, or a view write failed,
   *  writes every stub's view again in one write, after each one's earlier write. Each is
   *  taken as it starts, so a call beside one under way does neither twice. */
  async maintain(): Promise<void> {
    const ids = [...this.unevicted]
    this.unevicted.clear()
    await eachInFlight(ids, (id) => this.evictAgain(id))
    if (!this.viewsLost) return
    this.viewsLost = false
    const ends = [...this.views.keys()]
    if (ends.length === 0) return
    const keys = this.writeViewsAfter(Promise.all(this.views.values()), ends)
    ends.forEach((end, i) => this.views.set(end, viewKey(keys, i)))
    await keys
  }

  private async writeViewsAfter(earlier: Promise<unknown>, ends: View[]): Promise<string[]> {
    await earlier
    return this.writeViews(ends)
  }

  /** Where it fails, the lease that hosts them lapses, as nothing renews it any more. */
  async evictDisconnected(ids: readonly string[]): Promise<void> {
    const store = getRoomPlane().call()
    await eachInFlight(ids, (id) => this.evict(id, store))
  }

  private async evictAgain(id: string): Promise<void> {
    try {
      await this.evict(id)
    } catch (error) {
      this.evictLater(id)
      throw error
    }
  }

  private async evict(id: string, store = getRoomPlane().direct): Promise<void> {
    await evictMember(store, this.incarnation, { id }, { type: 'disconnected' })
  }

  /** The stub ends' views' keys, in order; none and the views lost if the write failed. */
  private async writeViews(ends: View[]): Promise<string[]> {
    try {
      return await holdViews(
        getRoomPlane().call(),
        this.incarnation,
        this.lease,
        ends.map((end) => end.id),
      )
    } catch (error) {
      this.viewsLost = true
      this.onFailed()
      reportRoomError(error)
      return []
    }
  }
}

async function viewKey(written: Promise<string[]>, i: number): Promise<string | null> {
  return (await written)[i] ?? null
}
