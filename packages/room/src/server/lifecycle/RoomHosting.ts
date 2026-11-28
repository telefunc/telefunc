export { RoomHosting }

import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { RoomIncarnation } from '../protocol.js'
import { reportRoomError } from '../reportRoomError.js'
import { getRoomPlane } from '../../backend/plane.js'
import { eachInFlight } from '../store/inFlight.js'
import { holdViews, removeView, renewLease } from '../store/lease.js'
import { RoomLease } from '../store/RoomLease.js'
import { evictMember } from '../store/members.js'
import type { RoomStub } from '../RoomStub.js'
assertIsNotBrowser()

/** What this process hosts in a room incarnation under its lease: the members its handles join and the pages' views.
 *  The heartbeat calls `maintain()`, which renews the lease and redoes what failed. */
class RoomHosting {
  readonly lease = new RoomLease()
  private readonly incarnation: RoomIncarnation
  /** Each stub's latest view write, from its attach or a rewrite, to the key it wrote, null if it failed; its removal
   *  comes after it. */
  private readonly views = new Map<RoomStub, Promise<string | null>>()
  /** A view write failed, or the lease hosting the views was lost: `maintain()` writes them again. */
  private viewsLost = false
  /** Members whose eviction failed: the lease would host them for as long as it lives. */
  private readonly unevicted = new Set<string>()

  constructor({ incarnation }: { incarnation: RoomIncarnation }) {
    this.incarnation = incarnation
  }

  /** The stub's page attached: its view is written. */
  hostView(stub: RoomStub): void {
    this.views.set(stub, viewKey(this.writeViews([stub]), 0))
  }

  /** The stub's page detached: its view is removed, after its write. */
  async dropView(stub: RoomStub): Promise<void> {
    const view = this.views.get(stub)
    this.views.delete(stub)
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

  /** Renews the lease and evicts again whom it failed to; once the lease was lost, or a view write failed, writes every
   *  stub's view again in one write, after each one's earlier write. */
  async maintain(): Promise<void> {
    await Promise.all([this.renewOrMarkViewsLost(), eachInFlight(this.unevicted, (id) => this.evictAgain(id))])
    if (!this.viewsLost) return
    this.viewsLost = false
    const stubs = [...this.views.keys()]
    if (stubs.length === 0) return
    const keys = this.writeViewsAfter(Promise.all(this.views.values()), stubs)
    stubs.forEach((stub, i) => this.views.set(stub, viewKey(keys, i)))
    await keys
  }

  private async writeViewsAfter(earlier: Promise<unknown>, stubs: RoomStub[]): Promise<(string | null)[]> {
    await earlier
    return this.writeViews(stubs)
  }

  private async renewOrMarkViewsLost(): Promise<void> {
    if (!(await renewLease(getRoomPlane().direct, this.incarnation, this.lease))) this.viewsLost = true
  }

  private async evictAgain(id: string): Promise<void> {
    await getRoomPlane().call((store) => evictMember(store, this.incarnation, id, { type: 'disconnected' }))
    this.unevicted.delete(id)
  }

  /** The stubs' views' keys, in order; each null and the views lost if the write failed. */
  private async writeViews(stubs: RoomStub[]): Promise<(string | null)[]> {
    try {
      const keys = await holdViews(
        getRoomPlane().direct,
        this.incarnation,
        this.lease,
        stubs.map((stub) => stub.end.id),
      )
      return stubs.map((_, i) => keys[i] ?? null)
    } catch (error) {
      this.viewsLost = true
      reportRoomError(error)
      return stubs.map(() => null)
    }
  }
}

async function viewKey(written: Promise<(string | null)[]>, i: number): Promise<string | null> {
  return (await written)[i] ?? null
}
