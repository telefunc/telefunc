export { RoomHost }

import { handleCallbackBug } from 'telefunc/__internal'
import { getRoomPlane } from '../../backend/plane.js'
import type { HostRecord } from '../../shared/protocol.js'
import { assert } from '../../utils/assert.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import { reportRoomError } from '../common/reportRoomError.js'
import type { RoomHandle } from '../RoomHandle.js'
import { releaseHost, takeHost } from '../store/host.js'
import { readMembersById } from '../store/roster.js'
import { HostRun, type RunHost } from './HostRun.js'
import { HostSlot } from './HostSlot.js'
assertIsNotBrowser()

/** A `Room.host()` call: the handle it was made with, and what it runs. */
type HostCall = { handle: RoomHandle; run: RunHost }

/** This server's part in running the room's host, once `Room.host()` was called here. */
class RoomHost extends HostSlot<HostRecord, HostRun> {
  /** The newest `Room.host()` call here, while this server stands by. */
  private standingBy: HostCall | null = null

  /** Whether this server knows of a host, so that its check-ins ask who runs it. */
  get isKnown(): boolean {
    return this.record !== null
  }

  /** The claim of the run a private message to member `id` goes to, null for anyone but
   *  the host. */
  claimOf(id: string): string | null {
    if (id !== this.replica.incarnation.inc) return null
    return this.record?.holder?.claim ?? null
  }

  /** `Room.host()`: resolves once the host is known, and its run started if it is here. */
  async standBy(handle: RoomHandle, run: RunHost): Promise<void> {
    const isFirst = this.standingBy === null
    this.standFor({ handle, run })
    try {
      if (this.taking !== null) await this.taking
      else if (this.run === null && (isFirst || this.isVacant)) await this.take(null)
    } catch (error) {
      if (this.isFor(handle)) this.withdraw()
      throw error
    }
  }

  /** Whether this server stands by for the handle. */
  isFor(handle: RoomHandle): boolean {
    return this.standingBy?.handle === handle
  }

  /** A page or a participant here left. With the last one, this server stands by no more,
   *  unless the newest call's handle never had one: that call is still under way, or it is
   *  a worker's without pages. */
  someoneLeft(): void {
    if (this.standingBy?.handle.wasHeld && !this.replica.isHeld) this.withdraw()
  }

  override told(record: HostRecord | null): void {
    // An event tells of a change, so what was sent before any run was known here went to a
    // run that ended.
    if (!this.isKnown) this.replica.hostRunEnded()
    super.told(record)
  }

  /** The store refused a write that requires `claim`. */
  runEnded(claim: string): void {
    const { record } = this
    if (record?.holder?.claim === claim) this.told({ ...record, holder: null })
  }

  /** `host.leave()`, by the run that holds `claim`: another server takes over, and this one
   *  stands by again with its next `Room.host()`. */
  async handOver(claim: string | null): Promise<void> {
    if (claim === null || this.run?.claim !== claim) return
    this.withdraw()
    await this.release(claim)
  }

  /** The room closed. */
  close(): void {
    this.withdraw()
    this.endRun()
  }

  protected get standsBy(): boolean {
    return this.standingBy !== null
  }

  protected newRun(): HostRun {
    assert(this.standingBy !== null)
    return new HostRun(this.replica, this.standingBy.run)
  }

  protected async takeFor(run: HostRun, gone: string | null): Promise<HostRecord> {
    const { incarnation } = this.replica
    // Before it takes the host: a message to the host waits here until the app listens.
    await this.replica.openInbox(incarnation.inc)
    const { signs, direct } = getRoomPlane()
    const taker = { claim: run.claim, server: signs?.server ?? null, gone }
    const record = await getRoomPlane().call((store) => takeHost(store, incarnation, this.lease, taker))
    // Read once it holds the host, as the run before it can save nothing more.
    if (record.holder?.claim === run.claim && record.turn > 1) {
      const [saved] = await readMembersById(direct, incarnation, [incarnation.inc])
      run.saved = saved
    }
    return record
  }

  protected releaseClaim(claim: string): Promise<HostRecord | null> {
    return getRoomPlane().call((store) => releaseHost(store, this.replica.incarnation, claim))
  }

  protected heard({ joinedAt, holder }: HostRecord, before: HostRecord | null): void {
    this.replica.hostJoined(joinedAt)
    const ended = before?.holder?.claim
    if (ended !== undefined && ended !== holder?.claim) this.replica.hostRunEnded()
  }

  protected override follow(): void {
    const holder = this.record?.holder
    // Its run failed, and so did its release.
    const isLeftOver = !this.standsBy && this.run === null && this.taking === null && this.isHeldHere
    if (holder && isLeftOver && !this.replica.model.closed) void this.release(holder.claim).catch(reportRoomError)
    else super.follow()
  }

  protected begin(run: HostRun): void {
    void this.play(run)
  }

  protected end(run: HostRun): void {
    run.end()
  }

  private async play(run: HostRun): Promise<void> {
    try {
      await run.start()
    } catch (error) {
      handleCallbackBug(error)
      if (this.run !== run) return
      this.withdraw()
      this.endRun()
      await this.release(run.claim).catch(reportRoomError)
    }
  }

  private withdraw(): void {
    this.watch(undefined)
    this.standFor(null)
  }

  private standFor(call: HostCall | null): void {
    const before = this.standingBy
    this.standingBy = call
    if (call !== null) this.replica.handleChanged(call.handle)
    if (before !== null) this.replica.handleChanged(before.handle)
  }
}
