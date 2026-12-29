export { RoomHeartbeat }

import { getRoomPlane } from '../../backend/plane.js'
import { unrefTimer, type Outage } from 'telefunc/__internal'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { RoomModel } from '../../shared/RoomModel.js'
import { ROOM_HEARTBEAT_INTERVAL_MS } from '../common/constants.js'
import type { DemandExchange } from '../lanes/DemandExchange.js'
import { sweepLapsedRoomsSoon } from '../store/directory.js'
import { reportRoomError } from '../common/reportRoomError.js'
import { allSettledOrThrow } from '../store/inFlight.js'
import { HOST_CELL_KEY } from '../store/cells.js'
import { hostRecordIn } from '../store/host.js'
import { partRecordIn } from '../store/part.js'
import { reapLeases } from '../store/lease.js'
import { maintainHold } from './hold.js'
import type { RoomIncarnation } from '../common/protocol.js'
import type { AuthoritySync } from './AuthoritySync.js'
import type { RoomHost } from './RoomHost.js'
import type { RoomParts } from './RoomParts.js'
import type { ReplicaLease } from './ReplicaLease.js'
import type { LanePlan } from '../lanes/LanePlan.js'
assertIsNotBrowser()

type RoomHeartbeatOptions = {
  /** What this server checks in with, and redoes where it failed. */
  replicaLease: ReplicaLease
  /** Told who runs the room's host, where this server has a part in it. */
  host: RoomHost
  /** Told who hosts each part of the room open here. */
  parts: RoomParts
  incarnation: RoomIncarnation
  model: RoomModel
  lanePlan: LanePlan
  /** Renews what this process told of its demand. */
  demandExchange: DemandExchange
  authority: AuthoritySync
  /** While messages are held for what a check-in finds, with every lane back. */
  held: () => Outage | undefined
}

/** Graceful departures use events; the heartbeat checks in with the room, which renews
 *  this server's lease, and tells its demand again. A check-in is one call: only what it
 *  finds is acted on, as what this server missed, or what one that crashed left. It runs
 *  while the room is open and this process observes it, owns an inbox, or reports demand. */
class RoomHeartbeat {
  private timer: ReturnType<typeof setInterval> | null = null
  /** The time between two of its beats. */
  private every = 0
  /** A slow backend must not pile up overlapping ticks. */
  private ticking = false
  /** Whether something of the last check-in failed that no beat waits for. */
  private unfinished = false
  private retry: ReturnType<typeof setTimeout> | null = null

  constructor(private readonly options: RoomHeartbeatOptions) {}

  /** Starts or stops the heartbeat by what this process is to the room now. */
  update(): void {
    const { demandExchange, model, lanePlan } = this.options
    const { reporting } = demandExchange.outgoingDemand
    const on = !model.closed && (lanePlan.observing || lanePlan.ownsInbox || reporting)
    if (on && !this.timer) {
      this.beatEvery(getRoomPlane().checkInMs)
    } else if (!on && this.timer) {
      clearInterval(this.timer)
      this.timer = null
    }
  }

  /** What failed is tried again every `ROOM_HEARTBEAT_INTERVAL_MS`, until a beat leaves nothing to redo.
   *  While messages are held for it, it goes again as soon as a send would. */
  sooner(): void {
    if (this.timer) this.beatEvery(ROOM_HEARTBEAT_INTERVAL_MS)
    const outage = this.options.held()
    if (outage === undefined || this.retry !== null) return
    const again = () => {
      this.retry = null
      if (this.options.held() !== undefined) void this.checkInNow()
    }
    this.retry = unrefTimer(setTimeout(again, outage.nextDelay()))
  }

  private beatEvery(ms: number): void {
    if (this.timer) {
      if (this.every === ms) return
      clearInterval(this.timer)
    }
    this.every = ms
    this.timer = unrefTimer(setInterval(() => void this.beat(), ms))
  }

  private async beat(): Promise<void> {
    try {
      await this.tick()
    } catch (error) {
      reportRoomError(error)
      return this.sooner()
    }
    const { replicaLease, demandExchange } = this.options
    if (replicaLease.owes || demandExchange.owes || this.unfinished) return
    if (this.timer) this.beatEvery(getRoomPlane().checkInMs)
  }

  /** A check-in between two beats: one that fails is tried again as a beat is. */
  async checkInNow(): Promise<void> {
    try {
      await this.checkIn()
    } catch (error) {
      reportRoomError(error)
      this.sooner()
    }
  }

  private async tick(): Promise<void> {
    if (this.ticking) return
    this.ticking = true
    sweepLapsedRoomsSoon()
    try {
      await allSettledOrThrow([this.options.demandExchange.renew(), this.checkIn({ beat: true })])
    } finally {
      this.ticking = false
    }
  }

  /** At each beat, once the control lane delivers, for the first time or again after a
   *  loss, and once a lane ended: what committed before the lane delivered is found as any
   *  lost event is, and this server's lease may have lapsed meanwhile. Only a beat maintains
   *  the hold: who just came back to a room past its close still has to hold it. */
  private async checkIn(opts?: { beat: boolean }): Promise<void> {
    const { model, authority, host, replicaLease, incarnation } = this.options
    if (model.closed) return
    const before = authority.coveredSeq
    const asksHost = host.isKnown
    const parts = this.options.parts.known
    const asked = parts.map(({ cellKey }) => cellKey)
    if (asksHost) asked.push(HOST_CELL_KEY)
    const check = await replicaLease.checkIn(asked)
    if (check === null) {
      authority.roomClosed()
      return
    }
    // Beside the beats, which renew the lease: the roster read, and the removal of all a stopped
    // server hosted, can outlast several.
    const beside = [
      authority.checkCoverage(check.controlSeq, before),
      getRoomPlane().call((store) => reapLeases(store, incarnation, check.lapsed)),
      replicaLease.maintain(),
    ]
    void this.finish(beside)
    // After the coverage, which finds a failover: a record of before it counts as newer then
    if (asksHost) host.told(hostRecordIn(check.cells.get(HOST_CELL_KEY)))
    for (const part of parts) part.told(partRecordIn(check.cells.get(part.cellKey)))
    const work = [authority.checkMeta(check.metaSeq)]
    if (opts?.beat) work.push(maintainHold(incarnation, check))
    await allSettledOrThrow(work)
  }

  private async finish(beside: Promise<unknown>[]): Promise<void> {
    try {
      await allSettledOrThrow(beside)
      this.unfinished = false
    } catch (error) {
      reportRoomError(error)
      this.unfinished = true
      this.sooner()
    }
  }
}
