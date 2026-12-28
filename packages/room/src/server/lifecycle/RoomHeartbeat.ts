export { RoomHeartbeat }

import { getRoomPlane } from '../../backend/plane.js'
import { unrefTimer } from 'telefunc/__internal'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { RoomModel } from '../../shared/RoomModel.js'
import { ROOM_HEARTBEAT_INTERVAL_MS } from '../common/constants.js'
import type { DemandExchange } from '../lanes/DemandExchange.js'
import { sweepLapsedRoomsSoon } from '../store/directory.js'
import { reportRoomError } from '../common/reportRoomError.js'
import type { RoomCheck } from '../store/checkIn.js'
import { allSettledOrThrow } from '../store/inFlight.js'
import { reapLeases } from '../store/lease.js'
import { maintainHold } from './hold.js'
import type { RoomIncarnation } from '../common/protocol.js'
import { dropReplacedMetaGenerations } from '../store/meta.js'
import type { AuthoritySync } from './AuthoritySync.js'
import type { RoomHosting } from './RoomHosting.js'
import type { LanePlan } from '../lanes/LanePlan.js'
assertIsNotBrowser()

type RoomHeartbeatOptions = {
  /** What this server checks in with, and redoes where it failed. */
  hosting: RoomHosting
  incarnation: RoomIncarnation
  model: RoomModel
  lanePlan: LanePlan
  /** Renews what this process told of its demand. */
  demandExchange: DemandExchange
  authority: AuthoritySync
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

  private readonly hosting: RoomHosting
  private readonly incarnation: RoomIncarnation
  private readonly model: RoomModel
  private readonly lanePlan: LanePlan
  private readonly demandExchange: DemandExchange
  private readonly authority: AuthoritySync

  constructor({ hosting, incarnation, model, lanePlan, demandExchange, authority }: RoomHeartbeatOptions) {
    this.hosting = hosting
    this.incarnation = incarnation
    this.model = model
    this.lanePlan = lanePlan
    this.demandExchange = demandExchange
    this.authority = authority
  }

  /** Starts or stops the heartbeat by what this process is to the room now. */
  update(): void {
    const { reporting } = this.demandExchange.outgoingDemand
    const on = !this.model.closed && (this.lanePlan.observing || this.lanePlan.ownsInbox || reporting)
    if (on && !this.timer) {
      this.beatEvery(getRoomPlane().checkInMs)
    } else if (!on && this.timer) {
      clearInterval(this.timer)
      this.timer = null
    }
  }

  /** What failed is tried again every `ROOM_HEARTBEAT_INTERVAL_MS`, until a beat leaves nothing to redo. */
  sooner(): void {
    if (this.timer) this.beatEvery(ROOM_HEARTBEAT_INTERVAL_MS)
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
    if (this.timer && !this.hosting.owes) this.beatEvery(getRoomPlane().checkInMs)
  }

  private async tick(): Promise<void> {
    if (this.ticking) return
    this.ticking = true
    sweepLapsedRoomsSoon()
    try {
      await allSettledOrThrow([this.demandExchange.renew(), this.checkIn()])
    } finally {
      this.ticking = false
    }
  }

  /** At each beat, and once a lane that was lost delivers again: this server's lease may
   *  have lapsed meanwhile, and what the lane dropped is found as any lost event is. */
  async checkIn(): Promise<void> {
    if (this.model.closed) return
    const before = this.authority.coveredSeq
    const check = await this.hosting.checkIn()
    if (check === null) {
      // Reads that the room closed.
      await this.authority.reconcileMeta(getRoomPlane().direct)
      return
    }
    await allSettledOrThrow([this.hosting.maintain(), this.act(check, before)])
  }

  /** The view covered the control lane up to `before` as the check-in was sent. */
  private async act(check: RoomCheck, before: number): Promise<void> {
    await Promise.all([this.authority.checkMeta(check.metaSeq), this.dropMeta(check), this.reap(check)])
    // Both read what the reap left.
    await Promise.all([this.authority.checkCoverage(check.controlSeq, before), maintainHold(this.incarnation, check)])
  }

  /** What a server that stopped after a replace left. */
  private async dropMeta({ metaDropPending }: RoomCheck): Promise<void> {
    if (!metaDropPending) return
    await getRoomPlane().call((store) => dropReplacedMetaGenerations(store, this.incarnation))
  }

  /** What servers that stopped hosted. */
  private async reap({ lapsed }: RoomCheck): Promise<void> {
    await getRoomPlane().call((store) => reapLeases(store, this.incarnation, lapsed))
  }
}
