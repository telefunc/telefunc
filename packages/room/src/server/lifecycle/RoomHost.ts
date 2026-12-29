export { RoomHost }

import { handleCallbackBug } from 'telefunc/__internal'
import { getRoomPlane } from '../../backend/plane.js'
import type { HostRecord, MemberSnapshot } from '../../shared/protocol.js'
import { assert } from '../../utils/assert.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import { reportRoomError } from '../common/reportRoomError.js'
import type { RoomHandle } from '../RoomHandle.js'
import type { RoomReplica } from '../RoomReplica.js'
import { releaseHost, takeHost } from '../store/host.js'
import type { RoomLease } from '../store/RoomLease.js'
import { readMembersById } from '../store/roster.js'
import { HostRun, type RunHost } from './HostRun.js'
assertIsNotBrowser()

type RoomHostOptions = {
  replica: RoomReplica
  /** What its runs are held under. */
  lease: RoomLease
  /** Taking the host or letting go of it failed: the next check-in does it again. */
  onFailed: () => void
}

/** A `Room.host()` call: the handle it was made with, and what it runs. */
type HostCall = { handle: RoomHandle; run: RunHost }

/** This server's part in running the room's host. Once `Room.host()` was called here it stands
 *  by, and takes the host where nobody runs it. The store decides who does: a server that is
 *  wrongly held for gone costs a handover. */
class RoomHost {
  private readonly replica: RoomReplica
  private readonly lease: RoomLease
  private readonly onFailed: () => void
  /** The newest `Room.host()` call here, while this server stands by. */
  private standingBy: HostCall | null = null
  /** The newest record heard of, by an event, a check-in or this server's own operation. */
  private record: HostRecord | null = null
  /** The run here, once it holds the host. */
  private run: HostRun | null = null
  private taking: Promise<void> | null = null
  private watched: { server: string; stop: () => void } | null = null

  constructor({ replica, lease, onFailed }: RoomHostOptions) {
    this.replica = replica
    this.lease = lease
    this.onFailed = onFailed
  }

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
      if (this.standsBy(handle)) this.withdraw()
      throw error
    }
  }

  standsBy(handle: RoomHandle): boolean {
    return this.standingBy?.handle === handle
  }

  /** A page or a participant here left. With the last one, this server stands by no more,
   *  unless the newest call's handle never had one: that call is still under way, or it is
   *  a worker's without pages. */
  someoneLeft(): void {
    if (this.standingBy?.handle.wasHeld && !this.replica.isHeld) this.withdraw()
  }

  /** The host is as `record` says, unless a newer record was heard of; null before its first run. */
  told(record: HostRecord | null): void {
    // An event tells of a change, so what was sent before any run was known here went to a
    // run that ended.
    if (!this.isKnown) this.replica.hostRunEnded()
    this.hear(record)
    this.follow()
  }

  /** The store refused a write that requires `claim`. */
  runEnded(claim: string): void {
    const { record } = this
    if (record?.holder?.claim === claim) this.told({ ...record, holder: null })
  }

  /** A failover rewound the store, and the host's turns with it: whatever it says next is newer. */
  rewound(): void {
    if (this.record !== null) this.record = { ...this.record, turn: 0 }
  }

  /** The server of the run that holds `claim` seems gone: it missed its signs of life, or no
   *  subscription heard a message to it. */
  holderGone(claim: string): void {
    if (this.standingBy === null || this.run !== null || this.taking !== null) return
    if (this.record?.holder?.claim === claim) void this.take(claim).catch(reportRoomError)
  }

  /** `host.leave()`, by the run that holds `claim`: another server takes over, and this one
   *  stands by again with its next `Room.host()`. */
  async handOver(claim: string | null): Promise<void> {
    if (claim === null || this.run?.claim !== claim) return
    this.withdraw()
    await this.release(claim)
  }

  /** The room closed, or this server's view of it ended. */
  close(): void {
    this.withdraw()
    this.endRun()
  }

  /** Another server takes over, where the store holds the host for this one, which runs nothing. */
  async letGo(): Promise<void> {
    const holder = this.record?.holder
    if (holder && this.isHeldHere) await this.release(holder.claim)
  }

  private get isHeldHere(): boolean {
    return this.record?.holder?.lease === this.lease.id
  }

  /** Nobody runs it elsewhere. */
  private get isVacant(): boolean {
    return !this.record?.holder || this.isHeldHere
  }

  private hear(record: HostRecord | null): void {
    if (record === null || this.replica.model.closed || !isNewer(record, this.record)) return
    const ended = this.record?.holder?.claim
    const claim = record.holder?.claim
    this.record = record
    this.replica.hostJoined(record.joinedAt)
    if (ended !== undefined && ended !== claim) this.replica.hostRunEnded()
    if (this.run !== null && this.run.claim !== claim) this.endRun()
  }

  /** Does what the record asks of this server: take the host, let go of it, or watch the
   *  server that runs it. */
  private follow(): void {
    if (this.replica.model.closed || this.taking !== null) return
    if (this.run !== null) return this.watch(undefined)
    // Not standing by, its run failed, and so did its release.
    if (this.standingBy === null) return void this.letGo().catch(reportRoomError)
    if (this.isVacant) void this.take(null).catch(reportRoomError)
    else this.watch(this.record?.holder?.server)
  }

  private watch(server: string | undefined): void {
    if (this.watched?.server === server) return
    this.watched?.stop()
    this.watched = null
    const { signs } = getRoomPlane()
    if (server === undefined || signs === undefined) return
    const stop = signs.watch(server, () => {
      const claim = this.record?.holder?.claim
      if (claim !== undefined) this.holderGone(claim)
    })
    this.watched = { server, stop }
  }

  private take(gone: string | null): Promise<void> {
    this.taking ??= this.takeOnce(gone)
    return this.taking
  }

  private async takeOnce(gone: string | null): Promise<void> {
    assert(this.standingBy !== null)
    const run = new HostRun(this.replica, this.standingBy.run)
    try {
      const { incarnation, model } = this.replica
      // Before it takes the host: a message to the host waits here until the app listens.
      await this.replica.openInbox(incarnation.inc)
      const server = getRoomPlane().signs?.server ?? null
      const taker = { claim: run.claim, server, gone }
      const record = await getRoomPlane().call((store) => takeHost(store, incarnation, this.lease, taker))
      this.hear(record)
      let saved: MemberSnapshot | undefined
      // Read once it holds the host, as the run before it can save nothing more.
      if (record.holder?.claim === run.claim && record.turn > 1) {
        const [host] = await readMembersById(getRoomPlane().direct, incarnation, [incarnation.inc])
        saved = host
      }
      if (!model.closed && this.record?.holder?.claim === run.claim) {
        this.run = run
        void this.play(run, saved)
      }
    } catch (error) {
      this.onFailed()
      throw error
    } finally {
      this.taking = null
      if (this.run !== run) run.end()
    }
    this.follow()
  }

  private async play(run: HostRun, saved: MemberSnapshot | undefined): Promise<void> {
    try {
      await run.start(saved)
    } catch (error) {
      handleCallbackBug(error)
      if (this.run !== run) return
      this.withdraw()
      this.endRun()
      await this.release(run.claim).catch(reportRoomError)
    }
  }

  private async release(claim: string): Promise<void> {
    const { incarnation } = this.replica
    try {
      this.told(await getRoomPlane().call((store) => releaseHost(store, incarnation, claim)))
    } catch (error) {
      this.onFailed()
      throw error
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

  private endRun(): void {
    const { run } = this
    this.run = null
    run?.end()
  }
}

/** Each run is a turn, which begins with a holder and ends without one. */
function isNewer(record: HostRecord, known: HostRecord | null): boolean {
  if (known === null || record.turn > known.turn) return true
  return record.turn === known.turn && record.holder === null && known.holder !== null
}
