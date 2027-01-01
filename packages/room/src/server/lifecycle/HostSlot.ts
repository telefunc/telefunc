export { HostSlot }
export type { HostSlotOptions }

import type { RoomStore } from '../../backend/RoomStore.js'
import { getRoomPlane } from '../../backend/plane.js'
import type { HostTurn } from '../../shared/protocol.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import { reportRoomError } from '../common/reportRoomError.js'
import type { RoomReplica } from '../RoomReplica.js'
import type { RoomLease } from '../store/RoomLease.js'
assertIsNotBrowser()

type HostSlotOptions = {
  replica: RoomReplica
  /** What its runs are held under. */
  lease: RoomLease
  /** Taking the slot or letting go of it failed: the next check-in does it again. */
  onFailed: () => void
}

/** What one server at a time hosts in a room, as this server sees it: the room's host
 *  (`RoomHost`) or a part of the room (`RoomPart`). While this server stands by, it takes
 *  the slot where nobody hosts. The store decides who does: a server that is wrongly held
 *  for gone costs a handover. */
abstract class HostSlot<Turn extends HostTurn, Run extends { readonly claim: string }> {
  protected readonly replica: RoomReplica
  protected readonly lease: RoomLease
  private readonly onFailed: () => void
  /** The newest record heard of, by an event, a check-in or this server's own operation. */
  protected record: Turn | null = null
  /** The run here, once it holds the slot. */
  protected run: Run | null = null
  protected taking: Promise<void> | null = null
  /** The claim of the newest run here, which the store may name longer than the run lasts. */
  private claim: string | null = null
  /** Shown while this server hosts. */
  private hideSign: (() => void) | undefined
  private watched: { server: string; stop: () => void } | null = null

  constructor({ replica, lease, onFailed }: HostSlotOptions) {
    this.replica = replica
    this.lease = lease
    this.onFailed = onFailed
  }

  /** Whether this server takes the slot once it is free. */
  protected abstract get standsBy(): boolean
  protected abstract newRun(): Run
  /** The record once the store was asked to give `run` the slot, also where another server
   *  hosts: one whose claim is `gone` doesn't count. */
  protected abstract takeFor(store: RoomStore, run: Run, gone: string | null): Promise<Turn>
  protected abstract releaseClaim(store: RoomStore, claim: string): Promise<Turn | null>
  /** `record` is newer than `before`, which this server knew. */
  protected abstract heard(record: Turn, before: Turn | null): void
  /** `run` holds the slot. */
  protected abstract begin(run: Run): void
  /** `run` holds the slot no more, or never did. */
  protected abstract end(run: Run): void

  /** Whether the store had a record of the slot, so that check-ins ask for it. */
  get isKnown(): boolean {
    return this.record !== null
  }

  /** The slot is as `record` says, unless a newer record was heard of; null where the store
   *  has none: before the first run, or once a failover lost it. */
  told(record: Turn | null): void {
    if (record !== null) this.hear(record)
    else this.lost()
    this.follow()
  }

  /** A failover rewound the store, and the turns with it: whatever it says next is newer. */
  rewound(): void {
    if (this.record !== null) this.record = { ...this.record, turn: 0 }
  }

  /** The store has no record of the slot: nobody hosts. */
  private lost(): void {
    this.rewound()
    if (this.record !== null) this.hear({ ...this.record, holder: null })
  }

  /** The server of the run that holds `claim` seems gone: it missed its signs of life, or
   *  doesn't answer. */
  holderGone(claim: string): void {
    if (!this.standsBy || this.run !== null || this.taking !== null) return
    if (this.record?.holder?.claim === claim) void this.take(claim).catch(reportRoomError)
  }

  private get isHeldHere(): boolean {
    return this.record?.holder?.lease === this.lease.id
  }

  /** Nobody hosts elsewhere. */
  protected get isVacant(): boolean {
    return !this.record?.holder || this.isHeldHere
  }

  /** Does what the record asks of this server: take the slot, let go of it, or watch the
   *  server that hosts. */
  private follow(): void {
    if (this.replica.model.closed || this.taking !== null) return
    if (this.run !== null) return this.watch(undefined)
    if (!this.standsBy) return void this.letGo().catch(reportRoomError)
    if (this.isVacant) void this.take(null).catch(reportRoomError)
    else this.watch(this.record?.holder?.server)
  }

  protected watch(server: string | undefined): void {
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

  protected take(gone: string | null, store = getRoomPlane().direct): Promise<void> {
    return store.run('write', async () => {
      if (this.taking) return this.taking
      if (this.run || !this.standsBy || this.replica.model.closed) return
      this.taking = this.takeOnce(store, gone)
      return this.taking
    })
  }

  private async takeOnce(store: RoomStore, gone: string | null): Promise<void> {
    const run = this.newRun()
    this.claim = run.claim
    try {
      this.hear(await this.takeFor(store, run, gone))
      if (!this.replica.model.closed && this.record?.holder?.claim === run.claim) {
        this.run = run
        this.hideSign = getRoomPlane().signs?.show()
        this.begin(run)
      }
    } catch (error) {
      this.onFailed()
      throw error
    } finally {
      this.taking = null
      if (this.run !== run) this.end(run)
    }
    this.follow()
  }

  /** Releases the slot where the store still names a run of this one, which runs nothing.
   *  Another slot of this server may hold it by now, under the same lease. */
  async letGo(store = getRoomPlane().direct): Promise<void> {
    const claim = this.record?.holder?.claim
    if (claim === undefined || claim !== this.claim) return
    try {
      this.told(await this.releaseClaim(store, claim))
    } catch (error) {
      this.onFailed()
      throw error
    }
  }

  protected endRun(): void {
    const { run } = this
    if (run === null) return
    this.run = null
    this.hideSign?.()
    this.end(run)
  }

  private hear(record: Turn): void {
    if (this.replica.model.closed || !isNewer(record, this.record)) return
    const before = this.record
    this.record = record
    this.heard(record, before)
    if (this.run !== null && this.run.claim !== record.holder?.claim) this.endRun()
  }
}

/** Each run is a turn, which begins with a holder and ends without one. */
function isNewer(record: HostTurn, known: HostTurn | null): boolean {
  if (known === null || record.turn > known.turn) return true
  return record.turn === known.turn && record.holder === null && known.holder !== null
}
