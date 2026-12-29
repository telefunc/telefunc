export { RoomPart, RoomParts }
export type { PartOwner, PartEnd }

import type { BackendListener, BackendSubscription } from 'telefunc/__internal'
import { getRoomPlane } from '../../backend/plane.js'
import type { CommitTarget } from '../../backend/contract.js'
import { isRoomError } from '../../shared/RoomError.js'
import type { PartRecord } from '../../shared/protocol.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import { LaneSubscription, type LaneAddress, type LaneSubscriptionOwner } from '../lanes/LaneSubscription.js'
import { acceptedOrThrow, commitLane, withinRoomHorizon } from '../lanes/lanes.js'
import type { RoomReplica } from '../RoomReplica.js'
import { partCellKey } from '../store/cells.js'
import { partRecordIn, readPart, releasePart, takePart } from '../store/part.js'
import { HostSlot, type HostSlotOptions } from './HostSlot.js'
import type { RoomHosting } from './RoomHosting.js'
assertIsNotBrowser()

/** Why a part ended here: `closePart()`, the room closed, or its lane failed. */
type PartEnd = 'closed' | 'room-closed' | 'failed'

/** The package that has a part open here, told what happens to it. */
interface PartOwner {
  /** What a server published, this one's own included. */
  onMessage(message: Uint8Array): void
  /** Another server hosts the part, this one does, or nobody. */
  onHostChange(): void
  /** Messages of others may be missing. */
  onMissed(): void
  onEnd(cause: PartEnd): void
}

type PartRun = { readonly claim: string; hideSign?: () => void }

/** What a package keeps in a room by a name, beside its people, as this server has it open:
 *  a lane between the servers that do, which no page can name, and one of them that hosts
 *  the part, which every one of them stands by for. An app sees nothing of it. */
class RoomPart extends HostSlot<PartRecord, PartRun> implements LaneSubscriptionOwner {
  readonly name: string
  private readonly owner: PartOwner
  private readonly lane: LaneSubscription
  private isOpen = true
  private wasReady = false
  /** How often the part was closed before it was opened here, null until that is known. */
  private closes: number | null = null

  constructor({ name, owner, ...options }: HostSlotOptions & { name: string; owner: PartOwner }) {
    super(options)
    this.name = name
    this.owner = owner
    this.lane = new LaneSubscription({ owner: this, address: { kind: 'part', name } })
  }

  /** False where it is being closed. */
  async open(): Promise<boolean> {
    this.lane.start()
    await withinRoomHorizon(this.lane.ready)
    await this.take(null)
    return this.isOpen
  }

  /** This server gives the part up, and hosts it no more: all it did for it is done. */
  async leave(): Promise<void> {
    const { run } = this
    this.stop()
    if (run === null) return
    try {
      await this.releaseClaim(run.claim)
    } catch (error) {
      // A room that closed took what it hosted with it
      if (!isRoomError(error)) throw error
    }
  }

  get isHost(): boolean {
    return this.run !== null && this.record?.holder?.claim === this.run.claim
  }

  /** Whether some server hosted it before this one does. */
  get hadHost(): boolean {
    return this.record !== null && this.record.turn > this.record.closes + 1
  }

  /** Before the host saves: whether it still hosts the part, which nobody is closing. Of a
   *  store that is away, or a room that closed, it learns nothing else. */
  async mayStillSave(): Promise<boolean> {
    const { run } = this
    if (run === null) return false
    try {
      const { record } = await readPart(getRoomPlane().direct, this.replica.incarnation, this.name)
      this.told(record)
      return record?.holder?.claim === run.claim && record.closing === undefined
    } catch {
      return true
    }
  }

  /** The host doesn't answer: this server hosts the part from now on, unless another one
   *  came first. */
  async takeOver(): Promise<void> {
    if (this.run !== null) return
    await this.take(this.record?.holder?.claim ?? null)
  }

  async publish(message: Uint8Array): Promise<void> {
    acceptedOrThrow(this.roomId, await commitLane(getRoomPlane().direct, this.target, message))
  }

  /** The bytes one message takes at most. */
  get maxMessageBytes(): number {
    return getRoomPlane().maxMessageBytes
  }

  /** Whether participant `id` is in the room, for everyone to see. */
  hasParticipant(id: string): boolean {
    return this.replica.model.memberHidden(id) === false
  }

  /** Whether the page that `page` names holds participant `id`, and the room's `presence`
   *  rule lets it show something. */
  allowsPresence(page: string, id: string): boolean {
    return this.hasParticipant(id) && this.replica.allowsPresence(page, id)
  }

  /** The room closed. */
  roomClosed(): void {
    this.endAs('room-closed')
  }

  // What a slot asks of it

  protected get standsBy(): boolean {
    return this.isOpen
  }

  protected newRun(): PartRun {
    return { claim: crypto.randomUUID() }
  }

  protected takeFor({ claim }: PartRun, gone: string | null): Promise<PartRecord> {
    const { signs, direct } = getRoomPlane()
    const taker = { name: this.name, closes: this.closes, claim, server: signs?.server ?? null, gone }
    return takePart(direct, this.replica.incarnation, this.lease, taker)
  }

  protected releaseClaim(claim: string): Promise<PartRecord | null> {
    return releasePart(getRoomPlane().direct, this.replica.incarnation, { name: this.name, claim, isGone: false })
  }

  protected heard({ closes, closing }: PartRecord): void {
    this.closes ??= closes
    if (closing !== undefined || closes > this.closes) this.endAs('closed')
    else this.owner.onHostChange()
  }

  protected begin(run: PartRun): void {
    run.hideSign = getRoomPlane().signs?.show()
    this.owner.onHostChange()
  }

  protected end(run: PartRun): void {
    run.hideSign?.()
  }

  // What its lane asks of it

  get roomId(): string {
    return this.replica.incarnation.id
  }

  subscribeLane(address: LaneAddress, listener: BackendListener<Uint8Array>): BackendSubscription {
    const { id: roomId, inc } = this.replica.incarnation
    return getRoomPlane().subscribeLane({ roomId, inc, lane: address }, listener)
  }

  onLaneDelivery(_lane: LaneSubscription, payload: Uint8Array): void {
    if (this.isOpen) this.owner.onMessage(payload)
  }

  onLanePending(_lane: LaneSubscription, pending: boolean): void {
    if (pending || !this.isOpen) return
    if (this.wasReady) this.owner.onMissed()
    this.wasReady = true
  }

  onLaneEnded(): void {
    void this.laneEnded()
  }

  /** The room closed, which its control lane may tell later, or the lane failed, which core
   *  reports. */
  private async laneEnded(): Promise<void> {
    try {
      await this.lane.ready
    } catch (error) {
      if (isRoomError(error)) this.endAs('room-closed')
      else this.endAs('failed')
    }
  }

  private get target(): CommitTarget {
    const { id: roomId, inc } = this.replica.incarnation
    return { roomId, inc, lane: { kind: 'part', name: this.name } }
  }

  private endAs(cause: PartEnd): void {
    if (this.isOpen) this.owner.onEnd(cause)
  }

  private stop(): void {
    this.isOpen = false
    this.watch(undefined)
    this.lane.stop()
    this.endRun()
    this.replica.partLeft(this)
  }
}

/** The parts of a room that are open here. */
class RoomParts {
  private readonly open = new Map<string, RoomPart>()
  /** What keeps the room open for them all, as a page's view does. */
  private view: { readonly id: string } | null = null

  constructor(private readonly hosting: RoomHosting) {}

  get isAnyOpen(): boolean {
    return this.open.size > 0
  }

  /** What a check-in asks about them. */
  get cellKeys(): string[] {
    return Array.from(this.open.keys(), partCellKey)
  }

  add(part: RoomPart): void {
    this.open.set(part.name, part)
    if (this.view !== null) return
    this.view = { id: crypto.randomUUID() }
    this.hosting.hostView(this.view)
  }

  remove(part: RoomPart): void {
    // A later one of the name may have taken its place
    if (this.open.get(part.name) === part) this.open.delete(part.name)
    if (this.isAnyOpen || this.view === null) return
    void this.hosting.dropView(this.view)
    this.view = null
  }

  told(name: string, record: PartRecord): void {
    this.open.get(name)?.told(record)
  }

  checkedIn(cells: ReadonlyMap<string, Uint8Array>): void {
    for (const [name, part] of [...this.open]) {
      const raw = cells.get(partCellKey(name))
      if (raw !== undefined) part.told(partRecordIn(raw))
    }
  }

  rewound(): void {
    for (const part of this.open.values()) part.rewound()
  }

  roomClosed(): void {
    for (const part of [...this.open.values()]) part.roomClosed()
  }
}
