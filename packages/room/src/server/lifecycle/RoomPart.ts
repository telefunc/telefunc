export { RoomPart }
export type { PartOwner, PartEnd }

import { raceTimeout, type BackendListener, type BackendSubscription } from 'telefunc/__internal'
import type { RoomStore } from '../../backend/RoomStore.js'
import { getRoomPlane } from '../../backend/plane.js'
import type { CommitTarget } from '../../backend/contract.js'
import { isRoomError } from '../../shared/RoomError.js'
import type { PartRecord } from '../../shared/protocol.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import { LaneSubscription, type LaneAddress, type LaneSubscriptionOwner } from '../lanes/LaneSubscription.js'
import { acceptedOrThrow, commitLane } from '../lanes/lanes.js'
import { PART_SAVE_MS } from '../common/constants.js'
import { reportRoomError } from '../common/reportRoomError.js'
import { partCellKey } from '../store/cells.js'
import { answerPart, closePart, confirmSave, readPart, releasePart, takePart } from '../store/part.js'
import { HostSlot, type HostSlotOptions } from './HostSlot.js'
assertIsNotBrowser()

/** Why a part ended here: `closePart()`, the room closed, or messages of its lane are gone. */
type PartEnd = 'closed' | 'room-closed' | 'failed'

/** Every server hears why a part can't be saved, and an ORM's message may hold what it was to save. */
const REFUSED_MAX_LENGTH = 1_000

/** The package that has a part open here, told what happens to it. */
interface PartOwner {
  /** What a server published, this one's own included. */
  onMessage(message: Uint8Array): void
  /** Another server hosts the part, this one does, or nobody. */
  onHostChange(): void
  onParticipantLeft(id: string): void
  /** A call on this server closes the part: resolves once its host has what was made here. */
  handIn(): Promise<void>
  /** Saves the part on its host. Throws if it cannot be saved. */
  save(): Promise<void>
  /** As this server hosts the part no more: whether all that it got is saved. */
  isSaved(): boolean
  onEnd(cause: PartEnd): void
}

type PartRun = { readonly claim: string }

/** What a package keeps in a room by a name, beside its people, as this server has it open:
 *  a lane between the servers that do, which no page can name, and one of them that hosts
 *  the part, which every one of them stands by for. An app sees nothing of it. */
class RoomPart extends HostSlot<PartRecord, PartRun> implements LaneSubscriptionOwner {
  readonly name: string
  /** How often the part was closed before it was opened here, null until that is known. */
  closes: number | null = null
  private readonly owner: PartOwner
  private readonly lane: LaneSubscription
  private isOpen = true

  constructor({ name, owner, ...options }: HostSlotOptions & { name: string; owner: PartOwner }) {
    super(options)
    this.name = name
    this.owner = owner
    this.lane = new LaneSubscription({ owner: this, address: { kind: 'part', name } })
  }

  /** False where it is being closed. */
  async open(): Promise<boolean> {
    const store = getRoomPlane().call()
    this.lane.start()
    await store.ready(this.lane.ready)
    await this.take(null, store)
    return this.isOpen
  }

  /** Closes it on every server, without what this one didn't hand in. */
  async close(): Promise<void> {
    await closePart(getRoomPlane().call(), this.replica.incarnation, this.name)
  }

  get hostClaim(): string | undefined {
    return this.record?.holder?.claim
  }

  async requestSave(claim: string): Promise<boolean> {
    try {
      return await confirmSave(getRoomPlane().call(), this.replica.incarnation, this.name, this.closes, claim)
    } catch (error) {
      // Room.close() waits for the parts before it closes the room.
      if (!isRoomError(error) || error.code !== 'ROOM_CLOSED') throw error
      return true
    }
  }

  async handIn(): Promise<void> {
    await this.owner.handIn()
  }

  /** This server gives the part up: all it did for it is done. */
  async leave(): Promise<void> {
    this.isOpen = false
    this.watch(undefined)
    this.lane.stop()
    // It may be about to host the part
    await this.taking?.catch(() => {})
    this.endRun()
    await this.letGo()
  }

  /** The cell of its record. */
  get cellKey(): string {
    return partCellKey(this.name)
  }

  get isHost(): boolean {
    return this.run !== null && this.record?.holder?.claim === this.run.claim
  }

  /** Whether some server hosted it before this one does: a turn is a host or a close. */
  get hadHost(): boolean {
    return this.record !== null && this.record.turn > this.record.closes + 1
  }

  /** Before the host saves: whether it still hosts the part, and `closePart()` waits for the
   *  save. Of a store that is away, or a room that closed, it learns nothing else. */
  async mayStillSave(): Promise<boolean> {
    const { run } = this
    if (run === null) return false
    try {
      const { record, now } = await readPart(getRoomPlane().direct, this.replica.incarnation, this.name)
      // The store named this run once: what it says is newer, or a failover took that back
      if (this.isHost && record?.holder?.claim !== run.claim) this.rewound()
      this.told(record)
      if (this.run !== run) return false
      return record?.closing === undefined || record.closing - now >= PART_SAVE_MS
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

  /** Whether the page that `page` names holds participant `id`, whom everyone sees, and the
   *  room's `presence` rule lets it show something. */
  allowsPresence(page: string, id: string): boolean {
    return this.replica.model.memberHidden(id) === false && this.replica.allowsPresence(page, id)
  }

  /** Participant `id` left the room. */
  memberLeft(id: string): void {
    this.owner.onParticipantLeft(id)
  }

  /** Nothing of the part reaches this server from here on. */
  endAs(cause: PartEnd): void {
    if (!this.isOpen) return
    this.isOpen = false
    this.owner.onEnd(cause)
  }

  // What a slot asks of it

  protected get standsBy(): boolean {
    return this.isOpen
  }

  protected newRun(): PartRun {
    return { claim: crypto.randomUUID() }
  }

  protected takeFor(store: RoomStore, { claim }: PartRun, gone: string | null): Promise<PartRecord> {
    const { signs } = getRoomPlane()
    const taker = { name: this.name, closes: this.closes, claim, server: signs?.server ?? null, gone }
    return takePart(store, this.replica.incarnation, this.lease, taker)
  }

  protected releaseClaim(store: RoomStore, claim: string): Promise<PartRecord | null> {
    const release = { name: this.name, claim, isGone: false, isSaved: this.owner.isSaved() }
    return releasePart(store, this.replica.incarnation, release)
  }

  protected heard({ closes, closing }: PartRecord): void {
    this.closes ??= closes
    if (closing !== undefined || closes > this.closes) this.endAs('closed')
    else this.hostChanged()
    this.answerIfAsked()
  }

  protected begin(): void {
    this.hostChanged()
    this.answerIfAsked()
  }

  protected end(): void {}

  /** Until the store knows that this server hosts the part no more, its check-ins ask. */
  override async letGo(): Promise<void> {
    try {
      await super.letGo()
    } catch (error) {
      // A room that closed took what it hosted with it
      if (!isRoomError(error)) throw error
    }
    this.replica.partLeft(this)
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

  onLanePending(): void {}

  onLaneCut(): void {}

  onLaneBack(): void {
    void this.endWithLane()
  }

  onLaneStopped(): void {}

  onGap(): void {
    this.endAs('failed')
  }

  /** Where the lane ended: the room closed, which its control lane may tell later, or the
   *  lane failed, which core reports. */
  private async endWithLane(): Promise<void> {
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

  private answerIfAsked(): void {
    const { run, record } = this
    if (run !== null && this.isHost && record?.asked) void this.saveAndAnswer(run).catch(reportRoomError)
  }

  private async saveAndAnswer({ claim }: PartRun): Promise<void> {
    let refused: string | null = null
    try {
      await raceTimeout(this.owner.save(), PART_SAVE_MS, () => {
        throw new Error('It took over 30 seconds')
      })
    } catch (error) {
      refused = String(error).slice(0, REFUSED_MAX_LENGTH)
    }
    await answerPart(getRoomPlane().call(), this.replica.incarnation, { name: this.name, claim, refused })
  }

  private hostChanged(): void {
    if (this.isOpen) this.owner.onHostChange()
  }
}
