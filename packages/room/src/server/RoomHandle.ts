export { RoomHandle }
export type { RoomHandleOptions }

import type { ValueShield } from 'telefunc'
import { type ChannelPublishAck, handleCallbackBug, MemoryAccount, type OrderingInfo } from 'telefunc/__internal'
import { assert, assertUsage } from '../utils/assert.js'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import { decodeBinaryFrame, decodeFrameMessage, type BinaryWantChange } from '../shared/binary.js'
import { participantLeftError, roomClosedError } from '../shared/errors.js'
import { normalizeJoinOptions, type NormalizedJoinOptions } from '../shared/arguments.js'
import {
  inboxMessageFromWire,
  type RoomDmEnvelope,
  type MemberMetaUpdate,
  type MemberRequest,
  type RoomSnapshotMetadata,
  type DemandChange,
  type RoomResult,
} from '../shared/protocol.js'
import type { RoomDataEnvelope } from './common/protocol.js'
import { departureCause, type RoomModel } from '../shared/RoomModel.js'
import { RoomState, type RoomStateOwner, type WantChange } from '../shared/RoomState.js'
import { RoomRemotes } from '../shared/RoomView.js'
import { type MemberLink } from '../shared/ParticipantBase.js'
import { RoomStub, type RoomStubOptions } from './RoomStub.js'
import { MemberMessageBodies } from './common/publishBodies.js'
import type { RoomRequest } from './requests.js'
import { LocalHolder, type LaneHolder, type TextWantsChange } from './lifecycle/replay.js'
import { TailHold, type TailHoldOwner } from './lifecycle/TailHold.js'
import type { RoomReplica } from './RoomReplica.js'
import type { LanePlan } from './lanes/LanePlan.js'
import type { RoomDemand } from './lanes/RoomDemand.js'
import type { RosterStream } from './lifecycle/RosterStream.js'
import type { PendingDmAcks } from './PendingDmAcks.js'
import type { ReplicaLease } from './lifecycle/ReplicaLease.js'
import type { RoomChecks } from './RoomChecks.js'
import { RoomWrites, type MemberActor } from './RoomWrites.js'
import { closeAfterReconnectWindow } from './pageRequests.js'
import { reportRoomError } from './common/reportRoomError.js'
import { Admission, Admissions, type AdmissionsOwner } from './Admissions.js'
import { evictMember, type Removed } from './store/members.js'
import { getRoomPlane } from '../backend/plane.js'
import type { RoomStore } from '../backend/RoomStore.js'
import type { LeaveCause } from '../shared/leaveCause.js'
import type { JoinOptions, LocalParticipant, RoomPermissions, UniqueJoinOptions } from '../types.js'
import { ServerLocalParticipant } from './ServerLocalParticipant.js'
assertIsNotBrowser()

type CheckedJoin = NormalizedJoinOptions & { checks: RoomChecks }

type RoomHandleOptions = {
  checks: RoomChecks
  replica: RoomReplica
  /** Where the handle's holders' wants replan. */
  lanePlan: LanePlan
  /** For the handle's stubs. */
  roster: RosterStream
  /** For the handle's participants. */
  incomingDemand: RoomDemand
  /** For the handle's writes. */
  acks: PendingDmAcks
  /** Hosts the members the handle admits, and evicts again one whose eviction failed. */
  replicaLease: ReplicaLease
  /** Of the run of the room's host this handle is for, null for any other. */
  claim: string | null
}

/** A member's request and what checks its meta. */
type MemberCall = MemberActor & { req: MemberRequest }

/** One `Room.get()`'s handle on a room: its permissions, its tail, the stubs it opened, its
 *  participants and its listeners, over this process's one view of the room, which every
 *  handle to it shares. Each serialization opens a fresh stub. */
class RoomHandle implements TailHoldOwner, MemberLink, RoomStateOwner, AdmissionsOwner {
  /** What this process shares of the room's incarnation, which every authority check
   *  and member write carries, rejecting stale handles after recreate. */
  readonly replica: RoomReplica
  // Update handle ownership and reconsider lanes in the same turn: the
  // replica derives the lanes from it.
  /** `Room.get({ tail: true })`'s hold until a stub attaches and takes it. */
  private tail: TailHold | null = null
  private declaredPermissions: RoomPermissions | null = null
  /** This handle's listeners over the replica's model. */
  readonly state: RoomState
  /** The app's participants of the room, which the user's `Room` and the
   *  handle's participants hand out. */
  readonly remotes: RoomRemotes
  readonly local: LocalHolder
  private readonly stubs = new Set<RoomStub>()
  /** The attached stub holding each member a client joined through. */
  private readonly stubOf = new Map<string, RoomStub>()
  private readonly localParticipants = new Map<string, ServerLocalParticipant>()
  private readonly admissions: Admissions
  readonly writes: RoomWrites
  readonly checks: RoomChecks

  private readonly lanePlan: LanePlan
  private readonly roster: RosterStream
  private readonly incomingDemand: RoomDemand
  readonly claim: string | null
  private _wasHeld = false
  /** Its run of the room's host ended: it takes no participant more. */
  private ended = false
  /** Resolves once whoever that run joined has left. */
  private joinedLeft: Promise<unknown> = Promise.resolve()

  constructor({ replica, checks, lanePlan, roster, incomingDemand, acks, replicaLease, claim }: RoomHandleOptions) {
    this.replica = replica
    this.checks = checks
    this.lanePlan = lanePlan
    this.roster = roster
    this.incomingDemand = incomingDemand
    this.claim = claim
    this.state = new RoomState({ model: replica.model, owner: this })
    this.remotes = new RoomRemotes({ state: this.state, adder: 'app' })
    this.local = new LocalHolder({ state: this.state, participants: this.localParticipants })
    this.admissions = new Admissions({ owner: this, replica, replicaLease })
    this.writes = new RoomWrites({
      owner: this,
      replica,
      acks,
      localParticipants: this.localParticipants,
      claim,
    })
  }

  messageMemory(): MemoryAccount {
    return new MemoryAccount()
  }

  get model(): RoomModel {
    return this.replica.model
  }

  get roomId(): string {
    return this.replica.incarnation.id
  }

  get permissions(): RoomPermissions | null {
    return this.declaredPermissions
  }

  /** See `Room.allow()`. One declaration per instance keeps the grant declarative. */
  allow(permissions: RoomPermissions): void {
    assertUsage(
      this.declaredPermissions === null,
      'Room.allow() was already called for this room instance: declare all permissions in one call',
    )
    this.declaredPermissions = permissions
  }

  async join(options?: JoinOptions | UniqueJoinOptions, types?: ValueShield): Promise<LocalParticipant | null> {
    const normalized = normalizeJoinOptions(options)
    const store = getRoomPlane().call()
    const participant = await this.admitParticipant(store, normalized, this.checks.withFallback(types))
    if (participant === null) await store.run('write', () => this.replica.catchUpMembers(store))
    return participant
  }

  /** Null for a join with `unique: 'reject'` whose identity is taken. */
  async admitParticipant(store: RoomStore, options: NormalizedJoinOptions, checks = this.checks) {
    const meta = await checks.meta('server', options.meta)
    return this.admitChecked(store, { ...options, meta, checks })
  }

  private async admitChecked(store: RoomStore, options: CheckedJoin): Promise<LocalParticipant | null> {
    this.assertTakesJoins()
    const { meta, selfDelivery, identity, hidden, unique } = options
    const admission = new Admission({ actor: 'server', meta, identity, hidden, unique })
    const participant = new ServerLocalParticipant({
      room: this,
      checks: options.checks,
      participant: { id: admission.id, meta, selfDelivery, identity },
      incomingDemand: this.incomingDemand,
    })
    const joined = await this.admissions.admit(store, admission, () => {
      this.localParticipants.set(admission.id, participant)
      this.replica.own(admission.id, this)
    })
    if (joined) return participant
    if (unique === 'reject') return null
    // Another join took the identity at the same moment, and is replaced in turn.
    return await this.admitChecked(store, options)
  }

  /** The room's host as its run holds it: its messages come here from now on. */
  holdHost(types?: ValueShield): ServerLocalParticipant {
    const id = this.replica.incarnation.inc
    const host = new ServerLocalParticipant({
      room: this,
      checks: this.checks.forHost(types),
      participant: { id, meta: {}, selfDelivery: true, identity: null },
      incomingDemand: this.incomingDemand,
    })
    this.localParticipants.set(id, host)
    this.replica.own(id, this)
    return host
  }

  /** Its run of the room's host is over: it lets go of its listeners, its host, and whoever
   *  it joined, who leave. Nobody joins through it any more. */
  release(): void {
    this.ended = true
    this.admissions.abandonAll()
    this.state.dropListeners()
    const { inc } = this.replica.incarnation
    const leaving: Promise<void>[] = []
    for (const id of [...this.localParticipants.keys()]) {
      if (id !== inc) leaving.push(this.removeDepartedMember(id))
      else {
        this.memberLeft(id, { type: 'left' })
        this.replica.release(id, this)
      }
    }
    this.joinedLeft = Promise.all(leaving)
  }

  private checksFor(id: string): RoomChecks {
    return this.localParticipants.get(id)?.checks ?? this.checks
  }

  /** A request of a participant here, which server code made. */
  async request(id: string, req: MemberRequest): Promise<unknown> {
    return await this.perform({ actor: 'server', id, req, checks: this.checksFor(id) })
  }

  /** A member's request: from its participant here, from a page that joined through a
   *  stub, or from a page holding its participant. */
  async perform(call: MemberCall): Promise<unknown> {
    const { actor, id, req } = call
    switch (req.__r) {
      case 'req-leave':
        return await this.removeMember(id, { type: 'left' })
      case 'req-set-meta':
        return await this.writes.writeMetaInOrder(call, { replace: req.meta })
      case 'req-update-meta':
        return await this.writes.writeMetaInOrder(call, { merge: req.attrs })
      case 'req-dm':
        return await this.writes.sendDm({ actor, from: id, to: req.to, data: req.data }, req.ack === true)
      case 'req-private':
        return await this.writes.sendPrivate({ actor, from: id, to: req.to, data: req.data, field: req.field })
    }
  }

  publishText(from: string, data: unknown, retain: boolean | undefined): Promise<ChannelPublishAck> {
    return this.writes.publish({ actor: 'server', from, data, retain, checks: this.checksFor(from) })
  }

  /** A frame of a participant here, decoded as a holder elsewhere decodes it. */
  publishFrame(framed: Uint8Array): Promise<ChannelPublishAck> {
    const frame = decodeBinaryFrame(framed)
    assert(frame !== null)
    let message: unknown
    if (frame.text) message = decodeFrameMessage(frame)
    else message = frame.payload
    const checks = this.checksFor(frame.from)
    return this.writes.publish({ actor: 'server', frame, framed, message, checks })
  }

  async removeMember(id: string, cause: LeaveCause): Promise<void> {
    if (this.model.closed) return // close() already removed everyone
    const store = getRoomPlane().call()
    await this.writes.waitForWrites(id)
    if (this.model.closed) return
    // The host stays in the room: leaving it is handing it over, and whoever its run joined leaves.
    if (id === this.replica.incarnation.inc) {
      await this.replica.host.handOver(this.claim, store)
      await this.joinedLeft
      return
    }
    const member = this.departing(id)
    await evictMember(store, this.replica.incarnation, member, cause)
    this.tellLeave(id, cause)
  }

  /** The member's holder is gone: ownership ends even if eviction fails,
   *  which the heartbeat then retries. */
  async removeDepartedMember(id: string): Promise<void> {
    if (this.model.closed) return // close() already removed everyone
    const cause = { type: 'disconnected' } as const
    await this.admissions.evictOrLater(getRoomPlane().call(), this.departing(id), cause)
    this.tellLeave(id, cause)
  }

  /** Member `id`, for its leave. A replacement that joined here can leave before the next roster read tells its join. */
  private departing(id: string): Removed {
    return { id, meta: this.model.metaOf(id) ?? this.localParticipants.get(id)?.meta }
  }

  /** The member's holder is told now, also where the others are told later. */
  private tellLeave(id: string, cause: LeaveCause): void {
    this.replica.applyLeave(id, cause)
    this.memberLeft(id, cause)
  }

  /** Neither the room nor the handle's run of its host is over, as far as this process
   *  knows: a close that hasn't reached it fails the join operation, with the same error. */
  private assertTakesJoins(): void {
    if (this.model.closed) throw roomClosedError(this.roomId)
    if (this.ended) throw participantLeftError()
  }

  /** What the lane carried for this handle's own listeners, or for its
   *  tail while no stub took it. */
  relayData(serialized: string, event: RoomDataEnvelope, info: OrderingInfo): void {
    this.local.relayText(event, info, serialized)
    if (this.stubs.size === 0) this.tail?.push({ serialized, ord: info, from: event.from })
  }

  /** A meta update of a member this handle owns, which its participant mirrors. */
  acceptMeta(id: string, accepted: MemberMetaUpdate): void {
    this.localParticipants.get(id)?._acceptMeta(accepted)
  }

  /** A failover rewound the meta seq of a member this handle owns. */
  metaRewound(id: string): void {
    this.localParticipants.get(id)?._metaRewound()
  }

  /** A member this handle owns left: its participant ends, and its
   *  admission, if under way, is abandoned. */
  memberLeft(id: string, cause: LeaveCause): void {
    const local = this.localParticipants.get(id)
    if (local) {
      this.localParticipants.delete(id)
      local._onLeft(cause)
    }
    this.stubOf.delete(id)
    this.admissions.abandon(id)
  }

  /** The room closed: the replica already applied and relayed `closed`.
   *  Its members leave as the page's do. */
  teardown(): void {
    const cause = this.model.closedCause
    assert(cause)
    this.tailExpired()
    for (const local of this.localParticipants.values()) local._onLeft(departureCause(cause))
    this.localParticipants.clear()
    this.admissions.abandonAll()
    for (const stub of this.stubs) closeAfterReconnectWindow(stub.end)
  }

  /** A DM for a member this handle owns, routed to its holder: a server
   *  participant or its client stub. */
  onDm(envelope: RoomDmEnvelope, serialized: string, info: OrderingInfo): void {
    // One for another run of the room's host, whose sender is told when that run ends.
    if (envelope.claim !== undefined && envelope.claim !== this.claim) return
    const holder = this.holderOf(envelope.to)
    // A client that joined through a stub gets the DM relayed (its `ackId`
    // rides along) and answers with `dm-reply`.
    if (holder instanceof RoomStub) {
      if (envelope.fromMetaSeq !== undefined) {
        this.replica.applyStamp(envelope.from, envelope)
      }
      const bodies = new MemberMessageBodies({ serialized, info, envelope })
      return holder.relayDm(bodies, envelope)
    }
    if (holder === undefined) return
    const msg = inboxMessageFromWire(envelope)
    const { ackId } = envelope
    if (ackId === undefined) return holder._deliverMessage(msg)
    // A server participant, or one a client holds (its forwarder answers): the reply
    // goes to the sender's inbox, and a client holding the participant closes once the
    // reply is out, so its leave comes after it.
    const replied = this.publishDmReply(holder._deliverMessageAck(msg), envelope.from, ackId)
    holder._trackReply(replied)
    void replied.catch(reportRoomError)
  }

  private async publishDmReply(reply: Promise<RoomResult>, to: string, ackId: string): Promise<void> {
    const answer = await reply
    await this.writes.publishDmAck(to, ackId, answer)
  }

  /** Resolves once the tail receives, so it holds everything committed after it returns. */
  async startTail(store: RoomStore): Promise<void> {
    this.tail = new TailHold({ owner: this })
    // Text ingestion comes up before any stub exists.
    try {
      await store.ready(this.replica.tailChanged(this))
      this.tail?.startLease()
    } catch (error) {
      this.tailExpired()
      throw error
    }
  }

  /** The tail's lease expired, or the room closed. */
  tailExpired(): void {
    if (this.tail === null) return // already handed off to a stub
    this.tail.end()
    this.tail = null
    // The text ingestion nothing is consuming stops.
    void this.replica.tailChanged(this)
  }

  /** A client's view of this room, with its members, at the page `page` names
   *  (`PageIndex.place`). It attaches before the snapshot, so every later event relays
   *  and every earlier one is in the snapshot. */
  openStub({ page, ...options }: Omit<RoomStubOptions, 'room' | 'roster'> & { page: string }): RoomSnapshotMetadata {
    this.attachStub(new RoomStub({ ...options, room: this, roster: this.roster }), page)
    const model = this.model
    const members = model.visibleEntries().map((entry) => model.memberSnapshot(entry.id))
    return {
      channelId: options.end.id,
      roomId: this.roomId,
      meta: model.metaEntries(),
      closed: model.closed,
      metaSeq: model.metaSeq,
      members,
    }
  }

  /** Whether a page ever had it, or a participant joined through it. */
  get wasHeld(): boolean {
    return this._wasHeld
  }

  private attachStub(stub: RoomStub, page: string): void {
    this._wasHeld = true
    this.stubs.add(stub)
    if (this.tail !== null) {
      stub.beginTail(this.tail.take())
      this.tail = null
    }
    this.replica.attachStub(this, stub, page)
  }

  setHeldConnected(stub: RoomStub, connected: boolean): void {
    // A member whose join is under way is skipped: its record takes the
    // wire's state when the join applies.
    for (const id of stub.heldMembers()) {
      if (!this.admissions.has(id)) this.setMemberConnected(id, connected)
    }
  }

  /** The page holding the member can reach it, or can't. */
  setMemberConnected(id: string, connected: boolean): void {
    void this.writes.setMemberConnected(id, connected).catch(reportRoomError)
  }

  /** The stub's view ended, or its page's last participant of the room was
   *  removed: it relays nothing more. */
  detachStub(stub: RoomStub): void {
    if (!this.stubs.delete(stub)) return
    stub.endTail()
    stub.replay.dropHolds()
    this.replica.detachStub(this, stub)
    for (const id of stub.heldMembers()) {
      this.stubOf.delete(id)
      this.replica.release(id, this)
      if (this.admissions.abandon(id)) continue // the admission rolls itself back
      void this.removeDepartedMember(id)
    }
  }

  async joinStubMember(
    stub: RoomStub,
    req: Extract<RoomRequest, { __r: 'req-join' }>,
  ): Promise<{ id: string; joinedAt: number }> {
    this.assertTakesJoins()
    const admission = new Admission({
      actor: 'page',
      meta: req.meta,
      identity: null,
      hidden: false,
      unique: null,
    })
    await this.admissions.admit(getRoomPlane().call(), admission, () => {
      stub.addMember(req.reqId, admission.id, req.selfDelivery)
      this.replica.pageEndChanged(stub, admission.id)
      if (this.stubs.has(stub)) {
        this.stubOf.set(admission.id, stub)
        this.replica.own(admission.id, this)
      }
    })
    return { id: admission.id, joinedAt: admission.joinedAt }
  }

  /** What its state's listeners want crossed, which is what its local holder wants. */
  onWantChanged(change: WantChange): void {
    switch (change.kind) {
      case 'listeners':
        this.replica.handleChanged(this)
        return this.onHolderTextChanged(this.local, null)
      case 'text':
        return this.onHolderTextChanged(this.local, this.local.textChanged(change.member, change.on))
      case 'track':
        if (this.local.applyBinary(change.change)) {
          this.onHolderBinaryChanged(this.local, change.change)
        }
        return
      case 'presence':
        return this.replica.presenceListened(this)
    }
  }

  reportCallbackError(error: unknown): void {
    handleCallbackBug(error)
  }

  /** A holder's text wants changed (`before` is `null` when none did): replan, then
   *  replay the retained frame it now wants. */
  onHolderTextChanged(holder: LaneHolder, before: TextWantsChange | null): void {
    if (this.holdsLanes(holder)) this.lanePlan.textChanged(holder, before?.members.keys() ?? [])
    if (before) void this.replica.replayText(holder, before).catch(reportRoomError)
  }

  /** One of a holder's binary wants changed: replan the pairs it covers,
   *  then replay what it now wants. */
  onHolderBinaryChanged(holder: LaneHolder, change: BinaryWantChange): void {
    if (this.holdsLanes(holder)) this.lanePlan.binaryChanged(holder, change)
    if (change.on) void this.replica.replayBinary(holder, change).catch(reportRoomError)
  }

  /** A stub that is not attached holds no lanes. */
  private holdsLanes(holder: LaneHolder): boolean {
    return holder === this.local || (holder instanceof RoomStub && this.stubs.has(holder))
  }

  /** Whether this handle observes the room: a client stub, a participant, a listener
   *  besides the package fields', or its standing by to run the room's host. */
  isObserved(): boolean {
    if (this.stubs.size > 0 || this.localParticipants.size > 0) return true
    return this.state.ownListenerCount > 0 || this.replica.host.isFor(this)
  }

  /** Runs the package fields on the handle's view while it is observed,
   *  and stops them once it isn't. */
  syncFields(): void {
    if (this.isObserved()) this.state.attachFields()
    else this.state.detachFields()
  }

  holdsTail(): boolean {
    return this.tail !== null
  }

  private holderOf(id: string): ServerLocalParticipant | RoomStub | undefined {
    return this.localParticipants.get(id) ?? this.stubOf.get(id)
  }

  /** A holder that detached during the rule took nothing. */
  holds(id: string): boolean {
    return !this.ended && this.holderOf(id) !== undefined
  }

  joined(id: string): void {
    this._wasHeld = true
    // A drop of the page's wire during the admission skipped this member: it starts disconnected.
    if (this.stubOf.get(id)?.end.isConnected === false) this.setMemberConnected(id, false)
  }

  deliverDemand(member: string, track: string, change: DemandChange): void {
    const holder = this.holderOf(member)
    if (holder instanceof ServerLocalParticipant) holder._demandChanged(track, change)
    else holder?.relayEvent({ __r: 'demand', member, track, ...change })
  }
}
