export { RoomReplica }

import { assert } from '../utils/assert.js'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import { getGlobalObject } from '../utils/getGlobalObject.js'
import { encodeLaneKey } from '../backend/laneKey.js'
import { getRoomPlane } from '../backend/plane.js'
import type { LaneId, RetainedOf } from '../backend/contract.js'
import { NetworkError } from 'telefunc'
import { hostLocal, type OrderingInfo, type PublishBody } from 'telefunc/__internal'
import type { RoomStore } from '../backend/RoomStore.js'
import { EVERY_MEMBER, EVERY_TRACK, decodeBinaryFrame, type BinaryWantChange } from '../shared/binary.js'
import { DemandExchange } from './lanes/DemandExchange.js'
import { PresenceExchange } from './lanes/PresenceExchange.js'
import { RoomDemand } from './lanes/RoomDemand.js'
import { PublishedTracks } from './lanes/PublishedTracks.js'
import { PageIndex, type PageEnd } from './lanes/PageIndex.js'
import { DM_FAILURE, roomClosedError } from '../shared/errors.js'
import { joinedMember, joinOf, leaveCauseFromWire, leaveCauseToWire, watchStates } from '../shared/protocol.js'
import type { MemberMetaUpdate, MemberWants, RoomChangeEvent, SenderStamp } from '../shared/protocol.js'
import type { RoomConfigRecord, RoomDmAckEnvelope, RoomIncarnation } from './common/protocol.js'
import {
  RoomModel,
  type MembershipEvent,
  type Replacement,
  type Replacements,
  type RoomSeed,
  type ServerModelOwner,
} from '../shared/RoomModel.js'
import type { LeaveCause } from '../shared/leaveCause.js'
import { readPresence } from '../shared/readers.js'
import type { PresenceState } from '../types.js'
import { AuthoritySync, type AuthorityChange, type AuthoritySyncOwner } from './lifecycle/AuthoritySync.js'
import { PendingDmAcks } from './PendingDmAcks.js'
import { reportRoomError } from './common/reportRoomError.js'
import {
  SEMANTIC_LANE,
  decodeCtrlEnvelope,
  decodeDataEnvelope,
  decodeInboxEnvelope,
  decodeRoomText,
  withinRoomHorizon,
} from './lanes/lanes.js'
import { eachInFlight } from './store/inFlight.js'
import { dropDmReply, takeDmReplies } from './store/dmReplies.js'
import { MissedDeliveries } from './lifecycle/MissedDeliveries.js'
import { RoomHost } from './lifecycle/RoomHost.js'
import { RoomPart, type PartOwner } from './lifecycle/RoomPart.js'
import { RoomParts } from './lifecycle/RoomParts.js'
import { ReplicaLease } from './lifecycle/ReplicaLease.js'
import type { StoredRoomMeta } from './store/meta.js'
import {
  heldTextWeight,
  heldWeight,
  type LaneHolder,
  type ReplayHold,
  type TextWantsChange,
} from './lifecycle/replay.js'
import { ServerRoom } from './room.js'
import type { RoomHandle } from './RoomHandle.js'
import { RosterStream } from './lifecycle/RosterStream.js'
import { StaleReads } from './lifecycle/StaleReads.js'
import { toggle } from '../utils/sets.js'
import type { RoomStub } from './RoomStub.js'
import type { RoomParticipantStub } from './RoomParticipantStub.js'
import { MemberMessageBodies, orderedBody, trackFrameBody, unorderedEventBody } from './common/publishBodies.js'
import { LanePlan, type LaneDelivery, type LaneEvent, type LanePlanOwner } from './lanes/LanePlan.js'
import type { LaneSubscription } from './lanes/LaneSubscription.js'
import { RoomHeartbeat } from './lifecycle/RoomHeartbeat.js'
assertIsNotBrowser()

const REPLICAS = Symbol.for('telefunc.room.replicas')

/** Per channel host: a listener may do I/O only in its own Cloudflare session DO. */
function replicasHere(): Map<string, WeakRef<RoomReplica>> {
  return hostLocal(REPLICAS, () => new Map<string, WeakRef<RoomReplica>>())
}

function createGlobalObject() {
  return {
    /** Forgets a collected replica, unless a later one of its incarnation took its place. */
    collected: new FinalizationRegistry<{
      replicas: Map<string, WeakRef<RoomReplica>>
      inc: string
    }>(({ replicas, inc }) => {
      if (replicas.get(inc)?.deref() === undefined) replicas.delete(inc)
    }),
  }
}
declare module '../utils/getGlobalObject.js' {
  interface GlobalObjects {
    'server/RoomReplica.ts': ReturnType<typeof createGlobalObject>
  }
}
const { collected } = getGlobalObject('server/RoomReplica.ts', createGlobalObject)

type RoomReplicaOptions = {
  incarnation: RoomIncarnation
  stored: StoredRoomMeta
  seed: RoomSeed
}

/** This process's one view of a room incarnation, however many handles share it; on
 *  Cloudflare, a session DO holds its own. The replica holds the model, the lanes planned
 *  from the wants of the handles' holders, the demand, the lease that hosts the members
 *  and pages the handles hold, and the heartbeat that renews the lease and checks the
 *  authority again. Each handle keeps its permissions, its tail, the stubs it opened and its
 *  listeners. A replica that no handle observes, owns a member through or tails runs no
 *  heartbeat and holds no lane; it lives while a handle holds it. */
class RoomReplica implements ServerModelOwner, LanePlanOwner, AuthoritySyncOwner {
  /** The incarnation's replica on this channel host, while a handle or its own work holds it. */
  static of(inc: string): RoomReplica | undefined {
    return replicasHere().get(inc)?.deref()
  }

  /** The incarnation's replica: the one held, else a new one seeded with what the caller read. */
  static seeded(roomId: string, config: RoomConfigRecord, stored: StoredRoomMeta, seed: RoomSeed): RoomReplica {
    const held = RoomReplica.of(config.inc)
    if (held !== undefined) return held
    const incarnation = { id: roomId, inc: config.inc, hold: config.hold }
    const replica = new RoomReplica({ incarnation, stored, seed })
    const replicas = replicasHere()
    replicas.set(config.inc, new WeakRef(replica))
    collected.register(replica, { replicas, inc: config.inc })
    return replica
  }

  readonly incarnation: RoomIncarnation
  readonly model: RoomModel
  private readonly incomingDemand: RoomDemand
  private readonly publishedTracks = new PublishedTracks()
  /** This process's demand to the other processes, and theirs to `incomingDemand`. */
  private readonly demandExchange: DemandExchange
  /** The members' presence between this process, the others and the pages here. */
  readonly presenceExchange: PresenceExchange
  private readonly lanePlan: LanePlan
  /** Who is at each page holding the room here. */
  private readonly pages: PageIndex
  private readonly authority: AuthoritySync
  private readonly heartbeat: RoomHeartbeat
  private readonly staleReads: StaleReads
  private readonly roster: RosterStream
  /** Hosts the members the handles join and the pages' views. */
  private readonly replicaLease: ReplicaLease
  /** This server's part in running the room's host (`Room.host()`). */
  readonly host: RoomHost
  /** What packages keep in the room, as far as it is open here. */
  private readonly parts: RoomParts
  /** In-flight `send(…, { ack: true })`s; a leave of either end, or a
   *  close, fails the ones it strands. */
  private readonly acks = new PendingDmAcks()
  /** Every handle's attached stubs. */
  private readonly stubs = new Set<RoomStub>()
  /** The clients the roster and its events reach: every attached stub, and
   *  each participant stub whose participant someone receives a track of,
   *  so its page names them. */
  private readonly rosterClients = new Set<RoomStub | RoomParticipantStub>()
  /** The handle holding each member it joined. */
  private readonly owners = new Map<string, RoomHandle>()
  /** The seq of the last frame each owned member's inbox delivered, 0 before its first. */
  private readonly inboxSeqs = new Map<string, number>()
  /** The handles that observe the room (a client stub, a participant or a listener) or
   *  hold a tail. The replica keeps it in its own methods that a handle's change goes
   *  through, and holds them while they are served. */
  private readonly served = new Set<RoomHandle>()
  /** The served handles that take what a lane carries: those with a listener or a tail. A
   *  message goes to each, so it costs nothing per handle that takes none. */
  private readonly receivers = new Set<RoomHandle>()
  /** Null unless a lane that brings messages dropped. */
  private missed: MissedDeliveries | null = null
  /** What the served handles are to the room, which the lane plan reads. */
  private readonly roles = {
    observed: false,
    listened: false,
    presenceListened: false,
    tailHeld: false,
    owned: this.owners,
  }

  /** What failed is done again at the next check-in, which comes sooner. */
  private readonly onFailed = () => this.heartbeat.sooner()

  private constructor({ incarnation, stored, seed }: RoomReplicaOptions) {
    this.incarnation = incarnation
    const { onFailed } = this
    this.replicaLease = new ReplicaLease({ incarnation, onFailed })
    this.host = new RoomHost({ replica: this, lease: this.replicaLease.lease, onFailed })
    this.parts = new RoomParts(this.replicaLease)
    this.model = new RoomModel({
      roomId: incarnation.id,
      meta: stored.entries,
      seed,
      metaSeq: stored.seq,
      owner: this,
    })
    this.incomingDemand = new RoomDemand({
      ownedMembers: this.owners,
      publishedTracks: this.publishedTracks,
    })
    this.demandExchange = new DemandExchange({ incarnation, incomingDemand: this.incomingDemand, onFailed })
    const { model, demandExchange } = this
    this.presenceExchange = new PresenceExchange({
      incarnation,
      model,
      instance: demandExchange.outgoingDemand.instance,
    })
    this.pages = new PageIndex({ model })
    this.lanePlan = new LanePlan({
      owner: this,
      roles: this.roles,
      incarnation,
      model,
      demandExchange,
      presenceExchange: this.presenceExchange,
      pages: this.pages,
    })
    const { lanePlan } = this
    this.roster = new RosterStream({ model, clients: this.rosterClients })
    this.authority = new AuthoritySync({
      owner: this,
      incarnation,
      roster: this.roster,
      model,
      lanePlan,
    })
    this.heartbeat = new RoomHeartbeat({
      replicaLease: this.replicaLease,
      host: this.host,
      parts: this.parts,
      incarnation,
      model,
      lanePlan,
      demandExchange,
      authority: this.authority,
      held: () => {
        if (!lanePlan.cut) return this.missed?.outage
      },
    })
    this.staleReads = new StaleReads({ model, lanePlan })
  }

  /** A new handle on this view, given the parts of it a handle and its
   *  stubs, participants and writes use; a run of the room's host has one of its own,
   *  with its claim. */
  handle(claim: string | null = null): ServerRoom {
    return new ServerRoom({
      replica: this,
      lanePlan: this.lanePlan,
      roster: this.roster,
      incomingDemand: this.incomingDemand,
      acks: this.acks,
      replicaLease: this.replicaLease,
      claim,
    })
  }

  /** A new handle on a view other handles share, which catches up with the authority
   *  first unless it is current: its reads and writes, and those of a refresh it waits
   *  on, are steps of the call `store` is of. */
  async sharedHandle(store: RoomStore): Promise<ServerRoom> {
    await this.authority.catchUp(store)
    this.staleReads.caughtUp()
    return this.handle()
  }

  /** The view shows every member that joined until now. */
  async catchUpMembers(): Promise<void> {
    await this.authority.catchUpMembers()
    this.staleReads.caughtUp()
  }

  /** A handle's read, which warns once if the view is a heartbeat older than
   *  its last `Room.get()` and unfollowed. */
  read(): void {
    this.staleReads.read()
  }

  /** Keeps `served`, `receivers` and the roles the lane plan reads current with the
   *  handle. Every transition of a handle runs it after the handle changed (the rule is
   *  beside `RoomHandle`'s collections). */
  handleChanged(handle: RoomHandle): void {
    handle.syncFields()
    const tailHeld = handle.holdsTail()
    const served = handle.isObserved() || tailHeld
    toggle(this.served, handle, served)
    toggle(this.receivers, handle, handle.state.listenerCount > 0 || tailHeld)
    // A server-side room is its own page while it is served.
    if (served) this.placeAtPage(handle.local)
    else this.leavePage(handle.local)
    this.syncRoles()
  }

  private syncRoles(): void {
    const roles = this.roles
    roles.observed = this.parts.isAnyOpen
    roles.listened = false
    roles.presenceListened = false
    roles.tailHeld = false
    for (const served of this.served) {
      roles.observed ||= served.isObserved()
      roles.listened ||= served.state.listenerCount > 0
      roles.presenceListened ||= served.state.wantsPresence
      roles.tailHeld ||= served.holdsTail()
    }
  }

  own(member: string, handle: RoomHandle): void {
    this.handleChanged(handle)
    this.pageEndChanged(handle.local, member)
    this.owners.set(member, handle)
    // A member's id is fresh at each join, so its inbox starts before seq 1.
    this.inboxSeqs.set(member, 0)
    this.incomingDemand.owned(member)
  }

  /** The handle let the member go: it owns it here no more, and the member's lanes follow. */
  release(member: string, handle: RoomHandle): void {
    this.handleChanged(handle)
    this.disown(member, handle)
    this.lanePlan.memberReleased(member)
  }

  /** Opens the part `name` here for `owner`, null while the part is being closed. */
  async openPart(name: string, owner: PartOwner): Promise<RoomPart | null> {
    if (this.model.closed) throw roomClosedError(this.incarnation.id)
    const part = new RoomPart({ replica: this, lease: this.replicaLease.lease, onFailed: this.onFailed, name, owner })
    this.parts.add(part)
    this.partsChanged()
    let isOpen = false
    try {
      isOpen = await part.open()
    } finally {
      if (!isOpen) await part.leave()
    }
    if (!isOpen) return null
    return part
  }

  /** Resolves once the part's host has what this server made of it. */
  async handInPart(name: string): Promise<void> {
    await this.parts.handIn(name)
  }

  /** The part is open here no more. */
  partLeft(part: RoomPart): void {
    if (this.parts.remove(part)) this.partsChanged()
  }

  private partsChanged(): void {
    this.syncRoles()
    this.lanePlan.syncLanes()
  }

  /** Whether the end at the page `key` names that holds `member` may show `member`'s
   *  presence, whatever it is now, as the app's rule decides. */
  allowsPresence(key: string, member: string): boolean {
    const serialized = this.model.entry(member)?.presence
    let presence: PresenceState = {}
    if (serialized) presence = readPresence(serialized)
    return this.pages.endHolding(key, member)?.allowsPresence?.(member, presence) === true
  }

  /** Whether this server has a page or a participant of the room, other than those of the
   *  host's run. */
  get isHeld(): boolean {
    if (this.stubs.size > 0) return true
    for (const owner of this.owners.values()) if (owner.claim === null) return true
    return false
  }

  /** Forgets the member here: its owner, its inbox seq, its demand and its published tracks. */
  private disown(member: string, handle: RoomHandle): void {
    if (this.owners.get(member) !== handle) return
    this.owners.delete(member)
    this.inboxSeqs.delete(member)
    this.incomingDemand.forgetMember(member)
    this.publishedTracks.forget(member)
    this.host.someoneLeft()
  }

  /** The handle's stub attached at the page `page` names: its view is
   *  written and its wants planned. */
  attachStub(handle: RoomHandle, stub: RoomStub, page: string): void {
    this.handleChanged(handle)
    this.stubs.add(stub)
    this.rosterClients.add(stub)
    this.replicaLease.hostView(stub.end)
    this.placeAtPage(stub, page)
    this.lanePlan.holderChanged(stub)
  }

  /** The stub's client attached: the roster is read again unless the view is
   *  current, which tells every client its drift, and the client gets the room's
   *  meta, the demand for the members it holds, and the presence it missed. */
  onStubAttached(stub: RoomStub): void {
    void this.authority.ensureRoster().catch(reportRoomError)
    this.presenceExchange.attached(stub)
    stub.relayEvent({ __r: 'update', seq: this.model.metaSeq, meta: this.model.metaEntries() })
    for (const member of stub.heldMembers()) {
      stub.relayEvent({
        __r: 'demand-state',
        member,
        tracks: watchStates(this.incomingDemand.watchesOf(member)),
      })
    }
  }

  /** The handle's stub detached: its view is removed and its wants dropped. */
  detachStub(handle: RoomHandle, stub: RoomStub): void {
    this.handleChanged(handle)
    this.leavePage(stub)
    this.stubs.delete(stub)
    this.host.someoneLeft()
    this.rosterClients.delete(stub)
    void this.replicaLease.dropView(stub.end)
    this.lanePlan.holderGone(stub)
    this.presenceWanted(stub, null)
  }

  /** Whose presence the stub's page wants, `null` for none, which
   *  the presence lane follows. */
  presenceWanted(stub: RoomStub | RoomParticipantStub, wants: MemberWants | null): void {
    if (this.presenceExchange.want(stub, wants)) this.lanePlan.syncLanes()
  }

  /** A handle's `onPresence()` listeners came or went, which the presence lane follows. */
  presenceListened(handle: RoomHandle): void {
    this.handleChanged(handle)
    this.lanePlan.syncLanes()
  }

  /** The participant stub's client gets the roster as this view knows it, then each
   *  roster event, until `unfollowRoster()`. */
  async followRoster(stub: RoomParticipantStub): Promise<void> {
    if (this.rosterClients.has(stub)) return
    this.rosterClients.add(stub)
    await this.authority.ensureRoster()
    this.roster.sendTo(stub)
  }

  unfollowRoster(stub: RoomParticipantStub): void {
    this.rosterClients.delete(stub)
  }

  /** The end is at the page `key` names, or at its own (`PageIndex.place`); its page's
   *  people and wants are told in the next planning pass. */
  placeAtPage(end: PageEnd, key?: string): void {
    this.suppressionChanged(this.pages.place(end, key))
  }

  leavePage(end: PageEnd): void {
    this.suppressionChanged(this.pages.remove(end))
  }

  /** Whether the end holds `member`, or doesn't get its own messages back, may have changed. */
  pageEndChanged(end: PageEnd, member: string): void {
    this.suppressionChanged(this.pages.endChanged(end, member))
  }

  /** A page's ends stopped or started getting `members`' own messages back:
   *  the next planning pass recounts them. */
  private suppressionChanged(members: Set<string>): void {
    for (const member of members) this.lanePlan.memberChanged(member)
    this.lanePlan.attributionChanged()
  }

  /** A handle's tail started or ended: text ingestion follows it, ready
   *  once the returned promise resolves. */
  tailChanged(handle: RoomHandle): Promise<void> {
    this.handleChanged(handle)
    this.lanePlan.syncLanes()
    return this.lanePlan.semanticReady
  }

  /** The member a handle admits gets its inbox, which delivers (within the
   *  horizon) when this resolves. */
  async openInbox(member: string): Promise<void> {
    const ready = this.lanePlan.memberOwned(member)
    if (ready !== undefined) await withinRoomHorizon(ready)
  }

  /** The member's publish on `track` goes out after the planning pass that would carry it
   *  here, if one runs (else null), within the member's named-track limit; a new track
   *  joins what its every-track readers cover. */
  admitTrack(member: string, track: string): Promise<void> | null {
    const planned = this.lanePlan.lanePlanned(member, track)
    if (planned !== null) return this.publishOnTrackAfter(planned, member, track)
    this.publishOnTrack(member, track)
    return null
  }

  private async publishOnTrackAfter(planned: Promise<void>, member: string, track: string): Promise<void> {
    await planned
    this.publishOnTrack(member, track)
  }

  private publishOnTrack(member: string, track: string): void {
    if (this.publishedTracks.add(member, track)) this.incomingDemand.published(member, track)
  }

  /** Applies a roster event to the model and relays what it changed to the clients: as
   *  its lane carried it when `lane` is given, else as applied. A join and a leave reach them
   *  from `onMemberJoined` and `onMemberLeft`, whatever applied it, and an update as each one
   *  it let apply, in seq order. A failover's rewind of the control lane, and of the meta
   *  cells, which share its slot, makes the view forget its meta seqs. */
  applyControl(event: RoomChangeEvent | AuthorityChange, lane?: { seq: number; body: () => PublishBody }): void {
    if (event.__r === 'rewound') {
      this.model.forgetMetaSeqs()
      for (const [id, owner] of this.owners) owner.metaRewound(id)
      for (const stub of this.stubs) stub.relayEvent({ __r: 'rewound' })
      this.host.rewound()
      this.parts.rewound()
      return
    }
    const relay = () => this.relayControl(event, lane?.body ?? (() => unorderedEventBody(event)))
    switch (event.__r) {
      case 'join': {
        const { replaces = [] } = event
        const join = { member: joinedMember(event), replaces, seq: lane?.seq }
        const ownJoin = lane === undefined && replaces.length === 0
        if (ownJoin || !this.leftToRosterRead({ kind: 'join', ...join })) this.applyJoin(join)
        return
      }
      case 'leave':
        this.applyLeave(event.id, leaveCauseFromWire(event))
        return
      case 'p-meta':
        if (lane !== undefined && this.leftToRosterRead({ kind: 'meta', id: event.id, update: event })) return
        if (this.model.applyParticipantMeta(event.id, event)) relay()
        return
      case 'update':
        for (const applied of this.model.applyRoomUpdate(event)) {
          this.relayControl(applied, () => unorderedEventBody(applied))
        }
        // An update ahead of one before it waits for it, which a read repairs if it never arrives.
        if (this.model.metaWaiting) this.authority.metaWaiting()
        return
      case 'closed':
        // Once every lane is back, the view finds the close again.
        if (this.lanePlan.cut) return
        // What the lanes missed and the replays hold came before the close:
        // it goes out while the views that want it are open.
        this.releaseMissed()
        this.flushReplays()
        if (!this.model.applyClosed()) return
        relay()
        this.teardown()
    }
  }

  private applyJoin({ member, ...join }: Replacement & { seq?: number }): void {
    if (!this.model.applyJoin(member, join)) return
    this.pages.memberChanged(member.id)
    this.lanePlan.attributionChanged()
    this.lanePlan.memberChanged(member.id)
  }

  /** A leave, as its event says or a write of this server's. */
  applyLeave(id: string, cause: LeaveCause): void {
    if (!this.leftToRosterRead({ kind: 'leave', id, cause })) this.model.applyLeave(id, cause)
  }

  /** While what the lanes missed waits, only a roster read tells who came and went: what happened
   *  before the lanes were back is known from it alone, and it may show this event already. */
  private leftToRosterRead(event: MembershipEvent): boolean {
    if (this.missed === null) return false
    this.missed.needsRosterRead = true
    this.model.leaveToRosterRead(event)
    return true
  }

  /** A stamp newer than the sender's meta here is the update this view missed so far: it
   *  applies and relays first, so every client here names the sender as of the send. */
  applyStamp(id: string, { fromMeta, fromMetaSeq, fromDisconnected }: SenderStamp): void {
    const hidden = this.model.memberHidden(id)
    if (hidden === null || !this.model.newerStamp(id, fromMetaSeq)) return
    const update: Extract<RoomChangeEvent, { __r: 'p-meta' }> = {
      __r: 'p-meta',
      id,
      meta: fromMeta,
      seq: fromMetaSeq,
    }
    if (fromDisconnected) update.disconnected = true
    if (hidden) update.hidden = true
    this.applyControl(update)
  }

  async replayText(holder: LaneHolder, before: TextWantsChange): Promise<void> {
    if (before.all) return
    // A live message from a sender another want's subscription already delivers
    // would otherwise beat the retained one.
    const hold = holder.replay.hold(null)
    await holdWhile(hold, this.readRetainedText(holder, before, hold))
  }

  private async readRetainedText(holder: LaneHolder, before: TextWantsChange, hold: ReplayHold): Promise<void> {
    await this.authority.ensureRoster()
    // Read retained only after subscription readiness: a racing commit is then
    // retained or live, never lost in the gap.
    await withinRoomHorizon(this.lanePlan.semanticReady)
    const { id, inc } = this.incarnation
    const stored = await getRoomPlane().direct.reads.readRetained(id, inc, SEMANTIC_LANE)
    if (stored === null) return
    const serialized = decodeRoomText(stored.payload)
    const event = decodeDataEnvelope(serialized)
    // A member whose own want didn't change is wanted now only by the
    // new room-wide want, if at all.
    const had = before.members.get(event.from) ?? holder.textDemand().members.has(event.from)
    if (had || !holder.wantsTextFrom(event.from) || !this.model.hasMember(event.from)) return
    // Replay the stored order as-is; the holder admits it only if it is newer than what it has.
    const info = { seq: stored.seq, timestamp: stored.timestamp }
    holder.emitRetainedText(event, info, serialized, hold)
  }

  /** Binary uses the same readiness handoff and stored receipt; its holder dedupes
   *  the live/retained race per (member, track), so a frame it already has is not
   *  delivered again. A want for one member's track reads that lane; any other lists
   *  the retained lanes it covers. As with text, a frame replays only while its
   *  member is in the roster: a leave clears the member's retained frames, and one
   *  read just before that is gone with it. */
  async replayBinary(holder: LaneHolder, change: BinaryWantChange): Promise<void> {
    // A live frame on a lane another want's subscription already delivers
    // would otherwise beat its retained frame.
    const hold = holder.replay.hold(change)
    await holdWhile(hold, this.readRetainedBinary(holder, change, hold))
  }

  private async readRetainedBinary(holder: LaneHolder, change: BinaryWantChange, hold: ReplayHold): Promise<void> {
    const { member, track } = change
    await this.authority.ensureRoster()
    if (member === EVERY_MEMBER) await this.lanePlan.binaryReady()
    else await this.lanePlan.pairsReady(member, track)
    let lanes: LaneId[]
    if (member !== EVERY_MEMBER && track !== EVERY_TRACK) {
      lanes = [{ kind: 'binary', member, track }]
    } else {
      let of: RetainedOf | undefined
      if (member !== EVERY_MEMBER) of = { member }
      else if (track !== EVERY_TRACK) of = { track }
      const { id, inc } = this.incarnation
      lanes = await getRoomPlane().direct.reads.listRetained(id, inc, of)
    }
    // A frame is admitted by its member and track, so the reads may end in any order.
    await eachInFlight(lanes, (lane) => this.replayRetainedLane(lane, holder, hold))
  }

  private async replayRetainedLane(lane: LaneId, holder: LaneHolder, hold: ReplayHold): Promise<void> {
    if (lane.kind !== 'binary' || !holder.wantsBinary(lane.member, lane.track)) return
    const { id, inc } = this.incarnation
    const stored = await getRoomPlane().direct.reads.readRetained(id, inc, lane)
    // An unsubscribe during the read leaves nothing to deliver to, and no receipt to keep.
    if (stored === null || !holder.wantsBinary(lane.member, lane.track)) return
    if (!this.model.hasMember(lane.member)) return
    const framed = stored.payload
    const frame = decodeBinaryFrame(framed)
    assert(frame)
    holder.emitRetainedBinary(frame, { seq: stored.seq, timestamp: stored.timestamp }, framed, hold)
  }

  // What the replica's parts ask of it

  /** `LanePlanOwner`: a lane's frame, to the handler for its kind. */
  laneDelivered(delivery: LaneDelivery, info: OrderingInfo, lane: LaneSubscription): void {
    if (this.missed !== null && delivery.kind !== 'control') return this.holdMissed(this.missed, delivery, info, lane)
    switch (delivery.kind) {
      case 'control':
        return this.onControl(delivery.text, info)
      case 'semantic':
        return this.onTextData(delivery.text, info)
      case 'inbox':
        return this.onDm(delivery.text, info)
      case 'binary':
        return this.onBinary(delivery.framed, info)
    }
  }

  private holdMissed(
    missed: MissedDeliveries,
    delivery: Exclude<LaneDelivery, { kind: 'control' }>,
    info: OrderingInfo,
    lane: LaneSubscription,
  ): void {
    const deliver = () => this.laneDelivered(delivery, info, lane)
    const time = info.timestamp
    let bytes: number
    let key: string
    let from: string | null
    if (delivery.kind === 'binary') {
      // A subscription can carry many lanes, and a lane can switch subscriptions.
      const frame = decodeBinaryFrame(delivery.framed)
      assert(frame)
      from = frame.from
      key = encodeLaneKey({ kind: 'binary', member: from, track: frame.track })
      bytes = heldWeight(delivery.framed)
    } else {
      from = senderOf(delivery)
      key = encodeLaneKey(lane.address)
      bytes = heldTextWeight(delivery.text)
    }
    if (!missed.hold(bytes, key, { time, from, deliver })) this.disconnect()
  }

  private releaseMissed(replacements?: Replacements): void {
    const { missed } = this
    if (missed === null) return
    this.missed = null
    // A listener made as someone joined holds their messages, which a leave would drop.
    missed.deliver((replacement) => {
      this.flushReplays()
      this.applyJoin(replacement)
    }, replacements)
    this.flushReplays()
    this.failUnanswered(missed.askedHost)
  }

  private flushReplays(): void {
    for (const handle of this.receivers) handle.local.replay.flushAll()
    for (const stub of this.stubs) stub.replay.flushAll()
  }

  /** `AuthoritySyncOwner`: what the lanes missed goes out, unless one is cut again. */
  deliverMissed(replacements?: Replacements): boolean {
    if (this.lanePlan.cut) return false
    this.releaseMissed(replacements)
    return true
  }

  /** `AuthoritySyncOwner` */
  heldSenders(): ReadonlySet<string> | undefined {
    return this.missed?.senders
  }

  /** `AuthoritySyncOwner` */
  needsRosterRead(): boolean {
    return this.missed?.needsRosterRead ?? false
  }

  /** `LanePlanOwner`: the first roster read, a hold on what the lanes bring, a
   *  check-in with the room, which finds what the lanes missed, a close too, the end of a
   *  view that missed messages, or the heartbeat, which runs while the lanes need it. */
  laneEvent(event: LaneEvent): void {
    switch (event) {
      case 'roster-needed':
        return void this.authority.refreshMembers().catch(reportRoomError)
      case 'lane-cut':
        this.missed ??= new MissedDeliveries()
        return
      case 'lanes-back':
        return void this.heartbeat.checkInNow()
      case 'gapped':
        return this.disconnect()
      case 'lanes-changed':
        this.staleReads.lanesChanged()
        return this.heartbeat.update()
      case 'control-rewound':
        return this.authority.controlRewound()
      case 'control-subscribed':
        this.authority.controlSubscribed()
        // Else the check-in waits until every lane is back.
        if (!this.lanePlan.cut) void this.heartbeat.checkInNow()
        return
    }
  }

  private onControl(serialized: string, info: OrderingInfo): void {
    const read = this.authority.controlDelivered(info)
    const ctrl = decodeCtrlEnvelope(serialized)
    if (ctrl.__r === 'demand-ask') return this.demandExchange.onAsk(ctrl)
    if (ctrl.__r === 'presence-ask') return this.presenceExchange.onAsk(ctrl)
    if (ctrl.__r === 'host') return this.host.told(ctrl)
    if (ctrl.__r === 'part') return this.parts.told(ctrl.name, ctrl)
    // The read lists the member already, unless it left since.
    if (ctrl.__r === 'join' && read) return
    this.applyControl(ctrl, { seq: info.seq, body: () => orderedBody(serialized, info) })
  }

  private onTextData(serialized: string, info: OrderingInfo): void {
    const envelope = decodeDataEnvelope(serialized)
    if (envelope.fromMetaSeq !== undefined) this.applyStamp(envelope.from, envelope)
    for (const handle of this.receivers) handle.relayData(serialized, envelope, info)
    if (this.stubs.size === 0) return
    const bodies = new MemberMessageBodies({ serialized, info, envelope })
    for (const stub of this.stubs) stub.relayText(serialized, bodies, envelope.from, info)
  }

  private onBinary(framed: Uint8Array, info: OrderingInfo): void {
    const unframed = decodeBinaryFrame(framed)
    assert(unframed)
    for (const handle of this.receivers) handle.local.relayBinary(unframed, info)
    if (this.stubs.size === 0) return
    // Made for the first page that wants the frame: admitting it may end pages,
    // which a frame no page wants must not.
    let body: PublishBody | undefined
    const carried = () => (body ??= trackFrameBody(unframed, framed, info))
    for (const stub of this.stubs) stub.relayBinary(carried, unframed.from, unframed.track, info)
  }

  /** A DM for a member a handle here owns, routed to that handle. */
  private onDm(serialized: string, info: OrderingInfo): void {
    const envelope = decodeInboxEnvelope(serialized)
    this.inboxFrame(envelope.to, info.seq)
    // A reply to one of our own `send(…, { ack: true })`s, riding our inbox back home.
    if (envelope.__r === 'dm-ack') return this.dmAcked(envelope)
    this.owners.get(envelope.to)?.onDm(envelope, serialized, info)
  }

  /** A seq skipped in an owned member's inbox may have been a reply, which its
   *  recipient stored before committing. */
  private inboxFrame(member: string, seq: number): void {
    const last = this.inboxSeqs.get(member)
    if (last === undefined) return
    this.inboxSeqs.set(member, seq)
    if (seq <= last + 1 || !this.acks.waitsOn(member)) return
    void this.settleStoredReplies(member)
  }

  private async settleStoredReplies(member: string): Promise<void> {
    try {
      const replies = takeDmReplies(getRoomPlane().direct, this.incarnation, member)
      for await (const [ackId, reply] of replies) this.acks.settle(ackId, reply)
    } catch (error) {
      reportRoomError(error)
    }
  }

  private dmAcked(envelope: RoomDmAckEnvelope): void {
    this.acks.settle(envelope.ackId, envelope)
    const key = { sender: envelope.to, ackId: envelope.ackId }
    void dropDmReply(getRoomPlane().direct, this.incarnation, key).catch(reportRoomError)
  }

  /** The room has a host, a member as any other. */
  hostJoined(joinedAt: number): void {
    this.applyControl({ __r: 'join', id: this.incarnation.inc, meta: {}, joinedAt, hidden: true })
  }

  /** The host's run ended: it answers nothing more. While what the lanes missed waits, so does
   *  this, as an answer may be in it. */
  hostRunEnded(): void {
    const asked = this.acks.sentToHostUntilNow()
    if (this.missed === null) this.failUnanswered(asked)
    else this.missed.askedHost.push(...asked)
  }

  private failUnanswered(ackIds: readonly string[]): void {
    for (const ackId of ackIds) this.acks.settle(ackId, DM_FAILURE.left)
  }

  private relayControl(event: RoomChangeEvent, carried: () => PublishBody): void {
    if (this.rosterClients.size === 0) return
    const body = carried()
    const hiddenMember = hiddenMemberOf(event)
    for (const client of this.rosterClients) client.relayControl(body, hiddenMember)
  }

  /** A local participant takes each update its member's meta takes here. */
  onMemberMeta(id: string, update: MemberMetaUpdate): void {
    this.owners.get(id)?.acceptMeta(id, update)
  }

  onMemberMetaGap(): void {
    this.authority.memberMetaGap()
  }

  /** Every join of a member new to the view reaches the clients here, once, whatever applied it,
   *  with those they know that it replaces: its page's room is never empty in between. */
  onMemberJoined({ member, replaces }: Replacement): void {
    const join = joinOf(member)
    const known = replaces.filter((id) => this.model.memberHidden(id) === false)
    if (known.length > 0) join.replaces = known
    this.relayControl(join, () => unorderedEventBody(join))
  }

  /** Every leave the model applies, event or reconcile, runs the member's cleanup. A
   *  removal then closes the room's views at each page here it was held at, unless that
   *  page holds another of the room's participants. */
  onMemberLeft(id: string, cause: LeaveCause, hidden: boolean | null): void {
    let removedFrom: ReturnType<PageIndex['pagesHolding']>
    if (cause.type === 'removed') removedFrom = this.pages.pagesHolding(id)
    else removedFrom = []
    this.acks.settleMember(id, DM_FAILURE.left) // strand no waiter on a gone sender or recipient
    this.presenceExchange.forget(id)
    this.parts.memberLeft(id)
    this.pages.memberChanged(id)
    this.lanePlan.attributionChanged()
    for (const handle of this.receivers) handle.local.replay.forgetMember(id)
    const owner = this.owners.get(id)
    if (owner !== undefined) {
      this.disown(id, owner)
      owner.memberLeft(id, cause)
      this.pageEndChanged(owner.local, id)
      this.handleChanged(owner)
    }
    // Every leave of a known member reaches the clients here, once, whatever applied it.
    if (hidden !== null) {
      const leave: Extract<RoomChangeEvent, { __r: 'leave' }> = {
        __r: 'leave',
        id,
        ...leaveCauseToWire(cause),
      }
      if (hidden) leave.hidden = true
      this.relayControl(leave, () => unorderedEventBody(leave))
    }
    for (const stub of this.stubs) {
      if (stub.forgetMember(id)) this.pageEndChanged(stub, id)
      if (stub.forgetWantsOf(id)) this.lanePlan.holderChanged(stub, [id])
    }
    this.lanePlan.memberReleased(id)
    this.pages.closeRemoved(removedFrom, cause)
  }

  /** Messages this view missed are gone, so everyone it serves leaves, as after a drop of
   *  their own that lasted too long. The room goes on, and the next `Room.get()` here gets a
   *  view of its own. */
  private disconnect(): void {
    if (this.model.closed) return
    this.missed?.drop()
    this.missed = null
    replicasHere().delete(this.incarnation.inc)
    for (const stub of [...this.stubs]) stub.end.endGapped()
    this.parts.endAs('failed')
    // The host stays in the room, for another server to run.
    const members = [...this.owners.keys()].filter((id) => id !== this.incarnation.inc)
    this.model.applyClosed({ type: 'disconnected', error: messagesLostError() })
    this.teardown()
    void this.replicaLease.evictDisconnected(members).catch(reportRoomError)
    void this.host.letGo().catch(reportRoomError)
  }

  /** The room closed. Runs once, after the `closed` event has been applied and relayed. */
  private teardown(): void {
    this.acks.settleAll(DM_FAILURE.roomClosed) // no recipient will reply now
    this.parts.endAs('room-closed')
    this.roster.clear()
    this.incomingDemand.close()
    this.publishedTracks.clear()
    for (const [id, owner] of this.owners) this.disown(id, owner)
    for (const handle of [...this.served]) {
      handle.teardown()
      this.handleChanged(handle)
    }
    this.host.close()
    this.demandExchange.close()
    this.presenceExchange.close()
    void this.lanePlan.replan()
  }
}

/** Who sent a message, null for the reply to a private one. */
function senderOf(delivery: Exclude<LaneDelivery, { kind: 'binary' }>): string | null {
  if (delivery.kind === 'semantic') return decodeDataEnvelope(delivery.text).from
  const envelope = decodeInboxEnvelope(delivery.text)
  if (envelope.__r === 'dm') return envelope.from
  return null
}

function messagesLostError(): NetworkError {
  return new NetworkError(
    'Room closed: this server was disconnected from its broadcast backend, and messages sent meanwhile are gone. Get the room again.',
    true,
  )
}

/** Holds the live frames `hold` covers while `reading` reads what is retained. Past the
 *  horizon they go out, and a retained one the read returns later only where none did. */
async function holdWhile(hold: ReplayHold, reading: Promise<void>): Promise<void> {
  try {
    await withinRoomHorizon(reading)
  } finally {
    hold.flush()
  }
}

/** The owner that wrote the event flags a hidden member; room-level events always reach clients. */
function hiddenMemberOf(event: RoomChangeEvent): string | null {
  if (event.__r === 'join' || event.__r === 'leave' || event.__r === 'p-meta') {
    if (event.hidden === true) return event.id
    return null
  }
  return null
}
