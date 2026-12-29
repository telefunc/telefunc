export { RoomModel, departureCause }
export type { MemberEntry, MembershipEvent, ResolvedSender, SenderClaim, RoomModelOwner, ServerModelOwner }
export type { Departure, RosterRead }
export type { Replacement, Replacements, RoomSeed }

import { assert } from '../utils/assert.js'
import { Slice } from './Slice.js'
import { RoomMetaState } from './RoomMetaState.js'
import { MemberMeta, sameValue, wholeUpdate, type MetaRewinds } from './MemberMeta.js'
import { senderSnapshot } from './arguments.js'
import { fieldValue, ownFieldValue } from './participantFields.js'
import type {
  MemberMetaUpdate,
  MemberSnapshot,
  RoomMetaEntry,
  RoomMetaUpdate,
  SenderStamp,
  WholeMemberUpdate,
} from './protocol.js'
import { replacedCause, unknownLeaveCause, type LeaveCause } from './leaveCause.js'
import type { ParticipantMeta, RoomMeta, Sender } from '../types.js'
import type { RoomState } from './RoomState.js'

/** A membership event as this model got it, whether it applied it or not. `seq`: a join's on
 *  the control lane, none for one this side made. */
type MembershipEvent =
  | { kind: 'join'; member: MemberSnapshot; replaces: readonly string[]; seq?: number }
  | { kind: 'leave'; id: string; cause: LeaveCause }
  | { kind: 'meta'; id: string; update: MemberMetaUpdate }

/** A join in place of the members named, who had its identity. */
type Replacement = { member: MemberSnapshot; replaces: readonly string[] }
/** By the member that joined. */
type Replacements = ReadonlyMap<string, Replacement>

/** Why a member left, by id who joined in its place, and who it was, where that is known. */
type Departure = { cause: LeaveCause; replacedBy?: string; member?: MemberSnapshot }

/** A roster as read: its members; the departure of each member that left recently (a server
 *  reads its departing records); `leaving`, the members a server's read left out as their
 *  lease ended: an event tells once they are removed; `senders`, whose messages this side
 *  holds, so that one who joined and left unseen is told too; and `covers`, the control seq
 *  whose every change the read shows. */
type RosterRead = {
  members: MemberSnapshot[]
  departing?: ReadonlyMap<string, Departure>
  leaving?: ReadonlySet<string>
  senders?: ReadonlySet<string>
  covers?: number
}

type MemberEntry = {
  id: string
  /** Stale and echoed `p-meta` events are absorbed. */
  meta: MemberMeta
  joinedAt: number
  identity: string | null
  /** A hidden participant: a member for routing/discovery, excluded from
   *  every roster read (`count`, `snapshot`,
   *  `onJoin`/`onLeave`/`onEmpty`). Any number per room. */
  hidden: boolean
  left: boolean
  leaveCause?: LeaveCause
  /** The values packages set on the member (`defineParticipantField()`),
   *  replaced whole on each set. */
  fields: Readonly<Record<string, unknown>>
  /** Its presence, serialized as it is sent; `null` for none. */
  presence: string | null
}

/** A message's sender: the member's entry, or the snapshot of a sender this model doesn't have. */
type ResolvedSender = { kind: 'member'; entry: MemberEntry } | { kind: 'snapshot'; sender: Sender }
/** Who a message says sent it, and the sender's meta where it was stamped: a DM's
 *  `fromMeta` is null where the room sent it. */
type SenderClaim = { from: string } & Partial<Omit<SenderStamp, 'fromMeta'>> & { fromMeta?: ParticipantMeta | null }

const NO_FIELDS: Readonly<Record<string, unknown>> = Object.freeze({})
/** A member's leave when its room closed, and how a room closes by default. */
const CLOSED: LeaveCause = { type: 'closed' }

/** How the members a close takes leave: as the room closed, but a page's
 *  room that closed because its participant was removed takes the others
 *  as `closed`, since none of them was. */
function departureCause(closed: LeaveCause): LeaveCause {
  if (closed.type === 'removed') return CLOSED
  return closed
}

type RoomSeed = MemberSnapshot[] | null

type RoomModelOptions = {
  roomId: string
  /** In key order. */
  meta: readonly RoomMetaEntry[]
  /** The authoritative roster, or `null` for a view made for a join alone, which
   *  learns it from its first roster read. */
  seed: RoomSeed
  /** How many meta writes `meta` reflects (see `applyRoomUpdate`). */
  metaSeq: number
  closed?: boolean
  owner: RoomModelOwner
}

/** What a model tells and asks the side that holds it. */
interface RoomModelOwner {
  /** Every leave, from an event or a reconciled roster, after every view's callbacks;
   *  `hidden` is null for a member this model didn't know. */
  onMemberLeft(id: string, cause: LeaveCause, hidden: boolean | null): void
  // Only a client answers these: a server reads its rosters whole, and
  // shows each member as the room records it.
  /** A member of a roster still streaming in or applying, which an unstamped message may name. */
  pendingMember?(id: string): MemberSnapshot | undefined
  /** This side's own connection to a member it holds, shown in place of the room's record
   *  of it; `null` for one it doesn't hold. */
  heldConnection?(id: string): boolean | null
  /** This side's own presence for a member it holds, seeded when the member enters the
   *  model; `null` for none. */
  heldPresence?(id: string): string | null
  /** A known member's meta update applied, from an event, an accepted write, a stamp or a
   *  roster: the side hands it to the participant it holds of that member. */
  onMemberMeta(id: string, update: MemberMetaUpdate): void
  // Only a server acts on these (see `ServerModelOwner`): on a client, the server repairs the meta.
  onMemberMetaGap?(): void
  onMemberJoined?(join: Replacement): void
}

/** What a server's model also tells its replica. */
interface ServerModelOwner extends RoomModelOwner {
  /** A member's meta change arrived ahead of one before it, which never
   *  arrived: the next roster read repairs it. */
  onMemberMetaGap(): void
  /** Every join of a member this model didn't know, from an event or a later roster read, before
   *  the leaves of whom it replaces and any view's callback. */
  onMemberJoined(join: Replacement): void
}

/** A room's members, meta and closure as one side knows them, shared by every view over
 *  it. A `join` for a known member or a `leave` for an unknown one changes nothing, so a
 *  snapshot and a concurrent event stream compose without double-firing; each change it
 *  applies reaches every view with listeners. */
class RoomModel {
  readonly roomId: string
  /** Bumped on every observable change (membership, participant meta, room config, closure). Drives
   *  `onChange`/`snapshot()` cache invalidation. */
  private stateVersion = 0
  /** The membership events the in-flight roster read has seen so far. */
  private recording: MembershipEvent[] | null = null
  private readonly members = new Map<string, MemberEntry>()
  private hiddenMembers = 0
  /** The states with a listener: one without has nothing to fire. */
  private readonly states = new Set<RoomState>()
  private readonly owner: RoomModelOwner
  private readonly metaState: RoomMetaState
  /** Shared by the members' metas here and by the local participants of this view. */
  readonly metaRewinds: MetaRewinds = { count: 0 }
  private _rosterKnown: boolean
  /** How the room closed for this model; `null` while it is open. */
  private _closedCause: LeaveCause | null = null
  /** False while a page reconnects. */
  private reachesRoom = true
  private seedCount = 0

  constructor(opts: RoomModelOptions) {
    this.roomId = opts.roomId
    this.metaState = new RoomMetaState({ entries: opts.meta, seq: opts.metaSeq })
    if (opts.closed) this._closedCause = CLOSED
    this.owner = opts.owner
    this._rosterKnown = opts.seed !== null
    for (const member of opts.seed ?? []) this.createEntry(member)
  }

  /** Before the roster is known: the seed count (which excludes hidden
   *  members) adjusted by the events since. */
  get count(): number {
    if (!this._rosterKnown) return this.seedCount
    return this.members.size - this.hiddenMembers
  }

  get closed(): boolean {
    return this._closedCause !== null
  }

  get closedCause(): LeaveCause | null {
    return this._closedCause
  }

  /** Whether the room is open and this side reaches it. */
  get connected(): boolean {
    return this.reachesRoom && !this.closed
  }

  setConnected(connected: boolean): void {
    if (this.closed) return
    this.reachesRoom = connected
    this.bumpState()
  }

  /** Whether this model holds the authoritative member list (vs just a count). */
  get rosterKnown(): boolean {
    return this._rosterKnown
  }

  /** A member's meta and connection, whole, with the revision they were accepted at. */
  acceptedMeta(id: string): WholeMemberUpdate | null {
    const entry = this.members.get(id)
    if (!entry) return null
    return wholeUpdate(entry.meta.seq, entry.meta.object, !entry.meta.connected)
  }

  /** Whether a sender's stamp at `seq` is newer than the member's meta here. */
  newerStamp(id: string, seq: number): boolean {
    return this.members.get(id)?.meta.newerStamp(seq) ?? false
  }

  /** A failover rewound the room's and its members' meta seqs: the next whole meta
   *  of each applies, whatever its seq. */
  forgetMetaSeqs(): void {
    this.metaState.forget()
    this.metaRewinds.count++
    this.bumpState()
  }

  hasMember(id: string): boolean {
    return this.members.has(id)
  }

  /** Null for a member this model doesn't know. */
  memberHidden(id: string): boolean | null {
    return this.members.get(id)?.hidden ?? null
  }

  /** Members currently known, hidden ones included. */
  get memberCount(): number {
    return this.members.size
  }

  /** Member IDs currently known, live. Drives the per-member binary key subscriptions. */
  memberIds(): IterableIterator<string> {
    return this.members.keys()
  }

  /** The member's entry, which its remotes read. */
  entry(id: string): MemberEntry | undefined {
    return this.members.get(id)
  }

  /** Every member's entry, live. */
  entries(): IterableIterator<MemberEntry> {
    return this.members.values()
  }

  /** Every member's entry but the hidden ones', which no roster read lists. */
  visibleEntries(): MemberEntry[] {
    return [...this.members.values()].filter((entry) => !entry.hidden)
  }

  /** A member `memberIds()` listed, as a roster carries it. */
  memberSnapshot(id: string): MemberSnapshot {
    const entry = this.members.get(id)
    assert(entry !== undefined)
    const { meta, joinedAt, identity, hidden } = entry
    const member: MemberSnapshot = { id, meta: meta.object, joinedAt, metaSeq: meta.seq, identity }
    if (hidden) member.hidden = true
    if (!meta.connected) member.disconnected = true
    return member
  }

  /** The meta of a member this model knows. */
  metaOf(id: string): ParticipantMeta | undefined {
    return this.members.get(id)?.meta.object
  }

  /** Bumped on every observable change: a roster read at one version lists the
   *  same members as any other read at it. */
  get version(): number {
    return this.stateVersion
  }

  /** A member's presence, serialized, or `null` for none; returns whether it changed. One
   *  for a member this model doesn't know is dropped: a leave took it with the member, and
   *  one another process relayed before the member's join reached this one shows at the
   *  member's next change. */
  setPresence(id: string, serialized: string | null): boolean {
    const entry = this.members.get(id)
    if (!entry || entry.presence === serialized) return false
    entry.presence = serialized
    for (const state of [...this.states]) state.presenceChanged(entry)
    return true
  }

  /** The entry of a revived `RemoteParticipant`: the member's, where this room has it.
   *  A room arrives with its whole roster, so a member it doesn't have had left before
   *  the response: it revives as one that left. Only a hidden member handed to this
   *  side, which no roster lists, is added. */
  entryFromSnapshot(snap: MemberSnapshot): MemberEntry {
    const existing = this.members.get(snap.id)
    if (existing) return existing
    if (snap.hidden && !this.closed) {
      const entry = this.createEntry(snap)
      this.bumpState()
      return entry
    }
    const entry = newEntry(snap, this.metaRewinds)
    entry.left = true
    // A closed room has no members: one it hands out left with it.
    if (this._closedCause !== null) entry.leaveCause = departureCause(this._closedCause)
    else entry.leaveCause = unknownLeaveCause()
    return entry
  }

  /** A state's listeners start or stop: only a state with one hears the changes. */
  listen(state: RoomState, on: boolean): void {
    if (on) this.states.add(state)
    else this.states.delete(state)
  }

  /** State changed observably: invalidate the snapshot and tell `onChange` subscribers. */
  private bumpState(): void {
    this.stateVersion++
    for (const state of [...this.states]) state.changed()
  }

  /** As this side shows it: its own connection to a member it holds, the
   *  room's record for any other. None once it left. */
  isConnected(entry: MemberEntry): boolean {
    if (entry.left) return false
    return this.owner.heldConnection?.(entry.id) ?? entry.meta.connected
  }

  /** This side's own connection to a member it holds changed from
   *  `wasConnected`, or `null` for one it didn't hold. */
  heldConnectionChanged(id: string, wasConnected: boolean | null): void {
    const entry = this.members.get(id)
    if (!entry || this.isConnected(entry) === (wasConnected ?? entry.meta.connected)) return
    this.bumpState()
    this.memberChanged(entry)
    this.connectionChanged(entry)
  }

  /** A package's field of a member, kept as Room's own copy, frozen deeply. A value equal
   *  to the member's changes nothing, and one for a member this model doesn't know is
   *  dropped: the package's source sets it again with the member. */
  setField(id: string, name: string, value: unknown): void {
    const entry = this.members.get(id)
    if (!entry || sameValue(fieldValue(entry.fields, name), value)) return
    entry.fields = Object.freeze({ ...entry.fields, [name]: ownFieldValue(value) })
    this.bumpState()
    this.memberChanged(entry)
  }

  private memberChanged(entry: MemberEntry): void {
    for (const state of [...this.states]) state.memberChanged(entry)
  }

  private connectionChanged(entry: MemberEntry): void {
    for (const state of [...this.states]) state.connectionChanged(entry)
  }

  /** Records the membership events this model gets into the returned list,
   *  until `stopRecordingMembership()`. */
  recordMembership(): readonly MembershipEvent[] {
    assert(this.recording === null)
    this.recording = []
    return this.recording
  }

  stopRecordingMembership(): void {
    this.recording = null
  }

  /** An event this model doesn't apply: a roster read under way tells it, or the next one. */
  leaveToRosterRead(event: MembershipEvent): void {
    this.recording?.push(event)
  }

  /** Tells who `replaces` names that they left, then that the member joined. It counts from
   *  the first of them on, so no listener hears of an empty room in between. */
  applyJoin(
    member: MemberSnapshot,
    { replaces = [], seq }: { replaces?: readonly string[]; seq?: number } = {},
  ): boolean {
    this.recording?.push({ kind: 'join', member, replaces, seq })
    if (this.closed) return false
    // A known member's join echo has nothing new: its meta is the
    // admission meta, frozen before any rule.
    if (this.members.has(member.id)) return false
    const entry = this.createEntry(member)
    // pre-roster, `count` is the seed adjusted by applied events
    if (!entry.hidden && !this._rosterKnown) this.seedCount++
    this.owner.onMemberJoined?.({ member, replaces })
    for (const id of replaces) this.leave(id, replacedCause())
    this.bumpState()
    // A hidden participant is no join event (no count, no `onJoin`), but
    // the roster changed, so `onChange` fires.
    if (entry.hidden) return true
    for (const state of [...this.states]) state.joined(entry)
    return true
  }

  applyLeave(id: string, cause: LeaveCause): void {
    this.recording?.push({ kind: 'leave', id, cause })
    this.leave(id, cause)
  }

  private leave(id: string, cause: LeaveCause): void {
    const entry = this.members.get(id)
    if (entry) this.removeEntry(entry, cause)
    this.owner.onMemberLeft(id, cause, entry?.hidden ?? null)
  }

  private removeEntry(entry: MemberEntry, cause: LeaveCause): void {
    const wasConnected = this.isConnected(entry)
    entry.left = true
    entry.leaveCause = cause
    this.members.delete(entry.id)
    if (entry.hidden) this.hiddenMembers--
    // A hidden participant's leave is no leave event either; its own
    // handlers and listener release still run.
    if (!entry.hidden && !this._rosterKnown) this.seedCount = Math.max(0, this.seedCount - 1)
    this.bumpState()
    if (wasConnected) this.memberChanged(entry)
    for (const state of [...this.states]) state.left(entry, cause)
  }

  /** Applies updates in seq order (see `MemberMeta.apply`): the origin's echo (same seq)
   *  and events arriving behind a fresher reconcile are absorbed. */
  applyParticipantMeta(id: string, update: MemberMetaUpdate): boolean {
    this.recording?.push({ kind: 'meta', id, update })
    const entry = this.members.get(id)
    if (!entry) return false
    const wasConnected = this.isConnected(entry)
    const applied = entry.meta.apply(update)
    if (applied === 'gap') this.owner.onMemberMetaGap?.()
    if (applied === 'stale' || applied === 'gap') return false
    // An equal value, as a write that raced another may bring, changes nothing anyone reads.
    if (applied === 'changed') this.bumpState()
    this.owner.onMemberMeta(id, update)
    if (applied === 'unchanged') return true
    const connectionChanged = this.isConnected(entry) !== wasConnected
    // The room's record of a connection this side holds itself changes nothing it shows.
    if (connectionChanged || update.connected === undefined) this.memberChanged(entry)
    if (connectionChanged) this.connectionChanged(entry)
    return true
  }

  /** Applies updates in `seq` order (see `RoomMetaState.apply`), so every model
   *  converges; returns the ones applied. */
  applyRoomUpdate(update: RoomMetaUpdate): RoomMetaUpdate[] {
    const applied = this.metaState.apply(update)
    if (applied.length > 0) this.bumpState()
    return applied
  }

  /** Built when read, and kept until the next change. */
  get meta(): RoomMeta {
    return this.metaState.object
  }

  /** In key order, as a snapshot or a whole `update` carries it. */
  metaEntries(): RoomMetaEntry[] {
    return this.metaState.entries()
  }

  /** How many meta writes this model's meta reflects (serialized into room snapshots). */
  get metaSeq(): number {
    return this.metaState.seq
  }

  get metaWaiting(): boolean {
    return this.metaState.waiting
  }

  /** Room closed: member-level cleanup callbacks run (decoders etc.), then `onClose`.
   *  Room-level `onLeave`/`onEmpty` intentionally don't fire: `onClose` is the signal. */
  applyClosed(cause: LeaveCause = CLOSED): boolean {
    if (this.closed) return false
    const departed = [...this.members.values()]
    // Before the room is closed: the page's own participant isn't connected then.
    const connected = departed.filter((entry) => this.isConnected(entry))
    this._closedCause = cause
    const departure = departureCause(cause)
    this._rosterKnown = true // authoritatively empty
    this.members.clear()
    this.hiddenMembers = 0
    this.bumpState()
    // State and snapshot are already closed-and-empty when cleanup callbacks run.
    for (const entry of departed) {
      entry.left = true
      entry.leaveCause = departure
    }
    for (const entry of connected) this.memberChanged(entry)
    for (const state of [...this.states]) state.closed(departed, cause, departure)
    return true
  }

  /** A message's sender as of its send: a stamp newer than the member's meta here
   *  applies first, as the meta update it is. Unstamped, the sender is one this model
   *  was sent, maybe in a roster still applying. */
  resolveSender({ from, fromMeta, fromMetaSeq, fromIdentity, fromDisconnected }: SenderClaim): ResolvedSender {
    const entry = this.members.get(from)
    if (fromMeta !== undefined && fromMeta !== null && fromMetaSeq !== undefined) {
      if (!entry) {
        return { kind: 'snapshot', sender: senderSnapshot(from, fromMeta, fromIdentity ?? null) }
      }
      if (entry.meta.newerStamp(fromMetaSeq)) {
        this.applyParticipantMeta(from, wholeUpdate(fromMetaSeq, fromMeta, fromDisconnected === true))
      }
      return { kind: 'member', entry }
    }
    const pending = this.owner.pendingMember?.(from)
    if (entry) {
      if (pending !== undefined && pending.metaSeq > entry.meta.seq) {
        this.applyParticipantMeta(from, wholeUpdate(pending.metaSeq, pending.meta, pending.disconnected === true))
      }
      return { kind: 'member', entry }
    }
    assert(pending !== undefined)
    return {
      kind: 'snapshot',
      sender: senderSnapshot(from, pending.meta, pending.identity ?? null),
    }
  }

  /** The first roster loads silently; later ones narrate the drift they correct as
   *  events. Runs `reconcilingRoster` a `ROOM_PLAN_SLICE_MS` slice per turn; null
   *  if the room closed between slices. */
  async reconcileRoster(
    roster: RosterRead,
    events: readonly MembershipEvent[],
    joined?: (replacements: Replacements) => boolean,
  ): Promise<boolean | null> {
    const steps = this.reconcilingRoster(roster, events, joined)
    const slice = new Slice()
    let step = steps.next()
    for (; step.done !== true; step = steps.next()) {
      if (!slice.over) continue
      await slice.next()
      if (this.closed) return null
    }
    return step.value
  }

  /** Reconciles with a roster read a member per step, the membership `events` since the
   *  read began, which may grow between steps, replayed onto it first, so no step undoes
   *  one. What it corrects is told in one order, so that nobody who is there is missing in
   *  between: who joined, then who replaced whom, then who left. `joined` runs after the
   *  first, may tell a replacement itself, and answers whether the rest goes on. Returns
   *  whether a drift was narrated. */
  private *reconcilingRoster(
    roster: RosterRead,
    events: readonly MembershipEvent[],
    joined: (replacements: Replacements) => boolean = () => true,
  ): Generator<void, boolean> {
    const read = new ReplayedRoster()
    for (const member of roster.members) {
      read.members.set(member.id, member)
      yield
    }
    for (const [id, departure] of roster.departing ?? []) {
      read.depart(id, departure, this.members.get(id)?.identity ?? departure.member?.identity)
    }
    const { covers = 0, senders = [] } = roster
    // The first roster narrates nothing, and `count` stays the seed until its members are in.
    const narrate = this._rosterKnown
    let narratedDrift = false
    let replayed = 0
    const replay = () => {
      for (let event = events[replayed]; event !== undefined; event = events[++replayed]) {
        if (event.kind === 'join' && event.seq !== undefined && event.seq <= covers) continue
        read.replay(event)
        if (event.kind !== 'meta' || !this.members.has(event.id)) continue
        // Its member's step may be over, and this model may have left the event to the read.
        const member = read.members.get(event.id)
        if (member !== undefined) narratedDrift = this.mergeRosterMember(member, narrate) || narratedDrift
      }
    }
    replay()
    const joining: string[] = []
    // A live iteration: a member the replay removes is skipped, one it adds is merged.
    for (const member of read.members.values()) {
      if (narrate && read.mayReplace(member) && !this.members.has(member.id)) {
        joining.push(member.id)
        continue
      }
      narratedDrift = this.mergeRosterMember(member, narrate) || narratedDrift
      yield
      replay()
    }
    const newcomers = new Map<string, MemberSnapshot>()
    for (const id of joining) {
      const member = read.members.get(id)
      if (member !== undefined) newcomers.set(id, member)
    }
    if (narrate) {
      for (const id of senders) {
        const member = read.departing.get(id)?.member
        if (member !== undefined && !this.members.has(id)) newcomers.set(id, member)
      }
    } else {
      this._rosterKnown = true
      this.bumpState()
    }
    const replacements = this.replacementsAmong(newcomers, read)
    for (const member of newcomers.values()) {
      if (replacements.has(member.id)) continue
      this.applyJoin(member)
      narratedDrift = true
    }
    if (!joined(replacements)) return narrate && narratedDrift
    // The joins just told are no events to replay: who departed goes below.
    replayed = events.length
    for (const { member, replaces } of replacements.values()) {
      narratedDrift = true
      // One who left since was told with their messages.
      if (read.members.has(member.id)) this.applyJoin(member, { replaces })
    }
    replay()
    for (const id of [...this.members.keys()]) {
      if (this.members.has(id) && !read.members.has(id)) {
        // No leave event reached this model: its departing record says why it left.
        // Without one, a member whose lease ended is kept for its event. Any
        // other left while this model didn't follow the room, and the record expired
        // since: its cause is `unknown`.
        let cause = read.departing.get(id)?.cause
        if (cause === undefined && !roster.leaving?.has(id)) cause = unknownLeaveCause()
        if (cause !== undefined) {
          this.applyLeave(id, cause)
          narratedDrift = true
        }
      }
      yield
      replay()
    }
    return narrate && narratedDrift
  }

  /** Whom each of `newcomers` replaced, of those told here: past who joined and left unseen in
   *  between, and where nothing tells of such a one, who of the identity joined next. */
  private replacementsAmong(newcomers: ReadonlyMap<string, MemberSnapshot>, read: ReplayedRoster): Replacements {
    const replacements = new Map<string, { member: MemberSnapshot; replaces: string[] }>()
    for (const [id, { replacedBy }] of read.departing) {
      const left = this.members.get(id) ?? newcomers.get(id)
      if (left === undefined || replacedBy === undefined) continue
      let next: string | undefined = replacedBy
      while (next !== undefined && !newcomers.has(next)) next = read.departing.get(next)?.replacedBy
      let member: MemberSnapshot | undefined
      if (next !== undefined) member = newcomers.get(next)
      else member = joinedNext(left, newcomers)
      if (member === undefined) continue
      const replacement = replacements.get(member.id) ?? { member, replaces: [] }
      replacement.replaces.push(id)
      replacements.set(member.id, replacement)
    }
    return replacements
  }

  /** Whether the member's drift was narrated as events. */
  private mergeRosterMember(member: MemberSnapshot, narrate: boolean): boolean {
    const entry = this.members.get(member.id)
    // The first roster's changes move only the version: `onChange` hears of them once it is in.
    if (!entry) {
      if (!narrate) {
        this.createEntry(member)
        this.stateVersion++
        return false
      }
      this.applyJoin(member)
      return true
    }
    if (member.metaSeq <= entry.meta.seq) return false
    const update = wholeUpdate(member.metaSeq, member.meta, member.disconnected === true)
    if (narrate) {
      this.applyParticipantMeta(member.id, update)
      return true
    }
    const applied = entry.meta.apply(update)
    if (applied === 'changed') this.stateVersion++
    if (applied !== 'stale' && applied !== 'gap') this.owner.onMemberMeta(member.id, update)
    return false
  }

  private createEntry(entrySeed: MemberSnapshot): MemberEntry {
    const entry = newEntry(entrySeed, this.metaRewinds)
    entry.presence = this.owner.heldPresence?.(entry.id) ?? null
    this.members.set(entry.id, entry)
    if (entry.hidden) this.hiddenMembers++
    return entry
  }
}

function newEntry(
  { id, meta, joinedAt, metaSeq, identity, hidden, disconnected }: MemberSnapshot,
  rewinds: MetaRewinds,
): MemberEntry {
  return {
    id,
    meta: new MemberMeta({ meta, seq: metaSeq, rewinds, connected: disconnected !== true }),
    joinedAt,
    identity: identity ?? null,
    hidden: hidden === true,
    left: false,
    fields: NO_FIELDS,
    presence: null,
  }
}

/** Who of `newcomers` with the identity of `left` was the next to join. */
function joinedNext(
  left: Pick<MemberSnapshot, 'identity' | 'joinedAt'>,
  newcomers: ReadonlyMap<string, MemberSnapshot>,
): MemberSnapshot | undefined {
  let next: MemberSnapshot | undefined
  for (const member of newcomers.values()) {
    if (member.identity !== left.identity || member.joinedAt <= left.joinedAt) continue
    if (next === undefined || member.joinedAt < next.joinedAt) next = member
  }
  return next
}

/** A roster read with the membership events since replayed onto it. */
class ReplayedRoster {
  readonly members = new Map<string, MemberSnapshot>()
  readonly departing = new Map<string, Departure>()
  /** The identities that were replaced. */
  private readonly replaced = new Set<string>()

  replay(event: MembershipEvent): void {
    if (event.kind === 'join') {
      const { member, replaces } = event
      if (!this.members.has(member.id)) this.members.set(member.id, member)
      for (const id of replaces) this.depart(id, { cause: replacedCause(), replacedBy: member.id }, member.identity)
    } else if (event.kind === 'leave') {
      this.depart(event.id, { cause: event.cause })
    } else {
      this.updateMeta(event.id, event.update)
    }
  }

  depart(id: string, departure: Departure, identity: string | null = null): void {
    const known = this.departing.get(id)
    const { cause, replacedBy = known?.replacedBy, member = this.members.get(id) ?? known?.member } = departure
    this.departing.set(id, { cause, replacedBy, member })
    this.members.delete(id)
    if (replacedBy !== undefined && identity !== null) this.replaced.add(identity)
  }

  /** Whether `member` may have joined in the place of somebody who left. */
  mayReplace({ identity = null }: MemberSnapshot): boolean {
    return identity !== null && this.replaced.has(identity)
  }

  private updateMeta(id: string, update: MemberMetaUpdate): void {
    const member = this.members.get(id)
    if (member === undefined) return
    const meta = new MemberMeta({
      meta: member.meta,
      seq: member.metaSeq,
      connected: member.disconnected !== true,
    })
    const applied = meta.apply(update)
    if (applied === 'stale' || applied === 'gap') return
    const { disconnected, ...rest } = member
    const next: MemberSnapshot = { ...rest, meta: meta.object, metaSeq: meta.seq }
    if (!meta.connected) next.disconnected = true
    this.members.set(id, next)
  }
}
