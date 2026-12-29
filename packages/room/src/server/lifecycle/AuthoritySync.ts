export { AuthoritySync }
export type { AuthorityChange, AuthoritySyncOwner }

import { assert } from '../../utils/assert.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import { createDeferred, raceTimeout, unrefTimer, type OrderingInfo } from 'telefunc/__internal'
import { getRoomPlane } from '../../backend/plane.js'
import type { RoomStore } from '../../backend/RoomStore.js'
import { ROOM_META_REPAIR_MS } from '../common/constants.js'
import type { RoomIncarnation } from '../common/protocol.js'
import type { Replacements, RoomModel } from '../../shared/RoomModel.js'
import type { RoomCtrlEnvelope } from '../../shared/protocol.js'
import { reportRoomError } from '../common/reportRoomError.js'
import { CONTROL_LANE, openConfig } from '../lanes/lanes.js'
import { readDepartures, reapAndReadRoster } from '../store/roster.js'
import { readRoomMeta, readRoomMetaSeq, type StoredRoomMeta } from '../store/meta.js'
import type { LanePlan } from '../lanes/LanePlan.js'
import type { RosterStream } from './RosterStream.js'
assertIsNotBrowser()

/** What the sync's reads found, as the control lane would carry it: newer room meta, the
 *  room closed, or a failover rewound the lane, so the view forgets its meta seqs. */
type AuthorityChange = Extract<RoomCtrlEnvelope, { __r: 'update' | 'closed' }> | { __r: 'rewound' }

/** The replica whose view the sync keeps, which applies what the sync reads. */
interface AuthoritySyncOwner {
  applyControl(change: AuthorityChange): void
  /** Whose messages wait for a roster read, by id, while one is waited for. */
  heldSenders(): ReadonlySet<string> | undefined
  /** Whether the view left an event of who is in the room to a roster read. */
  needsRosterRead(): boolean
  /** The view knows who joined, and `replacements` who joined in place of whom, which it is
   *  still to tell: what its lanes missed goes out. False while a lane is cut. */
  deliverMissed(replacements?: Replacements): boolean
}

type AuthoritySyncOptions = {
  owner: AuthoritySyncOwner
  incarnation: RoomIncarnation
  /** Reconciles a roster read into the view, and sends it to the clients it concerns. */
  roster: RosterStream
  /** Read-only here: every change goes through the owner's methods. */
  model: RoomModel
  lanePlan: LanePlan
}

/** The repairs a gap asks for, each due `ROOM_META_REPAIR_MS` after it. */
type Repair = 'control' | 'meta' | 'memberMeta'

/** A roster refresh under way, with its account of writes: the calls that wait
 *  on it take its writes into theirs. */
type Refresh = { store: RoomStore; done: Promise<void> }

/** Keeps a replica's view in step with the authority: its roster and meta
 *  reads, the repairs a gap asks for, and what the control lane covers,
 *  which the heartbeat checks. */
class AuthoritySync {
  private pendingRefresh: Refresh | null = null
  /** The repairs due `ROOM_META_REPAIR_MS` after the first gap that asked for each. */
  private readonly repairsDue = new Set<Repair>()
  /** Every control seq at or below it reached this view, as a frame or
   *  through a roster read started after it. */
  private covered = 0
  /** The highest control seq delivered, and the first of the delivered run that ends at it. */
  private received = 0
  private runStart = 0
  /** The waits for delivery to reach a seq, each settled once it does or given up. */
  private readonly waiters = new Set<{ seq: number; reached: () => void }>()
  /** The control lane's mark as a check first found it once the current subscription was
   *  ready: what it committed up to then may never arrive on it. Null until found. */
  private baseline: number | null = null

  private readonly owner: AuthoritySyncOwner
  private readonly incarnation: RoomIncarnation
  private readonly roster: RosterStream
  private readonly model: RoomModel
  private readonly lanePlan: LanePlan

  constructor({ owner, incarnation, roster, model, lanePlan }: AuthoritySyncOptions) {
    this.owner = owner
    this.incarnation = incarnation
    this.roster = roster
    this.model = model
    this.lanePlan = lanePlan
  }

  ensureRoster(): Promise<void> {
    if (this.pendingRefresh !== null) return this.pendingRefresh.done
    if (this.model.closed || this.current()) return Promise.resolve()
    return this.refreshMembers()
  }

  /** What a new handle reads of a view it shares: nothing while the view is current, else
   *  the meta and the roster. The roster's refresh, which another caller may have
   *  started, is work of the call `store` is of: its writes count as that call's. */
  async catchUp(store: RoomStore): Promise<void> {
    if (this.model.closed || this.current()) return
    if (!(await this.reconcileMeta(store))) return
    const refresh = this.refresh()
    await store.join(refresh.store, refresh.done)
  }

  async reconcileAuthority(): Promise<void> {
    if (this.model.closed || !(await this.reconcileMeta(getRoomPlane().direct))) return
    await this.refreshMembers()
  }

  /** The control seq this view covers, which a check takes before it reads the authority's. */
  get coveredSeq(): number {
    return this.covered
  }

  /** A check-in found the room closed. */
  roomClosed(): void {
    this.owner.applyControl({ __r: 'closed' })
  }

  /** A check-in found the stored meta at `seq`: read again only once it is past the view's. */
  async checkMeta(seq: number): Promise<void> {
    if (seq <= this.model.metaSeq && !this.model.metaWaiting) return
    await this.reconcileMeta(getRoomPlane().direct)
  }

  /** A refused unique join's check, which reads the control lane's mark itself. */
  async catchUpMembers(): Promise<void> {
    const before = this.covered
    await this.checkCoverage(await this.controlMark(getRoomPlane().direct), before)
  }

  /** The control lane was found at `mark`, once this view covered `before`: the roster is
   *  read again only where that is past what the view covers, or the lane doesn't deliver
   *  to it. One that nothing here needs or is reading stays unread: once needed, it is read
   *  anew. What the lanes missed goes out, after a roster read where there is one. */
  async checkCoverage(mark: number, before: number): Promise<void> {
    if (this.model.closed) return
    // The authority's seq never goes below what a view covered, unless a failover rewound it.
    if (mark < before) {
      this.controlRewound()
      if (!(await this.reconcileMeta(getRoomPlane().direct))) return
    }
    this.baseline ??= mark
    // A read already running may predate the mark.
    if (!this.covers(mark)) await this.pendingRefresh?.done.catch(() => {})
    if (!this.covers(mark)) return await this.refreshMembers()
    this.cover(mark)
    this.owner.deliverMissed()
  }

  /** Whether the view is known to lack nothing up to `mark`, or nothing here needs its roster. */
  private covers(mark: number): boolean {
    if (this.owner.needsRosterRead()) return false
    const unread = !this.model.rosterKnown && this.pendingRefresh === null
    if (unread && !this.lanePlan.needsRoster) return true
    return this.current() && mark <= this.covered
  }

  /** A control frame reached this view. One past a seq that didn't opens a
   *  hole, which a whole read repairs `ROOM_META_REPAIR_MS` later unless
   *  the missing frame arrives meanwhile. Answers whether a completed roster read shows what
   *  it carries. */
  controlDelivered({ seq, rewound }: OrderingInfo): boolean {
    // A driver delivers a lane in order, so a seq at or below the highest
    // one is a failover's rewind.
    if (rewound || seq <= this.received) this.controlRewound()
    const read = seq <= this.covered
    if (seq !== this.received + 1) this.runStart = seq
    this.received = seq
    for (const waiter of this.waiters) if (waiter.seq <= seq) waiter.reached()
    if (seq <= this.covered + 1) this.covered = Math.max(this.covered, seq)
    this.joinRun()
    if (this.covered < this.received) {
      this.repairSoon('control', () => {
        if (this.covered < this.received && !this.model.closed) {
          void this.reconcileAuthority().catch(reportRoomError)
        }
      })
    }
    return read
  }

  /** The control lane's subscription is ready, new or again after a loss. It delivers
   *  only what commits from here on: the check-in that follows finds what it missed. */
  controlSubscribed(): void {
    this.baseline = null
  }

  /** The meta and roster cells share the control lane's slot, so a
   *  failover rewound them with it. */
  controlRewound(): void {
    this.baseline = null
    this.covered = 0
    this.received = 0
    this.runStart = 0
    this.owner.applyControl({ __r: 'rewound' })
  }

  private cover(mark: number): void {
    this.covered = Math.max(this.covered, mark)
    this.joinRun()
  }

  /** The delivered run joins what is covered once nothing is missing between them. */
  private joinRun(): void {
    if (this.runStart <= this.covered + 1) this.covered = Math.max(this.covered, this.received)
  }

  private repairSoon(repair: Repair, run: () => void): void {
    if (this.repairsDue.has(repair)) return
    this.repairsDue.add(repair)
    unrefTimer(
      setTimeout(() => {
        this.repairsDue.delete(repair)
        run()
      }, ROOM_META_REPAIR_MS),
    )
  }

  private async controlMark(store: RoomStore): Promise<number> {
    return (await store.reads.readLaneOrder(this.incarnation.id, this.incarnation.inc, CONTROL_LANE))?.seq ?? 0
  }

  /** A meta change waits on one before it. Unless that one arrives, a whole read repairs the gap
   *  `ROOM_META_REPAIR_MS` after the first wait rather than at the next heartbeat. */
  metaWaiting(): void {
    this.repairSoon('meta', () => {
      const model = this.model
      if (model.metaWaiting && !model.closed) {
        void this.reconcileMeta(getRoomPlane().direct).catch(reportRoomError)
      }
    })
  }

  /** A member's meta change arrived past a gap and was dropped: a roster
   *  read `ROOM_META_REPAIR_MS` after it repairs the member rather than
   *  the next heartbeat's. */
  memberMetaGap(): void {
    this.repairSoon('memberMeta', () => {
      if (!this.model.closed) void this.refreshMembers().catch(reportRoomError)
    })
  }

  /** One roster refresh at a time; concurrent callers join it. A wait that
   *  tells no outcome awaits it alone. */
  refreshMembers(): Promise<void> {
    return this.refresh().done
  }

  private refresh(): Refresh {
    if (this.pendingRefresh === null) {
      let opened: RoomStore | undefined
      const done = getRoomPlane().call((store) => {
        opened = store
        return this.refreshOnce(store)
      })
      assert(opened !== undefined) // `call()` hands its work the store before it awaits anything
      this.pendingRefresh = { store: opened, done }
    }
    return this.pendingRefresh
  }

  private async refreshOnce(store: RoomStore): Promise<void> {
    try {
      await this.runMemberRefresh(store)
    } finally {
      this.pendingRefresh = null
    }
  }

  /** Waits for the frames on their way behind a roster read, so that they tell what they
   *  carry themselves: at most `ROOM_META_REPAIR_MS`, past which they are lost and the
   *  read tells it. What the lane committed before the current subscription never
   *  arrives. A view the lane doesn't deliver to, or whose check-in is still to find where
   *  it started, or a first roster, which narrates nothing, waits for nothing. */
  private async framesUnderWay(): Promise<void> {
    const { baseline } = this
    if (baseline === null || !this.current()) return
    const mark = await this.controlMark(getRoomPlane().direct)
    if (mark <= Math.max(baseline, this.received, this.covered)) return
    const reached = createDeferred()
    const waiter = { seq: mark, reached: () => reached.resolve() }
    this.waiters.add(waiter)
    try {
      await raceTimeout(reached.promise, ROOM_META_REPAIR_MS, () => {})
    } finally {
      this.waiters.delete(waiter)
    }
  }

  /** The roster is known, and the control lane delivers every change since. */
  private current(): boolean {
    return this.model.rosterKnown && this.lanePlan.observing && this.lanePlan.controlEstablished
  }

  /** The stored meta, applied if newer, and read whole only when it holds a write the
   *  view lacks or one waits. False once the room is gone. */
  async reconcileMeta(store: RoomStore): Promise<boolean> {
    const { id, inc } = this.incarnation
    const readingHead = store.reads.readHead(id)
    let readingSeq: Promise<number | null> | null = null
    if (!this.model.metaWaiting) readingSeq = readRoomMetaSeq(store, id, inc)
    const [head, seq] = await Promise.all([readingHead, readingSeq])
    const config = openConfig(head, inc)
    if (config !== null && seq !== null && seq <= this.model.metaSeq) return true
    let stored: StoredRoomMeta | null = null
    if (config !== null) stored = await readRoomMeta(store, id, config)
    if (stored === null) {
      this.roomClosed()
      return false
    }
    this.owner.applyControl({ __r: 'update', seq: stored.seq, meta: stored.entries })
    return true
  }

  /** One roster read, with the membership events this view got meanwhile replayed onto
   *  it, so it undoes none. It covers the control lane up to the order read before it, as
   *  a frame commits after the cells it changed. After a cut, what the lanes missed goes out
   *  between who joined and who left, whom a read made during the cut leaves in. */
  private async runMemberRefresh(store: RoomStore): Promise<void> {
    if (this.model.closed) return
    let delivered = !this.lanePlan.cut
    const deliverMissed = (replacements: Replacements) => {
      if (delivered) delivered = this.owner.deliverMissed(replacements)
      return delivered
    }
    const mark = await this.controlMark(store)
    // The events grow while the roster is read and reconciled.
    const events = this.model.recordMembership()
    try {
      const roster = await reapAndReadRoster(store, this.incarnation)
      // Who sent one of these may have left too.
      await this.framesUnderWay()
      const listed = new Set(roster.members.map((member) => member.id))
      const unlisted: string[] = []
      for (const id of this.model.memberIds()) if (!listed.has(id)) unlisted.push(id)
      const senders = this.owner.heldSenders()
      for (const id of senders ?? []) {
        if (!listed.has(id) && !this.model.hasMember(id)) unlisted.push(id)
      }
      const departing = await readDepartures(store, this.incarnation, unlisted)
      if (this.model.closed) return
      const read = { ...roster, departing, senders, covers: mark }
      if (!(await this.roster.reconcile(read, events, deliverMissed))) return
      this.lanePlan.rosterReconciled()
      // The read once every lane is back covers what this one didn't.
      if (!delivered) return
    } finally {
      this.model.stopRecordingMembership()
    }
    this.cover(mark)
    await this.lanePlan.replan()
  }
}
