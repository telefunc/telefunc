export { RoomWrites, runAfterHook }
export type { FramedPublish, MemberActor }

import { Abort } from 'telefunc'
import type { RoomChecks } from './RoomChecks.js'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import type { CommitOptions, CommitTarget, LaneId } from '../backend/contract.js'
import { getRoomPlane } from '../backend/plane.js'
import type { RoomStore } from '../backend/RoomStore.js'
import { encodeLaneKey } from '../backend/laneKey.js'
import {
  BackendError,
  NotRunError,
  type ChannelPublishAck,
  type ServerBroadcastEnd,
  handleCallbackBug,
  createDeferred,
  getOrCreate,
  isChannelOverflowError,
  isPromise,
  markHandled,
  unrefTimer,
} from 'telefunc/__internal'
import { encodeMessageFrame, isMemberId, publicTrack, type BinaryFrame } from '../shared/binary.js'
import { ROOM_DM_ACK_TIMEOUT_MS } from './common/constants.js'
import {
  DM_FAILURE,
  participantGoneError,
  participantLeftError,
  roomClosedError,
  roomFailureError,
  toRoomFailure,
  ROOM_BUG_MESSAGE,
} from '../shared/errors.js'
import { hasKey } from '../shared/hasKey.js'
import { senderSnapshot } from '../shared/arguments.js'
import type {
  MemberMetaUpdate,
  WholeMemberUpdate,
  RoomResult,
  RoomDmEnvelope,
  SenderStamp,
} from '../shared/protocol.js'
import type { RoomDataEnvelope, RoomDmAckEnvelope, RoomIncarnation } from './common/protocol.js'
import type { ParticipantMeta, PresenceState, RoomSendReceipt, Sender } from '../types.js'
import { hostedMembers } from './store/cells.js'
import { reportRoomError } from './common/reportRoomError.js'
import {
  SEMANTIC_LANE,
  acceptedOrThrow,
  commitLane,
  deliveredOrThrow,
  encodeRoomRecord,
  inboxOf,
  type LaneCommit,
} from './lanes/lanes.js'
import { reapAndReadMembersById } from './store/roster.js'
import { dropDmReply, readDmReply, storeDmReply, type DmReplyKey } from './store/dmReplies.js'
import { metaAfter, setMemberConnection, setMemberMeta, type MemberMetaWrite } from './store/meta.js'
import type { RoomReplica } from './RoomReplica.js'
import type { PendingDmAcks } from './PendingDmAcks.js'
import { assertAllowed, pageRule, warnPresenceNotDeclared, type Actor, type PermissionsOwner } from './PageRules.js'
import { assert, assertUsage } from '../utils/assert.js'
assertIsNotBrowser()

type RoomWritesOptions = {
  /** The handle the writes go out through: its permissions pass a page's. */
  owner: PermissionsOwner
  /** The view the writes commit through: it applies a member's committed meta or
   *  connection event at once, and admits a binary publish's track. */
  replica: RoomReplica
  /** The view's in-flight ack DMs, which a leave of either end or the room's close settles too. */
  acks: PendingDmAcks
  /** The handle's local participants, whose stamps a view that holds no roster yet doesn't hold. */
  localParticipants: ReadonlyMap<
    string,
    { meta: ParticipantMeta; identity: string | null; _acceptedMeta: WholeMemberUpdate }
  >
  /** Of a run of the room's host, whose handle this is: the store takes a write through
   *  it only while the run goes on. */
  claim: string | null
}

type Writer = { actor: Actor; checks: RoomChecks }
type TextPublish = Writer & { from: string; data: unknown; retain: boolean | undefined }

/** A binary frame to publish: `frame` is `framed` decoded, and `message` what its rule
 *  sees, its bytes or a text frame's message. */
type FramedPublish = Writer & { frame: BinaryFrame; framed: Uint8Array; message: unknown }

/** A DM from `from` to `to`: with `ackId`, one its recipient replies to;
 *  with `field`, a package's message. */
type DmInput = { actor: Actor; from: string; to: string; data: unknown; ackId?: string; field?: string }

type MemberActor = Writer & { id: string }

type PublishInput = ({ kind: 'text' } & TextPublish) | ({ kind: 'framed' } & FramedPublish)

/** A member's writes through one handle: a page's passes its rule, then each carries its sender's
 *  stamp, commits its cells with its event in one exchange, then runs its after-hook. */
class RoomWrites {
  private readonly pendingWrites = new Map<string, Set<Promise<unknown>>>()
  /** The last publish in call order, by key: a member's id for its text, `meta:<id>` for
   *  its meta writes, and its lane key for a binary lane. */
  private readonly publishTurns = new Map<string, { sent: Promise<void>; awaitingRule: boolean }>()

  private readonly owner: PermissionsOwner
  private readonly incarnation: RoomIncarnation
  private readonly replica: RoomReplica
  private readonly acks: PendingDmAcks
  private readonly localParticipants: RoomWritesOptions['localParticipants']
  /** What every write here requires: its handle's claim, if it has one. */
  private readonly claims: string[] = []

  constructor({ owner, replica, acks, localParticipants, claim }: RoomWritesOptions) {
    this.owner = owner
    this.incarnation = replica.incarnation
    this.replica = replica
    this.acks = acks
    this.localParticipants = localParticipants
    if (claim !== null) this.claims.push(claim)
  }

  /** The connection of the page holding the member, which its holder here saw change. */
  async setMemberConnected(id: string, connected: boolean): Promise<void> {
    await this.inCallOrder({ key: `meta:${id}` }, async () => {
      const event = await setMemberConnection(getRoomPlane().call(), this.incarnation, id, connected)
      if (event !== null) this.replica.applyControl(event)
    })
  }

  /** `setMeta` or `updateMeta`, of a meta owned already. The member's writes, from its
   *  single owner here, each start once the one before it committed, so they publish in
   *  seq order. */
  async writeMetaInOrder(member: MemberActor, write: MemberMetaWrite): Promise<MemberMetaUpdate> {
    const { id } = member
    const store = getRoomPlane().call()
    const rule = pageRule(this.owner, 'meta', member.actor)
    const turn = { key: `meta:${id}`, id, hasRule: rule !== null }
    return this.inCallOrder(turn, async (_, admitted) => {
      const isHost = id === this.incarnation.inc
      if (rule || (!isHost && member.checks.checksMeta)) {
        if (this.replica.model.closed) throw roomClosedError(this.incarnation.id)
        const sender = this.memberSender(id)
        const proposed = metaAfter(sender.meta, write)
        const checked = await member.checks.meta(proposed)
        // A schema can change keys outside the patch. The member's next write waits for this one.
        if (member.checks.schema.meta) write = { replace: checked }
        else if (checked !== proposed) write = declaredOnly(write, checked)
        if (rule) await rule(sender, metaAfter(sender.meta, write))
      }
      admitted()
      const args = { id, write, claims: this.claims }
      const { update, event } = await setMemberMeta(store, this.incarnation, args)
      this.replica.applyControl(event)
      return update
    })
  }

  publishAsRoom(
    checks: RoomChecks,
    data: unknown,
    send: (id: string, message: unknown, room: RoomIncarnation) => Promise<RoomSendReceipt>,
  ): Promise<RoomSendReceipt> {
    return this.inCallOrder({ key: 'room' }, async (sent) => {
      const message = await checks.message(data)
      const publishing = send(this.incarnation.id, message, this.incarnation)
      sent()
      return publishing
    })
  }

  publishText(publish: TextPublish): Promise<ChannelPublishAck> {
    return this.publish({ kind: 'text', ...publish })
  }

  /** Receivers trust the frame's sender id, which every caller checked is the publisher's. */
  publishBinaryFrame(publish: FramedPublish): Promise<ChannelPublishAck> {
    return this.publish({ kind: 'framed', ...publish })
  }

  /** One call: the page's rule, a binary track's admission, then the commit; the
   *  after-hook runs once it answered. */
  private async publish(input: PublishInput): Promise<ChannelPublishAck> {
    const { from, message: original, retain, lossy, lane, key, track } = publishedAs(input)
    const store = getRoomPlane().call()
    const rule = pageRule(this.owner, 'publish', input.actor)
    const { sender, message, commit } = await this.inCallOrder(
      { key, id: from, hasRule: rule !== null },
      async (sent, admitted) => {
        if (this.replica.model.closed) throw roomClosedError(this.incarnation.id)
        let message = original
        if (input.kind === 'text' || input.frame.text) {
          message = input.checks.message(original)
          if (isPromise(message)) message = await message
        }
        const sender = this.memberSender(from)
        const stamp = this.stampedSender(from, sender)
        if (rule) await rule(sender, message, { track })
        admitted()
        let payload: Uint8Array
        if (input.kind === 'text') {
          const envelope: RoomDataEnvelope = { __r: 'data', from, data: message, ...stamp }
          payload = encodeRoomRecord(envelope)
        } else {
          const admission = this.replica.admitTrack(from, input.frame.track)
          if (admission !== null) await admission
          payload = checkedFrame(input, message)
        }
        const target = { roomId: this.incarnation.id, inc: this.incarnation.inc, lane }
        const opts = { retain, lossy, owner: from, required: hostedMembers([from], this.claims) }
        const committing = this.commit(store, target, payload, opts)
        sent()
        return { sender, message, commit: acceptedOrThrow(this.incarnation.id, await committing) }
      },
    )
    const receipt: Omit<ChannelPublishAck, 'key'> = { seq: commit.seq, timestamp: commit.timestamp }
    const onAfterPublish = this.owner.permissions?.onAfterPublish
    // A replaced publish never committed: the receipt is the newer one's, whose own hook runs.
    if (onAfterPublish && commit.kind === 'accepted') {
      await runAfterHook(() => onAfterPublish(sender, message, { ...receipt, track }))
    }
    return { key: this.incarnation.id, ...receipt }
  }

  /** A refusal by a claim is this server's news that the claim's run ended. */
  private async commit(
    store: RoomStore,
    target: CommitTarget,
    payload: Uint8Array,
    opts: CommitOptions,
  ): Promise<LaneCommit> {
    const commit = await commitLane(store, target, payload, opts)
    if (commit.kind === 'gone' && commit.claim !== undefined) this.replica.host.runEnded(commit.claim)
    return commit
  }

  // A rule, a hook or a private reply can itself depend on leave.
  async waitForWrites(id: string): Promise<void> {
    const writes = this.pendingWrites.get(id)
    if (writes) await Promise.allSettled(writes)
  }

  private writeBeforeLeave(id: string, call: Promise<unknown>): void {
    const writes = getOrCreate(this.pendingWrites, id, () => new Set())
    writes.add(call)
    const done = () => {
      writes.delete(call)
      if (writes.size === 0) this.pendingWrites.delete(id)
    }
    void markHandled(call.finally(done))
  }

  /** A member's publishes on one lane leave in call order: each starts once the one
   *  before it was sent to the backend (its rule ran and its commit went out) or failed,
   *  never waiting on that commit's answer, which the backend keeps in sending order. */
  private async inCallOrder<T>(
    { key, id, hasRule = false }: { key: string; id?: string; hasRule?: boolean },
    publish: (sent: () => void, admitted: () => void) => Promise<T>,
  ): Promise<T> {
    const previous = this.publishTurns.get(key)
    const { promise, resolve } = createDeferred()
    const turn = { sent: promise, awaitingRule: hasRule || previous?.awaitingRule === true }
    this.publishTurns.set(key, turn)
    // A rule can call leave. Nothing queued behind it can hold up that leave either.
    const admitted = () => {
      if (!turn.awaitingRule) return
      turn.awaitingRule = false
      if (id !== undefined) this.writeBeforeLeave(id, writing)
    }
    const writing = Promise.resolve(previous?.sent).then(() => publish(resolve, admitted))
    if (id !== undefined && !turn.awaitingRule) this.writeBeforeLeave(id, writing)
    try {
      return await writing
    } finally {
      resolve()
      if (this.publishTurns.get(key) === turn) this.publishTurns.delete(key)
    }
  }

  /** Whether the room allows a presence a page sent for `from`. */
  allowsPresence(end: ServerBroadcastEnd, from: string, presence: PresenceState): boolean {
    const allowed = this.owner.permissions?.presence
    if (allowed === undefined) warnPresenceNotDeclared(this.owner.roomId)
    if (typeof allowed !== 'function') return allowed === true
    try {
      const answer: unknown = allowed(this.memberSender(from), presence)
      if (isPromise(answer)) {
        void markHandled(answer)
        assertUsage(false, 'Room.allow() presence() should not be async')
      }
      assertAllowed(this.owner, 'presence', answer)
      return true
    } catch (err) {
      if (err instanceof Abort) end._abortFromCallback(err)
      else toRoomFailure(err, reportRoomError, ROOM_BUG_MESSAGE)
      return false
    }
  }

  /** `sender` with the meta seq it reflects, read before a rule waits: a meta
   *  write meanwhile takes the next seq. */
  private stampedSender(from: string, sender: Sender): SenderStamp {
    const accepted = this.replica.model.acceptedMeta(from) ?? this.localParticipants.get(from)?._acceptedMeta
    assert(accepted !== undefined)
    const stamp: SenderStamp = { fromMeta: sender.meta, fromMetaSeq: accepted.seq }
    if (sender.identity !== null) stamp.fromIdentity = sender.identity
    if (accepted.disconnected) stamp.fromDisconnected = true
    return stamp
  }

  /** A member that left while its call waited has no sender to show a rule. */
  private memberSender(from: string): Sender {
    const entry = this.replica.model.entry(from)
    if (entry) return senderSnapshot(from, entry.meta.object, entry.identity)
    const local = this.localParticipants.get(from)
    if (!local) throw participantLeftError()
    return senderSnapshot(from, local.meta, local.identity)
  }

  /** The receipt, or with `ack` the recipient's reply. */
  async sendDm(dm: DmInput, ack: boolean): Promise<unknown> {
    if (ack) return await this.sendDmAck(dm)
    return await this.publishDm(dm)
  }

  /** A package's message, through the app's `send` rule as any DM. */
  async sendPrivate(dm: DmInput & { field: string }): Promise<void> {
    await this.publishDm(dm)
  }

  private async sendDmAck(dm: DmInput): Promise<unknown> {
    const { from, to } = dm
    const ackId = crypto.randomUUID()
    const acks = this.acks
    const reply = new Promise<RoomResult>((settle) => acks.add(ackId, { from, to, settle }))
    const store = getRoomPlane().call()
    const key = { sender: from, ackId }
    const timer = unrefTimer(setTimeout(() => void this.settleTimedOut(store, key), ROOM_DM_ACK_TIMEOUT_MS))
    try {
      await this.publishDm({ ...dm, ackId }, store)
    } catch (err) {
      acks.delete(ackId)
      clearTimeout(timer)
      throw err
    }
    const settled = await reply
    clearTimeout(timer)
    if (!settled.ok) throw roomFailureError(settled)
    return settled.value
  }

  // Where the recipient's reply was stored, a lost frame can still be read.
  private async settleTimedOut(store: RoomStore, key: DmReplyKey): Promise<void> {
    let stored: RoomResult | null
    try {
      stored = await readDmReply(store, this.incarnation, key)
    } catch (err) {
      return this.acks.settle(key.ackId, toRoomFailure(err, reportRoomError, ROOM_BUG_MESSAGE))
    }
    this.acks.settle(key.ackId, stored ?? DM_FAILURE.timeout)
    if (stored !== null) {
      await dropDmReply(getRoomPlane().call(), this.incarnation, key).catch(reportRoomError)
    }
  }

  // Only a rule or hook needs the recipient. The commit itself checks membership and size.
  private async publishDm(input: DmInput, store = getRoomPlane().call()): Promise<RoomSendReceipt> {
    const rule = pageRule(this.owner, 'send', input.actor)
    const sending = this.sendToRecipient(store, input, rule)
    if (!rule) this.writeBeforeLeave(input.from, sending)
    const { info, after } = await sending
    if (after) await runAfterHook(after)
    return info
  }

  private async sendToRecipient(store: RoomStore, input: DmInput, rule: ReturnType<typeof pageRule<'send'>>) {
    const { from, to, data, ackId, field } = input
    if (this.replica.model.closed) throw roomClosedError(this.incarnation.id)
    // A page may name anyone: what is no member's id makes no lane.
    if (!isMemberId(to)) throw participantGoneError(to)
    const onAfterSend = this.owner.permissions?.onAfterSend
    const sender = this.memberSender(from)
    const envelope: RoomDmEnvelope = { __r: 'dm', to, from, ...this.stampedSender(from, sender), data }
    if (ackId) envelope.ackId = ackId
    if (field !== undefined) envelope.field = field
    if (!rule && !onAfterSend) return { info: await this.commitDm(store, envelope), after: undefined }
    // Its size is checked before the lookup, whose reap may write, and before the rule.
    const { lane } = inboxOf(this.incarnation.id, this.incarnation.inc, to)
    const payload = encodeRoomRecord(envelope)
    store.assertCommittable(lane, payload, 'delivered')
    const send = async (target: Sender | null) => {
      if (!target) throw participantGoneError(to)
      if (rule !== null) await rule(sender, target, data)
      const committing = this.commitDm(store, envelope)
      if (rule) this.writeBeforeLeave(from, committing)
      const info = await committing
      return { info, after: () => onAfterSend?.(sender, target, data, info) }
    }
    const entry = this.replica.model.entry(to)
    if (entry) return await send(senderSnapshot(to, entry.meta.object, entry.identity))
    const step = () => this.readMember(to, store)
    return await store.send(this.incarnation.id, { bytes: () => payload.byteLength, step, send })
  }

  /** Commits the DM as it is now: a rule may have changed it. One to the room's host is for
   *  the run known here: where nobody heard it, that run's server seems gone. */
  private async commitDm(store: RoomStore, envelope: RoomDmEnvelope): Promise<RoomSendReceipt> {
    const { id, inc } = this.incarnation
    const { from, to, ackId } = envelope
    const { host } = this.replica
    let claims = this.claims
    const claim = host.claimOf(to)
    if (claim !== null) {
      claims = [...claims, claim]
      envelope.claim = claim
    }
    if (to === inc && ackId !== undefined) this.acks.sentToHost(ackId)
    const required = hostedMembers([from, to], claims)
    const commit = await this.commit(store, inboxOf(id, inc, to), encodeRoomRecord(envelope), { required })
    if (claim !== null && commit.kind === 'accepted' && commit.unheard) host.holderGone(claim)
    return deliveredOrThrow(id, commit)
  }

  /** A sender that left had its wait failed by its leave; only a closed room is an
   *  error. The stored reply and the frame are the same bytes, so whichever the sender
   *  reads first, it reads the same answer. */
  async publishDmAck(to: string, ackId: string, reply: RoomResult): Promise<void> {
    const { id, inc } = this.incarnation
    const store = getRoomPlane().call()
    const target = inboxOf(id, inc, to)
    const frame = dmAckFrame(store, target.lane, { __r: 'dm-ack', to, ackId, ...reply })
    const { claims } = this
    const step = async () => {
      try {
        await storeDmReply(store, this.incarnation, { sender: to, ackId, reply: frame, claims })
      } catch (error) {
        // It may be stored without an answer that says so. The reply goes out all the same.
        if (error instanceof NotRunError || !(error instanceof BackendError)) throw error
      }
    }
    const send = () => this.commit(store, target, frame, { required: hostedMembers([to], claims) })
    const acked = await store.send(id, { bytes: () => frame.byteLength, step, send })
    if (acked.kind === 'stale-incarnation') throw roomClosedError(id)
  }

  private async readMember(id: string, store: RoomStore): Promise<Sender | null> {
    const [member] = await reapAndReadMembersById(store, this.incarnation, [id])
    if (member === undefined) return null
    return senderSnapshot(id, member.meta, member.identity ?? null)
  }
}

function checkedFrame(input: FramedPublish, message: unknown): Uint8Array {
  if (!input.frame.text) return input.framed
  if (!input.checks.schema.message && message === input.message) return input.framed
  const { from, track, meta, retain, lossy } = input.frame
  return encodeMessageFrame(from, message, {
    track: publicTrack(track),
    meta: meta ?? undefined,
    retain,
    lossy,
  })
}

/** What `input` publishes and where: its lane, and the key its publishes keep call order by. */
function publishedAs(input: PublishInput) {
  if (input.kind === 'text') {
    const { from, data, retain } = input
    return { from, message: data, retain: retain === true, lossy: false, lane: SEMANTIC_LANE, key: from, track: null }
  }
  const { frame, message } = input
  const lane = { kind: 'binary', member: frame.from, track: frame.track } as const
  return {
    from: frame.from,
    message,
    retain: frame.retain,
    lossy: frame.lossy,
    lane,
    key: encodeLaneKey(lane),
    track: publicTrack(frame.track),
  }
}

/** `envelope` encoded once; one the store would refuse on `lane` is replaced by
 *  its refusal, as the sender's answer. */
function dmAckFrame(store: RoomStore, lane: LaneId, envelope: RoomDmAckEnvelope): Uint8Array {
  const frame = encodeRoomRecord(envelope)
  try {
    store.assertCommittable(lane, frame, 'stored')
    return frame
  } catch (error) {
    if (!isChannelOverflowError(error)) throw error
    const { to, ackId } = envelope
    const overflow: RoomDmAckEnvelope = {
      __r: 'dm-ack',
      to,
      ackId,
      ok: false,
      kind: 'overflow',
      message: error.message,
    }
    return encodeRoomRecord(overflow)
  }
}

/** `write` without the fields that the room's type doesn't declare. `checked` is the whole meta after it, without them. */
function declaredOnly(write: MemberMetaWrite, checked: ParticipantMeta): MemberMetaWrite {
  if (hasKey(write, 'replace')) return { replace: checked }
  const merge: ParticipantMeta = {}
  for (const [key, value] of Object.entries(write.merge)) {
    if (value === undefined) merge[key] = undefined
    else if (Object.hasOwn(checked, key)) merge[key] = checked[key]
  }
  return { merge }
}

async function runAfterHook(hook: () => unknown): Promise<void> {
  try {
    await hook()
  } catch (error) {
    handleCallbackBug(error)
  }
}
