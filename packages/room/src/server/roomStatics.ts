export { roomStatics, sendToParticipantRef }
export type { ParticipantInfo, RoomGuardHooks, RoomGuards, RoomStatic }

import { assert, assertUsage } from '../utils/assert.js'
import { isObject } from 'telefunc/__internal'
import { getRoomPlane } from '../backend/plane.js'
import { DIRECTORY_PAGE_SIZE, type DirectoryEntry, type RoomHead } from '../backend/contract.js'
import type { RoomStore } from '../backend/RoomStore.js'
import { RoomError, isRoomError, messageLostError, participantGoneError, roomClosedError } from '../shared/errors.js'
import {
  assertKnownOptions,
  assertParticipantIdentity,
  isRecord,
  ownMessage,
  ownMetadata,
  removedCause,
} from '../shared/arguments.js'
import type { MemberSnapshot } from '../shared/protocol.js'
import type { RoomConfigRecord, RoomDataEnvelope, RoomIncarnation } from './protocol.js'
import type {
  AfterJoinHook,
  AfterPublishHook,
  AfterSendHook,
  JoinGuard,
  JoinOptions,
  LocalParticipant,
  ParticipantMeta,
  PresenceState,
  ParticipantRef,
  PublishGuard,
  RemoteParticipant,
  Room,
  RoomGetOptions,
  RoomInfo,
  RoomMeta,
  RoomOptions,
  RoomSendReceipt,
  SendGuard,
} from '../types.js'
import { hostedMembers } from './store/cells.js'
import { tryCreateRoom } from './lifecycle/create.js'
import { allSettledOrThrow, eachInFlight } from './store/inFlight.js'
import { evictMember, leaveCommits } from './store/members.js'
import {
  reapAndCountRoster,
  reapAndReadMembersById,
  reapAndReadRoster,
  reapAndResolveIdentity,
} from './store/roster.js'
import {
  SEMANTIC_LANE,
  acceptedOrThrow,
  commitFitsBeforeWriting,
  commitLane,
  type CommitFitsBeforeWriting,
  type CommitsOf,
  type SizedCommit,
  configFromHead,
  inboxOf,
  openConfig,
  encodeRoomRecord,
  type LaneCommit,
} from './lanes/lanes.js'
import { ServerRoom, handleOf } from './room.js'
import { RoomReplica } from './RoomReplica.js'
import {
  dropReplacedMetaGenerations,
  readRoomMeta,
  writeRoomMeta,
  type RoomMetaWrite,
  type StoredRoomMeta,
} from './store/meta.js'
import { reportRoomError } from './reportRoomError.js'
import { metaObject } from '../shared/RoomMetaState.js'
import { closeIncarnation } from './lifecycle/close.js'
import { cancelClose } from './lifecycle/hold.js'
import { repairRoomIndex } from './store/directory.js'
import { ROOM_GUARD_USAGE } from './constants.js'

/** A participant as `Room.getParticipants(id)` reads it from the store: its fields, with no room view to act through. */
type ParticipantInfo<P extends ParticipantMeta = ParticipantMeta> = Pick<
  RemoteParticipant<P>,
  'id' | 'identity' | 'meta' | 'joinedAt' | 'isConnected'
>

type RoomStatic = {
  create<
    M extends RoomMeta = RoomMeta,
    P extends ParticipantMeta = ParticipantMeta,
    Pub = unknown,
    Pres extends PresenceState = PresenceState,
  >(id: string, options?: RoomOptions<M>): Promise<Room<M, P, Pub, Pres>>
  get<
    M extends RoomMeta = RoomMeta,
    P extends ParticipantMeta = ParticipantMeta,
    Pub = unknown,
    Pres extends PresenceState = PresenceState,
  >(id: string, options?: RoomGetOptions): Promise<Room<M, P, Pub, Pres>>
  getOrCreate<
    M extends RoomMeta = RoomMeta,
    P extends ParticipantMeta = ParticipantMeta,
    Pub = unknown,
    Pres extends PresenceState = PresenceState,
  >(id: string, options?: RoomOptions<M> & RoomGetOptions): Promise<Room<M, P, Pub, Pres>>
  guard<M extends RoomMeta, P extends ParticipantMeta, Pub = unknown, Pres extends PresenceState = PresenceState>(
    room: Room<M, P, Pub, Pres>,
    guards: RoomGuards<P>,
  ): void
  join<P extends ParticipantMeta = ParticipantMeta, Pub = unknown, Pres extends PresenceState = PresenceState>(
    id: string,
    options?: JoinOptions<P>,
  ): Promise<LocalParticipant<P, Pub, Pres>>
  list<M extends RoomMeta = RoomMeta>(options?: { prefix?: string }): Promise<RoomInfo<M>[]>
  setMeta(id: string, meta: RoomMeta): Promise<void>
  updateMeta(id: string, meta: RoomMeta): Promise<void>
  close(id: string): Promise<void>
  removeParticipant(id: string, target: ParticipantRef & { reason?: unknown }): Promise<void>
  publish(id: string, data: unknown): Promise<RoomSendReceipt>
  send(id: string, target: { id: string }, data: unknown): Promise<RoomSendReceipt>
  send(id: string, target: { identity: string }, data: unknown): Promise<RoomSendReceipt[]>
  getParticipants<P extends ParticipantMeta = ParticipantMeta>(
    id: string,
    target?: { identity: string },
  ): Promise<ParticipantInfo<P>[]>
}

// The generic statics' overloads give a room the M, P and Pub its caller declares, which nothing stored carries: as
// `Broadcast.subscribe<U>()` gives a parsed payload the `U` its caller declares (core's `ServerBroadcast.ts`).
const roomStatics: RoomStatic = {
  create: createRoom,
  get: getRoom,
  getOrCreate: getOrCreateRoom,
  guard: guardRoom,
  join: joinRoom,
  list: listRooms,
  setMeta: setRoomMeta,
  updateMeta: updateRoomMeta,
  close: closeRoom,
  removeParticipant,
  publish: publishToRoom,
  send: sendToParticipant,
  getParticipants: getRoomParticipants,
}

function assertRoomId(id: unknown): asserts id is string {
  assertUsage(typeof id === 'string' && id.length > 0, 'The room ID should be a non-empty string')
  assertUsage(id.isWellFormed(), 'The room ID should be a well-formed string')
}

/** The room's incarnation and config, or null if the room is missing or closed. */
async function findRoom(store: RoomStore, id: string): Promise<(RoomIncarnation & RoomConfigRecord) | null> {
  assertRoomId(id)
  const config = openConfig(await store.reads.readHead(id))
  return config === null ? null : { id, ...config }
}

async function requireRoom(store: RoomStore, id: string): Promise<RoomIncarnation & RoomConfigRecord> {
  const room = await findRoom(store, id)
  if (room === null) throw roomNotFoundError(id)
  return room
}

function roomNotFoundError(id: string): RoomError {
  return new RoomError('ROOM_NOT_FOUND', `Room not found: ${id}`)
}

function createRoom<
  M extends RoomMeta = RoomMeta,
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
>(id: string, options?: RoomOptions<M>): Promise<Room<M, P, Pub, Pres>>
async function createRoom(id: string, options?: RoomOptions): Promise<Room> {
  assertRoomId(id)
  const result = await getRoomPlane().call((store) => tryCreateRoom(store, id, options))
  if (result.kind === 'closing') throw new RoomError('ROOM_CLOSING', `Room is closing: ${id}`)
  if (result.kind !== 'created') throw new RoomError('ROOM_EXISTS', `Room already exists: ${id}`)
  return result.room
}

function getRoom<
  M extends RoomMeta = RoomMeta,
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
>(id: string, options?: RoomGetOptions): Promise<Room<M, P, Pub, Pres>>
async function getRoom(id: string, options?: RoomGetOptions): Promise<Room> {
  assertKnownOptions(options, ['tail'], 'Room.get()')
  // One account of the call's writes: the reap of a lapsed lease that opening the room may do.
  return await getRoomPlane().call(async (store) => {
    const room = await openRoom(store, await requireRoom(store, id))
    await applyGetOptions(room, options)
    return room
  })
}

async function applyGetOptions(room: ServerRoom, { tail }: RoomGetOptions = {}): Promise<void> {
  if (tail === true) await handleOf(room).startTail()
}

/** A handle on this process's view of the room, with its members: a held view catches up unless it is current; a new
 *  one reads the roster and the meta. Its reads and writes are steps of the call `store` is of. */
async function openRoom(store: RoomStore, incarnation: RoomIncarnation & RoomConfigRecord): Promise<ServerRoom> {
  const { id } = incarnation
  const held = RoomReplica.of(incarnation.inc)
  if (held !== undefined) return await held.sharedHandle(store)
  const [roster, meta] = await allSettledOrThrow([
    reapAndReadRoster(store, incarnation),
    requireRoomMeta(store, id, incarnation),
  ])
  const replica = RoomReplica.seeded(id, incarnation, meta, roster.members)
  // One seeded meanwhile for a join alone has read no roster: its catch-up is a step of the call too.
  return replica.model.rosterKnown ? replica.handle() : await replica.sharedHandle(store)
}

async function requireRoomMeta(store: RoomStore, id: string, config: RoomConfigRecord): Promise<StoredRoomMeta> {
  const stored = await readRoomMeta(store, id, config)
  if (stored === null) throw roomClosedError(id)
  return stored
}

function getOrCreateRoom<
  M extends RoomMeta = RoomMeta,
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
>(id: string, options?: RoomOptions<M> & RoomGetOptions): Promise<Room<M, P, Pub, Pres>>
async function getOrCreateRoom(id: string, options?: RoomOptions & RoomGetOptions): Promise<Room> {
  assertRoomId(id)
  const { tail, ...roomOptions } = options ?? {}
  // One account of the call's writes: the create's, or a cleanup it did before it found the room open, and the reap
  // that opening the room may do.
  return await getRoomPlane().call(async (store) => {
    const result = await tryCreateRoom(store, id, roomOptions)
    if (result.kind === 'closing') throw new RoomError('ROOM_CLOSING', `Room is closing: ${id}`)
    const room = result.kind === 'created' ? result.room : await openRoom(store, { id, ...configFromHead(result.head) })
    await applyGetOptions(room, { tail })
    return room
  })
}

/** A room's guards and after-hooks, typed by its participants' meta. */
type RoomGuardHooks<P extends ParticipantMeta = ParticipantMeta> = {
  onBeforeJoin: JoinGuard<P>
  onAfterJoin: AfterJoinHook<P>
  onBeforeSend: SendGuard<P>
  onAfterSend: AfterSendHook<P>
  onBeforePublish: PublishGuard<P>
  onAfterPublish: AfterPublishHook<P>
}

/** What `Room.guard()` takes: the hooks, and `anyoneCanJoin`, which lets any page join without an `onBeforeJoin`. */
type RoomGuards<P extends ParticipantMeta = ParticipantMeta> = Partial<RoomGuardHooks<P>> & { anyoneCanJoin?: boolean }

/** Each hook `Room.guard()` takes: its type lists every one. */
const ROOM_GUARD_HOOKS: Record<keyof RoomGuardHooks, true> = {
  onBeforeJoin: true,
  onAfterJoin: true,
  onBeforeSend: true,
  onAfterSend: true,
  onBeforePublish: true,
  onAfterPublish: true,
}
const ROOM_GUARD_KEYS = Object.keys(ROOM_GUARD_HOOKS).filter(isGuardKey)

function isGuardKey(key: string): key is keyof RoomGuardHooks {
  return key in ROOM_GUARD_HOOKS
}

function guardRoom(room: Room, guards: RoomGuards): void {
  assertUsage(ServerRoom.isServerRoom(room), ROOM_GUARD_USAGE)
  assertUsage(isObject(guards), 'Room.guard() guards should be an object')
  assertKnownOptions(guards, [...ROOM_GUARD_KEYS, 'anyoneCanJoin'], 'Room.guard()')
  const { anyoneCanJoin, ...hooks } = guards
  assertUsage(
    anyoneCanJoin === undefined || typeof anyoneCanJoin === 'boolean',
    'Room.guard() anyoneCanJoin should be a boolean',
  )
  for (const key of ROOM_GUARD_KEYS) {
    assertUsage(
      guards[key] === undefined || typeof guards[key] === 'function',
      `Room.guard() ${key} should be a function`,
    )
  }
  handleOf(room).setGuards({ ...hooks, anyoneCanJoin: anyoneCanJoin === true })
}

function joinRoom<
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
>(id: string, options?: JoinOptions<P>): Promise<LocalParticipant<P, Pub, Pres>>
async function joinRoom(id: string, options?: JoinOptions): Promise<LocalParticipant> {
  // One call: the room's reads, then the join's, its guard among them.
  const { handle, joining } = await getRoomPlane().call(async (store) => {
    const config = await requireRoom(store, id)
    // A view made for a join alone counts no member until a handle reads its roster.
    const replica =
      RoomReplica.of(config.inc) ?? RoomReplica.seeded(id, config, await requireRoomMeta(store, id, config), null)
    const handle = handleOf(replica.handle())
    return { handle, joining: await handle.admitParticipant(store, options) }
  })
  return await handle.finishJoin(joining)
}

function listRooms<M extends RoomMeta = RoomMeta>(options?: { prefix?: string }): Promise<RoomInfo<M>[]>
async function listRooms(options?: { prefix?: string }): Promise<RoomInfo[]> {
  assertUsage(
    options === undefined ||
      (isObject(options) && (options.prefix === undefined || typeof options.prefix === 'string')),
    'Room.list() options.prefix should be a string',
  )
  assertKnownOptions(options, ['prefix'], 'Room.list()')
  // One account of the call's writes, over every page: a step that fails once a cleanup of a lapsed room or lease was
  // handed over may have run.
  return await getRoomPlane().call(async (store) => {
    const rooms: RoomInfo[] = []
    let cursor: string | undefined
    do {
      const page = await store.reads.directoryList(options?.prefix ?? '', cursor)
      cursor = page.cursor
      // `DIRECTORY_PAGE_SIZE` reads at once, each at its room's authority: a Cloudflare page holds a page per region.
      for (let at = 0; at < page.entries.length; at += DIRECTORY_PAGE_SIZE) {
        const chunk = page.entries.slice(at, at + DIRECTORY_PAGE_SIZE)
        const listed = await allSettledOrThrow(chunk.map((entry) => listedRoom(store, entry)))
        for (const info of listed) if (info !== null) rooms.push(info)
      }
    } while (cursor !== undefined)
    return rooms
  })
}

/** A directory entry as `Room.list()` lists it, while its listing is repaired; null once the room isn't open. Its
 *  reads and writes are steps of the list's call. */
async function listedRoom(store: RoomStore, entry: DirectoryEntry): Promise<RoomInfo | null> {
  const { roomId } = entry
  const head = await store.reads.readHead(roomId)
  const [, info] = await allSettledOrThrow([repairRoomIndex(store, entry, head), openRoomInfo(store, roomId, head)])
  return info
}

async function openRoomInfo(store: RoomStore, roomId: string, head: RoomHead | null): Promise<RoomInfo | null> {
  const config = openConfig(head)
  if (config === null) return null
  const [count, stored] = await allSettledOrThrow([
    countListedRoom(store, roomId, config),
    readRoomMeta(store, roomId, config),
  ])
  if (count === null || stored === null) return null
  return { id: roomId, meta: metaObject(stored.entries), count, isEmpty: count === 0 }
}

/** Null once the room began closing after its head read, as it is then no longer listed. */
async function countListedRoom(store: RoomStore, roomId: string, config: RoomConfigRecord): Promise<number | null> {
  try {
    return await reapAndCountRoster(store, { id: roomId, ...config })
  } catch (error) {
    if (isRoomError(error) && openConfig(await store.reads.readHead(roomId), config.inc) === null) return null
    throw error
  }
}

async function setRoomMeta(id: string, meta: RoomMeta): Promise<void> {
  assertUsage(isRecord(meta), 'Room.setMeta() meta should be an object')
  const owned = ownMetadata(meta)
  await writeMeta(id, { replace: owned })
}

async function updateRoomMeta(id: string, meta: RoomMeta): Promise<void> {
  assertUsage(isRecord(meta), 'Room.updateMeta() meta should be an object')
  const owned = ownMetadata(meta)
  await writeMeta(id, { merge: owned })
}

/** The room's meta written in a call of its own, then the drop it left (`writeRoomMeta()`) in another: the write answers
 *  for its own commit, and a drop that fails is reported and stays pending for the next meta write or the heartbeat. */
async function writeMeta(id: string, write: RoomMetaWrite): Promise<void> {
  const { inc, dropLeft } = await getRoomPlane().call(async (store) => {
    const room = await requireRoom(store, id)
    return { inc: room.inc, dropLeft: await writeRoomMeta(store, id, room, write) }
  })
  if (dropLeft)
    await getRoomPlane()
      .call((store) => dropReplacedMetaGenerations(store, id, inc))
      .catch(reportRoomError)
}

async function closeRoom(id: string): Promise<void> {
  assertRoomId(id)
  const closed = await getRoomPlane().call((store) => closeIncarnation(store, id))
  if (closed !== null) cancelClose(id, closed)
}

type OwnedParticipantRef = { kind: 'id'; id: string } | { kind: 'identity'; identity: string }
function ownParticipantRef(target: unknown): OwnedParticipantRef {
  assertUsage(isObject(target), 'The participant ref should be { id } or { identity }')
  if (Object.hasOwn(target, 'id')) {
    const { id } = target
    assertUsage(typeof id === 'string' && id.length > 0, 'The participant { id } should be a non-empty string')
    return { kind: 'id', id }
  }
  const { identity } = target
  assertParticipantIdentity(identity, 'The participant ref { identity }')
  return { kind: 'identity', identity }
}

/** Its reads and writes, a reap of a lapsed lease among them, are steps of the call `store` is of. The call's
 *  `checkBeforeWriting` runs on the members it reads, before it writes (`reapAndReadMembersById`). */
async function resolveParticipantRef(
  store: RoomStore,
  incarnation: RoomIncarnation,
  ref: OwnedParticipantRef,
  checkBeforeWriting: CommitFitsBeforeWriting,
): Promise<MemberSnapshot[]> {
  if (ref.kind === 'id') {
    const members = await reapAndReadMembersById(store, incarnation, [ref.id], checkBeforeWriting)
    if (members.length === 0) throw participantGoneError(ref.id)
    return members
  }
  return await reapAndResolveIdentity(store, incarnation, ref.identity, checkBeforeWriting)
}

async function removeParticipant(id: string, target: ParticipantRef & { reason?: unknown }): Promise<void> {
  // Read once, before the first await: what the caller changes later changes nothing, and an argument that can't be
  // taken is refused whatever the room holds.
  const ref = ownParticipantRef(target)
  const { reason } = target
  const cause = removedCause(reason === undefined ? undefined : ownMessage(reason))
  // One account of the call's writes: the reap that finding the participant may do, and the evictions.
  await getRoomPlane().call(async (store) => {
    const incarnation = await findRoom(store, id)
    if (incarnation === null) {
      // An `{ identity }` matches nobody in a room that is missing or closed; an `{ id }` names one who isn't there.
      if (ref.kind === 'id') throw roomNotFoundError(id)
      return
    }
    // No tab goes while another tab's leave would be refused for its size.
    const leavesFit = commitFitsBeforeWriting(store, { commits: (members) => leaveCommits(members, cause) })
    const members = await resolveParticipantRef(store, incarnation, ref, leavesFit)
    // Each eviction goes on after another failed, so the failure is told once every one settled.
    await eachInFlight(members, (member) => evictMember(store, incarnation, member.id, cause))
  })
}

function getRoomParticipants<P extends ParticipantMeta = ParticipantMeta>(
  id: string,
  target?: { identity: string },
): Promise<ParticipantInfo<P>[]>
async function getRoomParticipants(id: string, target?: { identity: string }): Promise<ParticipantInfo[]> {
  // One account of the call's writes: the reap of a lapsed lease that reading the members may do.
  const members = await getRoomPlane().call(async (store) => {
    const incarnation = await requireRoom(store, id)
    if (target === undefined) return (await reapAndReadRoster(store, incarnation)).members
    assertUsage(isObject(target), 'Room.getParticipants() target should be { identity }')
    assertParticipantIdentity(target.identity, 'Room.getParticipants() target identity')
    return await reapAndResolveIdentity(store, incarnation, target.identity)
  })
  return members
    .filter((member) => !member.hidden)
    .map((member) => ({
      id: member.id,
      identity: member.identity ?? null,
      meta: member.meta,
      joinedAt: member.joinedAt,
      isConnected: member.disconnected !== true,
    }))
}

async function publishToRoom(id: string, data: unknown): Promise<RoomSendReceipt> {
  const record = encodeRoomRecord({ __r: 'data', from: '', data } satisfies RoomDataEnvelope)
  return await getRoomPlane().call(async (store) => {
    const config = await requireRoom(store, id)
    const target = { roomId: id, inc: config.inc, lane: SEMANTIC_LANE }
    const commit = acceptedOrThrow(id, await commitLane(store, target, record))
    return { seq: commit.seq, timestamp: commit.timestamp }
  })
}

/** One receipt for `{ id }`; for `{ identity }`, one per tab it reached, in the order they were delivered. */
function sendToParticipant(id: string, target: { id: string }, data: unknown): Promise<RoomSendReceipt>
function sendToParticipant(id: string, target: { identity: string }, data: unknown): Promise<RoomSendReceipt[]>
function sendToParticipant(
  id: string,
  target: ParticipantRef,
  data: unknown,
): Promise<RoomSendReceipt | RoomSendReceipt[]> {
  return sendToParticipantRef(id, target, data)
}

/** `Room.send()` to a participant by id, or to each by identity, for a caller that holds either. */
async function sendToParticipantRef(
  id: string,
  target: ParticipantRef,
  data: unknown,
): Promise<RoomSendReceipt | RoomSendReceipt[]> {
  const message = ownMessage(data)
  // One account of the call's writes: the reap that finding the participant may do, and the sends.
  return await getRoomPlane().call(async (store) => {
    const incarnation = await requireRoom(store, id)
    const dms = new DmEnvelopes(message)
    const ref = ownParticipantRef(target)
    const members = await resolveParticipantRef(store, incarnation, ref, commitFitsBeforeWriting(store, dms))
    if (ref.kind === 'id') return deliveredOrThrow(id, await sendDm(store, id, incarnation.inc, ref.id, dms.of(ref.id)))
    const receipts: RoomSendReceipt[] = []
    // Each send goes on after another failed, so the failure is told once every one settled.
    await eachInFlight(members, async (member) => {
      const commit = await sendDm(store, id, incarnation.inc, member.id, dms.of(member.id))
      // A tab that left since the user's tabs were read is skipped: the others still get the message.
      if (commit.kind !== 'gone') receipts.push(deliveredOrThrow(id, commit))
    })
    return receipts
  })
}

/** Each member's DM of `message`. The size check is given the first member's, which that member commits. Every other
 *  member's is encoded at its own commit, as its envelope differs only in the member id, which has one length: the
 *  length is asserted, so the check covers it. */
class DmEnvelopes implements CommitsOf {
  private checked: { member: string; envelope: Uint8Array } | null = null

  constructor(private readonly message: unknown) {}

  commits(members: readonly MemberSnapshot[]): SizedCommit[] {
    const [first] = members
    if (first === undefined) return []
    this.checked ??= { member: first.id, envelope: this.encode(first.id) }
    return [{ lane: { kind: 'inbox', member: this.checked.member }, payload: this.checked.envelope, kept: 'delivered' }]
  }

  of(member: string): Uint8Array {
    const { checked } = this
    assert(checked !== null)
    if (member === checked.member) return checked.envelope
    const envelope = this.encode(member)
    assert(envelope.byteLength === checked.envelope.byteLength)
    return envelope
  }

  private encode(member: string): Uint8Array {
    return encodeRoomRecord({ __r: 'dm', to: member, from: '', fromMeta: null, data: this.message })
  }
}

async function sendDm(
  store: RoomStore,
  id: string,
  inc: string,
  member: string,
  envelope: Uint8Array,
): Promise<LaneCommit> {
  return await commitLane(store, inboxOf(id, inc, member), envelope, { required: hostedMembers(member) })
}

/** The delivered message's receipt; a member that left, a closed room or a lost handoff throws. */
function deliveredOrThrow(id: string, commit: LaneCommit): RoomSendReceipt {
  const accepted = acceptedOrThrow(id, commit)
  if (accepted.lost !== undefined) throw messageLostError()
  return { seq: accepted.seq, timestamp: accepted.timestamp }
}
