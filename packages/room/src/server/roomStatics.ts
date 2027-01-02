export { roomStatics }
export type { ParticipantInfo }

import { assert, assertUsage } from '../utils/assert.js'
import { BackendError, NotRunError, isObject, type ValueShield } from 'telefunc/__internal'
import { getRoomPlane } from '../backend/plane.js'
import { DIRECTORY_PAGE_SIZE, type DirectoryEntry, type RoomHead } from '../backend/contract.js'
import type { RoomStore } from '../backend/RoomStore.js'
import { participantGoneError, roomClosedError } from '../shared/errors.js'
import { RoomError, isRoomError } from '../shared/RoomError.js'
import { assertKnownOptions, type NormalizedJoinOptions, type OwnedParticipantRef } from '../shared/arguments.js'
import type { MemberSnapshot } from '../shared/protocol.js'
import type { RoomConfigRecord, RoomDataEnvelope, RoomIncarnation, RoomIncarnationId } from './common/protocol.js'
import type { LeaveCause } from '../shared/leaveCause.js'
import type {
  ParticipantMeta,
  RemoteParticipant,
  Room,
  RoomInfo,
  RoomMeta,
  RoomPermissions,
  RoomSendReceipt,
} from '../types.js'
import { hostedMembers } from './store/cells.js'
import { tryCreateRoom } from './createRoom.js'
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
  deliveredOrThrow,
  inboxOf,
  openConfig,
  encodeRoomRecord,
  type LaneCommit,
} from './lanes/lanes.js'
import { RoomChecks } from './RoomChecks.js'
import { roomIdOf, type RoomOrId } from './roomId.js'
import { ServerRoom } from './room.js'
import { RoomReplica } from './RoomReplica.js'
import { closePart, readOpenParts, savePart } from './store/part.js'
import {
  dropReplacedMetaGenerations,
  readRoomMeta,
  writeRoomMeta,
  type RoomMetaWrite,
  type StoredRoomMeta,
} from './store/meta.js'
import { reportRoomError } from './common/reportRoomError.js'
import { metaObject } from '../shared/RoomMetaState.js'
import { closeIncarnation } from './lifecycle/close.js'
import type { RunHost } from './lifecycle/HostRun.js'
import { cancelClose } from './lifecycle/hold.js'
import { repairRoomIndex } from './store/directory.js'
import { ROOM_ALLOW_USAGE } from './common/constants.js'
import { PAGE_ACTIONS } from './PageRules.js'
import type { NormalizedRoomOptions, RoomOpening } from './lazyRoom.js'

/** A participant as `Room.getParticipants(id)` reads it from the store: its
 *  fields, with no room view to act through. */
type ParticipantInfo<P extends ParticipantMeta = ParticipantMeta> = Pick<
  RemoteParticipant<P>,
  'id' | 'identity' | 'meta' | 'joinedAt' | 'isConnected'
>

// The server side of each public static (`lazyRoom.ts`), which takes its arguments.
const roomStatics = {
  create: createRoom,
  get: getRoom,
  getOrCreate: getOrCreateRoom,
  allow: allowRoom,
  host: hostRoom,
  join: joinRoom,
  list: listRooms,
  setMeta: (room: RoomOrId, meta: RoomMeta) => writeMeta(room, { replace: meta }),
  updateMeta: (room: RoomOrId, meta: RoomMeta) => writeMeta(room, { merge: meta }),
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
  if (config === null) return null
  return { id, ...config }
}

async function requireRoom(store: RoomStore, id: string): Promise<RoomIncarnation & RoomConfigRecord> {
  const room = await findRoom(store, id)
  if (room === null) throw roomNotFoundError(id)
  return room
}

function roomNotFoundError(id: string): RoomError {
  return new RoomError('ROOM_NOT_FOUND', `Room not found: ${id}`)
}

async function createRoom(id: string, options: NormalizedRoomOptions): Promise<Room> {
  assertRoomId(id)
  const store = getRoomPlane().call()
  const result = await tryCreateRoom(store, id, options)
  if (result.kind === 'closing') throw new RoomError('ROOM_CLOSING', `Room is closing: ${id}`)
  if (result.kind !== 'created') throw new RoomError('ROOM_EXISTS', `Room already exists: ${id}`)
  return result.replica.handle({ checks: new RoomChecks(options.schema, options.types) })
}

async function getRoom(id: string, { tail, schema, types }: RoomOpening & { tail: boolean }): Promise<Room | null> {
  const store = getRoomPlane().call()
  const found = await findRoom(store, id)
  if (found === null) return null
  try {
    const replica = await openReplica(store, found)
    const room = replica.handle({ checks: new RoomChecks(schema, types) })
    if (tail) await ServerRoom.handleOf(room).startTail(store)
    return room
  } catch (error) {
    if (isRoomError(error) && error.code === 'ROOM_CLOSED') return null
    throw error
  }
}

// An existing view catches up as needed. A new one reads both the roster and the room's meta.
async function openReplica(store: RoomStore, incarnation: RoomIncarnation & RoomConfigRecord): Promise<RoomReplica> {
  const { id } = incarnation
  const held = RoomReplica.of(incarnation.inc)
  if (held !== undefined) return await held.caughtUp(store)
  const [roster, meta] = await allSettledOrThrow([
    reapAndReadRoster(store, incarnation),
    requireRoomMeta(store, id, incarnation),
  ])
  const replica = RoomReplica.seeded(id, incarnation, meta, roster.members)
  // One seeded meanwhile for a join alone has read no roster: its catch-up
  // is a step of the call too.
  if (replica.model.rosterKnown) return replica
  return await replica.caughtUp(store)
}

async function requireRoomMeta(store: RoomStore, id: string, config: RoomConfigRecord): Promise<StoredRoomMeta> {
  const stored = await readRoomMeta(store, id, config)
  if (stored === null) throw roomClosedError(id)
  return stored
}

async function getOrCreateRoom(id: string, options: NormalizedRoomOptions, tail: boolean): Promise<Room> {
  assertRoomId(id)
  const store = getRoomPlane().call()
  const result = await tryCreateRoom(store, id, options)
  if (result.kind === 'closing') throw new RoomError('ROOM_CLOSING', `Room is closing: ${id}`)
  let replica: RoomReplica
  if (result.kind === 'created') replica = result.replica
  else replica = await openReplica(store, { id, ...configFromHead(result.head) })
  const room = replica.handle({ checks: new RoomChecks(options.schema, options.types) })
  if (tail) await ServerRoom.handleOf(room).startTail(store)
  return room
}

const AFTER_HOOKS = [
  'onAfterJoin',
  'onAfterPublish',
  'onAfterSend',
] as const satisfies readonly (keyof RoomPermissions)[]

function allowRoom(room: Room, permissions: RoomPermissions): void {
  assertUsage(ServerRoom.isServerRoom(room), ROOM_ALLOW_USAGE)
  assertUsage(isObject(permissions), 'Room.allow() permissions should be an object')
  assertKnownOptions(permissions, [...PAGE_ACTIONS, ...AFTER_HOOKS], 'Room.allow()')
  for (const action of PAGE_ACTIONS) {
    const type = typeof permissions[action]
    assertUsage(
      type === 'undefined' || type === 'boolean' || type === 'function',
      `Room.allow() ${action} should be a boolean or a function`,
    )
  }
  for (const hook of AFTER_HOOKS) {
    const type = typeof permissions[hook]
    assertUsage(type === 'undefined' || type === 'function', `Room.allow() ${hook} should be a function`)
  }
  ServerRoom.handleOf(room).allow({ ...permissions })
}

async function joinRoom(room: RoomOrId, options: NormalizedJoinOptions, types?: ValueShield) {
  const id = roomIdOf(room)
  const store = getRoomPlane().call()
  const config = await requireRoom(store, id)
  // A view made for a join alone counts no member until a handle reads its roster.
  const replica =
    RoomReplica.of(config.inc) ?? RoomReplica.seeded(id, config, await requireRoomMeta(store, id, config), null)
  let checks: RoomChecks
  if (ServerRoom.isServerRoom(room)) checks = ServerRoom.handleOf(room).checks.withFallback(types)
  else checks = new RoomChecks(undefined, types)
  const handle = ServerRoom.handleOf(replica.handle({ checks }))
  return await handle.admitParticipant(store, options)
}

async function listRooms(prefix: string): Promise<RoomInfo[]> {
  const store = getRoomPlane().call()
  const rooms: RoomInfo[] = []
  let cursor: string | undefined
  do {
    const page = await store.reads.directoryList(prefix, cursor)
    cursor = page.cursor
    // `DIRECTORY_PAGE_SIZE` reads at once, each at its room's authority: a
    // Cloudflare page holds a page per region.
    for (let at = 0; at < page.entries.length; at += DIRECTORY_PAGE_SIZE) {
      const chunk = page.entries.slice(at, at + DIRECTORY_PAGE_SIZE)
      const listed = await allSettledOrThrow(chunk.map((entry) => listedRoom(store, entry)))
      for (const info of listed) if (info !== null) rooms.push(info)
    }
  } while (cursor !== undefined)
  return rooms
}

/** A directory entry as `Room.list()` lists it, while its listing is repaired; null once
 *  the room isn't open. Its reads and writes are steps of the list's call. */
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
    countListedRoom(store, { id: roomId, ...config }),
    readRoomMeta(store, roomId, config),
  ])
  if (count === null || stored === null) return null
  return { id: roomId, meta: metaObject(stored.entries), count, isEmpty: count === 0 }
}

/** Null once the room began closing after its head read, as it is then no longer listed. */
async function countListedRoom(store: RoomStore, room: RoomIncarnation): Promise<number | null> {
  try {
    return await reapAndCountRoster(store, room)
  } catch (error) {
    if (isRoomError(error) && openConfig(await store.reads.readHead(room.id), room.inc) === null) {
      return null
    }
    throw error
  }
}

// The new meta is already saved. A failed cleanup must leave the write successful.
async function writeMeta(target: RoomOrId, write: RoomMetaWrite): Promise<void> {
  const id = roomIdOf(target)
  let types
  if (ServerRoom.isServerRoom(target)) types = ServerRoom.handleOf(target).checks.types
  const store = getRoomPlane().call()
  const room = await requireRoom(store, id)
  const dropLeft = await writeRoomMeta(store, id, room, write, types)
  if (dropLeft) await dropReplacedMetaGenerations(getRoomPlane().direct, room).catch(reportRoomError)
}

async function hostRoom(room: Room, run: RunHost, types?: ValueShield): Promise<RemoteParticipant> {
  assertUsage(ServerRoom.isServerRoom(room), 'Room.host() expects a room obtained from Room.get()/Room.create()')
  assertUsage(typeof run === 'function', 'Room.host() expects a function that runs the host')
  const handle = ServerRoom.handleOf(room)
  await handle.replica.host.standBy({ handle, run, types })
  const host = handle.remotes.get(handle.replica.incarnation.inc)
  if (host === null) throw roomClosedError(room.id)
  return host
}

async function closeRoom(id: string): Promise<void> {
  assertRoomId(id)
  const store = getRoomPlane().call()
  const head = await store.reads.readHead(id)
  if (head === null) return
  const closed = await closeWithParts(store, { id, inc: configFromHead(head).inc })
  if (closed !== null) cancelClose(id, closed)
}

/** Closes each part of the room, then the room, unless a server came to host a part meanwhile: that one closes too.
 *  Closes nothing where a part can't be saved: it throws then. Returns what `closeIncarnation()` does. */
async function closeWithParts(store: RoomStore, room: RoomIncarnationId): Promise<string | null> {
  const { id, inc } = room
  try {
    for (;;) {
      await RoomReplica.of(inc)?.handInParts()
      const { names, unchanged } = await readOpenParts(store, room)
      if (names.length > 0) {
        await eachInFlight(names, (name) => savePart(store, room, name))
        await eachInFlight(names, (name) => closePart(store, room, name))
        continue
      }
      const closed = await closeIncarnation(store, id, { inc, cells: [unchanged] })
      if (closed !== null) return closed
    }
  } catch (error) {
    if (!isRoomError(error)) throw error
    // Another call is closing it, or did
    return await closeIncarnation(store, id, { inc })
  }
}

// Check the members before the lookup can write anything, even to clean up a lapsed lease.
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

async function removeParticipant(id: string, ref: OwnedParticipantRef, cause: LeaveCause): Promise<void> {
  const store = getRoomPlane().call()
  const incarnation = await findRoom(store, id)
  if (incarnation === null) {
    // An `{ identity }` matches nobody in a room that is missing or closed;
    // an `{ id }` names one who isn't there.
    if (ref.kind === 'id') throw roomNotFoundError(id)
    return
  }
  assertUsage(ref.kind !== 'id' || ref.id !== incarnation.inc, "Room.removeParticipant() can't remove the room's host")
  // No tab goes while another tab's leave would be refused for its size.
  const leavesFit = commitFitsBeforeWriting(store, { commits: (members) => leaveCommits(members, cause) })
  const members = await resolveParticipantRef(store, incarnation, ref, leavesFit)
  // Each eviction goes on after another failed, so the failure is told once every one settled.
  await eachInFlight(members, (member) => evictMember(store, incarnation, member, cause))
}

async function getRoomParticipants(id: string, identity: string | undefined): Promise<ParticipantInfo[]> {
  const store = getRoomPlane().call()
  const incarnation = await requireRoom(store, id)
  let members: MemberSnapshot[]
  if (identity === undefined) members = (await reapAndReadRoster(store, incarnation)).members
  else members = await reapAndResolveIdentity(store, incarnation, identity)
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

function publishToRoom(room: RoomOrId, data: unknown): Promise<RoomSendReceipt> {
  const id = roomIdOf(room)
  if (ServerRoom.isServerRoom(room)) {
    const { checks, replica } = ServerRoom.handleOf(room)
    return sendRoomData(id, checks.message('server', data), replica.incarnation)
  }
  return sendRoomData(id, data)
}

async function sendRoomData(id: string, data: unknown, room?: RoomIncarnation): Promise<RoomSendReceipt> {
  const record = encodeRoomRecord({ __r: 'data', from: '', data } satisfies RoomDataEnvelope)
  const store = getRoomPlane().call()
  const step = () => {
    if (room) return Promise.resolve(room)
    return requireRoom(store, id)
  }
  const send = async ({ inc }: RoomIncarnation) => {
    const target = { roomId: id, inc, lane: SEMANTIC_LANE }
    const commit = acceptedOrThrow(id, await commitLane(store, target, record))
    return { seq: commit.seq, timestamp: commit.timestamp }
  }
  return await store.send(id, { bytes: () => record.byteLength, step, send })
}

async function sendToParticipant(
  id: string,
  ref: OwnedParticipantRef,
  message: unknown,
): Promise<RoomSendReceipt | RoomSendReceipt[]> {
  const store = getRoomPlane().call()
  const dms = new DmEnvelopes(message)
  const step = async () => {
    const incarnation = await requireRoom(store, id)
    const members = await resolveParticipantRef(store, incarnation, ref, commitFitsBeforeWriting(store, dms))
    return { incarnation, members }
  }
  const send = async ({ incarnation, members }: Awaited<ReturnType<typeof step>>) => {
    if (ref.kind === 'id') {
      return deliveredOrThrow(id, await sendDm(store, incarnation, ref.id, dms.of(ref.id)))
    }
    const receipts: RoomSendReceipt[] = []
    // Each send goes on after another failed, so the failure is told once every one settled.
    try {
      await eachInFlight(members, async (member) => {
        const commit = await sendDm(store, incarnation, member.id, dms.of(member.id))
        // A tab that left since the user's tabs were read is skipped: the
        // others still get the message.
        if (commit.kind !== 'gone') receipts.push(deliveredOrThrow(id, commit))
      })
    } catch (error) {
      if (!receipts.length || !(error instanceof NotRunError)) throw error
      const sent = 'The message went out to another tab of the user: sending it again can deliver it twice.'
      throw new BackendError({ code: error.code, message: `${sent} ${error.message}` })
    }
    return receipts
  }
  return await store.send(id, { bytes: () => encodeRoomRecord(message).byteLength, step, send })
}

/** Each member's DM of `message`. The size check is given the first member's,
 *  which that member commits. Every other member's is encoded at its own commit,
 *  as its envelope differs only in the member id, which has one length: the length
 *  is asserted, so the check covers it. */
class DmEnvelopes implements CommitsOf {
  private checked: { member: string; envelope: Uint8Array } | null = null

  constructor(private readonly message: unknown) {}

  commits(members: readonly MemberSnapshot[]): SizedCommit[] {
    const [first] = members
    if (first === undefined) return []
    this.checked ??= { member: first.id, envelope: this.encode(first.id) }
    return [
      {
        lane: { kind: 'inbox', member: this.checked.member },
        payload: this.checked.envelope,
        kept: 'delivered',
      },
    ]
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
  room: RoomIncarnationId,
  member: string,
  envelope: Uint8Array,
): Promise<LaneCommit> {
  return await commitLane(store, inboxOf(room.id, room.inc, member), envelope, { required: hostedMembers([member]) })
}
