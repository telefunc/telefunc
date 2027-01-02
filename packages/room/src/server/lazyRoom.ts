export { Room }
export type { NormalizedRoomOptions }

import type {
  GetOrCreateOptions,
  OptionsArgument,
  JoinOptions,
  UniqueJoinOptions,
  LocalParticipant,
  ParticipantMeta,
  ParticipantRef,
  PresenceState,
  ReadonlyMeta,
  RemoteParticipant,
  Room as RoomInstance,
  RoomGetOptions,
  RoomSchema,
  CheckedRoom,
  MetaInput,
  MessageInput,
  RoomInfo,
  RoomMeta,
  RoomOptions,
  RoomPermissions,
  RoomSendReceipt,
  MetaUpdate,
} from '../types.js'
import type { StopHost } from './lifecycle/HostRun.js'
import type { ParticipantInfo } from './roomStatics.js'
import { loadRoomServer, loadedRoomServer, type RoomServer } from './load.js'
import { roomIdOf, type RoomOrId } from './roomId.js'
import { assertUsage } from '../utils/assert.js'
import { isObject, markHandled } from 'telefunc/__internal'
import {
  assertKnownOptions,
  assertParticipantIdentity,
  isRecord,
  normalizeJoinOptions,
  ownMessage,
  ownMetaArgument,
  ownMetadata,
  ownParticipantRef,
} from '../shared/arguments.js'
import { removedCause } from '../shared/leaveCause.js'
import { assertRoomTimeout, getRoomConfig } from './common/config.js'
import { ROOM_ALLOW_USAGE } from './common/constants.js'

type Room<
  M extends RoomMeta = RoomMeta,
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  I = {},
> = RoomInstance<M, P, Pub, Pres, I>

type RoomStatic = {
  create: typeof create
  get: typeof get
  getOrCreate: typeof getOrCreate
  allow: typeof allow
  host: typeof host
  join: typeof join
  list: typeof list
  setMeta<M extends RoomMeta>(room: Room<M, any, any, any> | string, meta: NoInfer<M | ReadonlyMeta<M>>): Promise<void>
  updateMeta<M extends RoomMeta>(room: Room<M, any, any, any> | string, meta: NoInfer<MetaUpdate<M>>): Promise<void>
  close(room: RoomOrId): Promise<void>
  removeParticipant: typeof removeParticipant
  publish: typeof publish
  send: typeof send
  getParticipants: typeof getParticipants
}

type Statics = RoomServer['roomStatics']

/** Calls one of Room's server statics: at once where Room's server code is
 *  loaded, else once it is. */
function withStatics<T>(call: (statics: Statics) => Promise<T>): Promise<T> {
  const server = loadedRoomServer()
  if (server !== undefined) return call(server.roomStatics)
  return loadRoomServer().then(({ roomStatics }) => call(roomStatics))
}

// Each static takes its arguments at the call, before Room's server code may load: what
// the caller changes later changes nothing, and an argument that can't be taken rejects
// the call. Each handle gets its types and schemas at the call that opens it.

function create<
  M extends RoomMeta = RoomMeta,
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  const S extends RoomSchema = {},
>(
  id: string,
  ...args: OptionsArgument<RoomOptions<M, S & RoomSchema<P, Pub, Pres>>>
): Promise<CheckedRoom<M, P, Pub, Pres, S>>
async function create(id: string, options?: RoomOptions): Promise<Room> {
  const normalized = normalizeRoomOptions(options)
  return await withStatics((statics) => statics.create(id, normalized))
}

function get<
  M extends RoomMeta = RoomMeta,
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  const S extends RoomSchema = {},
>(
  roomId: string,
  options?: RoomGetOptions<S & RoomSchema<P, Pub, Pres>>,
): Promise<CheckedRoom<M, P, Pub, Pres, S> | null>
async function get(roomId: string, options?: RoomGetOptions): Promise<Room | null> {
  assertKnownOptions(options, ['tail', 'schema'], 'Room.get()')
  const { tail, schema } = options ?? {}
  return await withStatics((statics) => statics.get(roomId, { tail, schema }))
}

function getOrCreate<
  M extends RoomMeta = RoomMeta,
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  const S extends RoomSchema = {},
>(
  id: string,
  ...args: OptionsArgument<GetOrCreateOptions<M, S & RoomSchema<P, Pub, Pres>>>
): Promise<CheckedRoom<M, P, Pub, Pres, S>>
async function getOrCreate(id: string, options?: GetOrCreateOptions): Promise<Room> {
  const { tail, ...roomOptions } = options ?? {}
  const normalized = normalizeRoomOptions(roomOptions)
  return await withStatics((statics) => statics.getOrCreate(id, normalized, tail === true))
}

function join<
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  I = {},
>(
  room: Room<any, P, Pub, Pres, I> | string,
  options: UniqueJoinOptions<MetaInput<I, P>, 'replace'>,
): Promise<LocalParticipant<P, Pub, Pres, I>>
function join<
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  I = {},
>(
  room: Room<any, P, Pub, Pres, I> | string,
  options: UniqueJoinOptions<MetaInput<I, P>>,
): Promise<LocalParticipant<P, Pub, Pres, I> | null>
function join<
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  I = {},
>(
  room: Room<any, P, Pub, Pres, I> | string,
  ...args: OptionsArgument<JoinOptions<MetaInput<I, P>>>
): Promise<LocalParticipant<P, Pub, Pres, I>>
async function join(room: RoomOrId, options?: JoinOptions | UniqueJoinOptions): Promise<LocalParticipant | null> {
  const normalized = normalizeJoinOptions(options)
  return await withStatics((statics) => statics.join(room, normalized))
}

function list<M extends RoomMeta = RoomMeta>(options?: { prefix?: string }): Promise<RoomInfo<M>[]>
async function list(options?: { prefix?: string }): Promise<RoomInfo[]> {
  assertUsage(
    options === undefined ||
      (isObject(options) && (options.prefix === undefined || typeof options.prefix === 'string')),
    'Room.list() options.prefix should be a string',
  )
  assertKnownOptions(options, ['prefix'], 'Room.list()')
  const prefix = options?.prefix ?? ''
  return await withStatics((statics) => statics.list(prefix))
}

async function removeParticipant(room: RoomOrId, target: ParticipantRef & { reason?: unknown }): Promise<void> {
  const ref = ownParticipantRef(target)
  const { reason } = target
  let ownReason: unknown
  if (reason !== undefined) ownReason = ownMessage(reason)
  const cause = removedCause(ownReason)
  await withStatics((statics) => statics.removeParticipant(roomIdOf(room), ref, cause))
}

/** Not awaited, its failure leaves no unhandled rejection, as `Broadcast.publish()`'s: Redis can
 *  be away. So does `send()`'s. */
function publish<Pub, I = {}>(
  room: Room<any, any, Pub, any, I> | string,
  data: NoInfer<MessageInput<I, Pub>>,
): Promise<RoomSendReceipt> {
  return markHandled(publishOwned(room, data))
}
async function publishOwned(room: RoomOrId, data: unknown): Promise<RoomSendReceipt> {
  // Loaded, the server code encodes the message at the call.
  let message = data
  if (loadedRoomServer() === undefined) message = ownMessage(data)
  return await withStatics((statics) => statics.publish(room, message))
}

/** One receipt for `{ id }`; for `{ identity }`, one per tab it reached,
 *  in the order they were delivered. */
function send(room: RoomOrId, target: { id: string }, data: unknown): Promise<RoomSendReceipt>
function send(room: RoomOrId, target: { identity: string }, data: unknown): Promise<RoomSendReceipt[]>
function send(room: RoomOrId, target: ParticipantRef, data: unknown): Promise<RoomSendReceipt | RoomSendReceipt[]> {
  return markHandled(sendOwned(room, target, data))
}
async function sendOwned(
  room: RoomOrId,
  target: ParticipantRef,
  data: unknown,
): Promise<RoomSendReceipt | RoomSendReceipt[]> {
  const ref = ownParticipantRef(target)
  const message = ownMessage(data)
  return await withStatics((statics) => statics.send(roomIdOf(room), ref, message))
}

function getParticipants<P extends ParticipantMeta = ParticipantMeta>(
  room: RoomOrId,
  target?: { identity: string },
): Promise<ParticipantInfo<P>[]>
async function getParticipants(room: RoomOrId, target?: { identity: string }): Promise<ParticipantInfo[]> {
  if (target !== undefined) {
    assertUsage(isObject(target), 'Room.getParticipants() target should be { identity }')
    assertParticipantIdentity(target.identity, 'Room.getParticipants() target identity')
  }
  const identity = target?.identity
  return await withStatics((statics) => statics.getParticipants(roomIdOf(room), identity))
}

function allow<
  M extends RoomMeta,
  P extends ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  I = {},
>(room: Room<M, P, Pub, Pres, I>, permissions: RoomPermissions<P, Pres>): void
function allow(room: Room, permissions: RoomPermissions): void {
  const server = loadedRoomServer()
  // Only Room's server code makes a room.
  assertUsage(server !== undefined, ROOM_ALLOW_USAGE)
  server.roomStatics.allow(room, permissions)
}

/** Runs `run` on one server at a time: the first that calls this for a room and, once that
 *  server is gone, another one that called it. `run` gets the room and its host, and
 *  returns what stops it; the next run finds what this one saved with `host.setMeta()` in
 *  `host.meta`. Resolves to the host, who stays the same whichever server runs it. */
function host<
  M extends RoomMeta,
  P extends ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  H extends ParticipantMeta = ParticipantMeta,
  I = {},
>(
  room: Room<M, P, Pub, Pres, I>,
  run: (
    room: Room<M, P, Pub, Pres, I>,
    host: LocalParticipant<Partial<H>, Pub, Pres, Omit<I, 'meta'>>,
  ) => StopHost | Promise<StopHost>,
): Promise<RemoteParticipant<Partial<H>, Pub, Pres>>
async function host(
  room: Room,
  run: (room: Room, host: LocalParticipant) => StopHost | Promise<StopHost>,
): Promise<RemoteParticipant> {
  return await withStatics((statics) => statics.host(room, run))
}

type NormalizedRoomOptions = {
  meta: RoomMeta
  emptyTimeout: number
  departureTimeout: number
  schema?: RoomSchema
}

function normalizeRoomOptions(options: RoomOptions | undefined): NormalizedRoomOptions {
  const schema = options?.schema
  assertUsage(options === undefined || isObject(options), 'Room options should be an object')
  assertKnownOptions(options, ['meta', 'emptyTimeout', 'departureTimeout', 'schema'], 'Room')
  const meta = options?.meta ?? {}
  assertUsage(isRecord(meta), 'options.meta should be an object')
  const defaults = getRoomConfig()
  const emptyTimeout = options?.emptyTimeout ?? defaults.emptyTimeout
  const departureTimeout = options?.departureTimeout ?? defaults.departureTimeout
  assertRoomTimeout(emptyTimeout, 'options.emptyTimeout')
  assertRoomTimeout(departureTimeout, 'options.departureTimeout')
  return { meta: ownMetadata(meta), emptyTimeout, departureTimeout, schema }
}

/** Room's statics, each loading Room's server code on its first call; `allow`, which only
 *  a room that code made can reach, finds it loaded. */
const Room: RoomStatic = {
  create,
  get,
  getOrCreate,
  join,
  list,
  setMeta: async (room, meta) => {
    const owned = ownMetaArgument(meta, 'Room.setMeta() meta')
    await withStatics((statics) => statics.setMeta(roomIdOf(room), owned))
  },
  updateMeta: async (room, meta) => {
    const owned = ownMetaArgument(meta, 'Room.updateMeta() meta')
    await withStatics((statics) => statics.updateMeta(roomIdOf(room), owned))
  },
  close: async (room) => withStatics((statics) => statics.close(roomIdOf(room))),
  removeParticipant,
  publish,
  send,
  getParticipants,
  allow,
  host,
}
