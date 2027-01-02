export { Room }
export type { NormalizedRoomOptions, RoomOpening }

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
import type { CheckedByTypes, SchemaOptions, SchemaValue, TELEFUNC_SHIELDS, ValueShield } from 'telefunc/__internal'
import { checkMessage, ownSchema, CHECKED_BY_TYPES, isObject, markHandled } from 'telefunc/__internal'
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
> = RoomInstance<M, P, Pub, Pres>

type RoomStatic = {
  readonly [TELEFUNC_SHIELDS]?: {}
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

// Take the arguments at the call, before Room's server code loads or the caller can change them.

function create<
  M extends RoomMeta = RoomMeta,
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  S extends RoomSchema = {},
>(
  id: string,
  ...args: OptionsArgument<RoomOptions<M> & { schema?: SchemaOptions<RoomSchema<P, Pub, Pres>, S> }>
): Promise<Room<M, SchemaValue<P, S['meta']>, SchemaValue<Pub, S['message']>, SchemaValue<Pres, S['presence']>>>
async function create(this: CheckedByTypes | undefined, id: string, options?: RoomOptions): Promise<Room> {
  const normalized = normalizeRoomOptions(options, this?.[CHECKED_BY_TYPES])
  return await withStatics((statics) => statics.create(id, normalized))
}

function get<
  M extends RoomMeta = RoomMeta,
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  S extends RoomSchema = {},
>(
  id: string,
  options?: RoomGetOptions & { schema?: SchemaOptions<RoomSchema<P, Pub, Pres>, S> },
): Promise<Room<M, SchemaValue<P, S['meta']>, SchemaValue<Pub, S['message']>, SchemaValue<Pres, S['presence']>> | null>
async function get(this: CheckedByTypes | undefined, id: string, options?: RoomGetOptions): Promise<Room | null> {
  assertKnownOptions(options, ['tail', 'schema'], 'Room.get()')
  const tail = options?.tail === true
  const schema = roomSchema(options?.schema)
  const types = this?.[CHECKED_BY_TYPES]
  return await withStatics((statics) => statics.get(id, { tail, schema, types }))
}

function getOrCreate<
  M extends RoomMeta = RoomMeta,
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  S extends RoomSchema = {},
>(
  id: string,
  ...args: OptionsArgument<GetOrCreateOptions<M> & { schema?: SchemaOptions<RoomSchema<P, Pub, Pres>, S> }>
): Promise<Room<M, SchemaValue<P, S['meta']>, SchemaValue<Pub, S['message']>, SchemaValue<Pres, S['presence']>>>
async function getOrCreate(this: CheckedByTypes | undefined, id: string, options?: GetOrCreateOptions): Promise<Room> {
  const { tail, ...roomOptions } = options ?? {}
  const normalized = normalizeRoomOptions(roomOptions, this?.[CHECKED_BY_TYPES])
  return await withStatics((statics) => statics.getOrCreate(id, normalized, tail === true))
}

function join<P extends ParticipantMeta = ParticipantMeta, Pub = unknown, Pres extends PresenceState = PresenceState>(
  room: Room<any, P, Pub, Pres> | string,
  options: UniqueJoinOptions<P, 'replace'>,
): Promise<LocalParticipant<P, Pub, Pres>>
function join<P extends ParticipantMeta = ParticipantMeta, Pub = unknown, Pres extends PresenceState = PresenceState>(
  room: Room<any, P, Pub, Pres> | string,
  options: UniqueJoinOptions<P>,
): Promise<LocalParticipant<P, Pub, Pres> | null>
function join<P extends ParticipantMeta = ParticipantMeta, Pub = unknown, Pres extends PresenceState = PresenceState>(
  room: Room<any, P, Pub, Pres> | string,
  ...args: OptionsArgument<JoinOptions<P>>
): Promise<LocalParticipant<P, Pub, Pres>>
async function join(this: CheckedByTypes | undefined, room: RoomOrId, options?: JoinOptions | UniqueJoinOptions) {
  const normalized = normalizeJoinOptions(options)
  const types = this?.[CHECKED_BY_TYPES]
  return await withStatics((statics) => statics.join(room, normalized, types))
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

async function setMeta(room: RoomOrId, meta: RoomMeta) {
  const owned = ownMetaArgument(meta, 'Room.setMeta() meta')
  await withStatics((statics) => statics.setMeta(room, owned))
}

async function updateMeta(room: RoomOrId, meta: RoomMeta) {
  const owned = ownMetaArgument(meta, 'Room.updateMeta() meta')
  await withStatics((statics) => statics.updateMeta(room, owned))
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
function publish<Pub>(room: Room<any, any, Pub, any> | string, data: NoInfer<Pub>): Promise<RoomSendReceipt> {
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
>(room: Room<M, P, Pub, Pres>, permissions: RoomPermissions<P, Pres>): void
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
>(
  room: Room<M, P, Pub, Pres>,
  run: (room: Room<M, P, Pub, Pres>, host: LocalParticipant<Partial<H>, Pub, Pres>) => StopHost | Promise<StopHost>,
): Promise<RemoteParticipant<Partial<H>, Pub, Pres> & { readonly [TELEFUNC_SHIELDS]: { meta: Partial<H> } }>
async function host(
  this: CheckedByTypes | undefined,
  room: Room,
  run: (room: Room, host: LocalParticipant) => StopHost | Promise<StopHost>,
): Promise<RemoteParticipant> {
  const types = this?.[CHECKED_BY_TYPES]
  return await withStatics((statics) => statics.host(room, run, types))
}

type RoomOpening = { schema?: RoomSchema; types?: ValueShield }
type NormalizedRoomOptions = RoomOpening & { meta: RoomMeta; emptyTimeout: number; departureTimeout: number }
function normalizeRoomOptions(options: RoomOptions | undefined, types?: ValueShield): NormalizedRoomOptions {
  assertUsage(options === undefined || isObject(options), 'Room options should be an object')
  assertKnownOptions(options, ['meta', 'emptyTimeout', 'departureTimeout', 'schema'], 'Room')
  const meta = options?.meta ?? {}
  assertUsage(isRecord(meta), 'options.meta should be an object')
  const defaults = getRoomConfig()
  const emptyTimeout = options?.emptyTimeout ?? defaults.emptyTimeout
  const departureTimeout = options?.departureTimeout ?? defaults.departureTimeout
  assertRoomTimeout(emptyTimeout, 'options.emptyTimeout')
  assertRoomTimeout(departureTimeout, 'options.departureTimeout')
  const checked = checkMessage('server', types, 'roomMeta', meta)
  return { meta: ownMetadata(checked), emptyTimeout, departureTimeout, schema: roomSchema(options?.schema), types }
}

function roomSchema(schema?: RoomSchema) {
  return ownSchema(schema, 'Room', ['message', 'presence', 'meta'])
}

/** Room's statics, each loading Room's server code on its first call; `allow`, which only
 *  a room that code made can reach, finds it loaded. */
const Room: RoomStatic = {
  create,
  get,
  getOrCreate,
  join,
  list,
  setMeta: (room, meta) => markHandled(setMeta(room, meta)),
  updateMeta: (room, meta) => markHandled(updateMeta(room, meta)),
  close: async (room) => withStatics((statics) => statics.close(roomIdOf(room))),
  removeParticipant,
  publish,
  send,
  getParticipants,
  allow,
  host,
}
