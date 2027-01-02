export type {
  Room,
  RoomInfo,
  RoomOptions,
  RoomSchema,
  CheckedRoom,
  MetaInput,
  MessageInput,
  RoomMeta,
  RoomGetOptions,
  GetOrCreateOptions,
  OptionsArgument,
  StateUpdate,
  MetaUpdate,
  JoinOptions,
  Unique,
  UniqueJoinOptions,
  PublishOptions,
  ParticipantMeta,
  PresenceState,
  ParticipantPresence,
  ReadonlyMeta,
  LocalParticipant,
  RemoteParticipant,
  TrackDemand,
  TracksWatchers,
  Sender,
  RoomPermissions,
  JoinRule,
  PublishRule,
  SendRule,
  MetaRule,
  PresenceRule,
  AfterPublishHook,
  AfterSendHook,
  AfterJoinHook,
  RoomSendReceipt,
  ParticipantRef,
  BinaryFrameInfo,
  BinaryPublishOptions,
  RoomMessage,
  RoomSnapshotView,
}

import type { ChannelPublishInfo } from 'telefunc/client'
import {
  type InferInput,
  type InferOutput,
  type ShieldArg,
  type StandardSchemaV1,
  type TELEFUNC_SHIELDS,
} from 'telefunc/__internal'

/** Type-only shields, generated from `P`, `Pub` and `Pres` and enforced at server ingress. */
type RoomShield<P, Pub, Pres> = {
  readonly [TELEFUNC_SHIELDS]: {
    meta: P
    data: Pub
    presence: Pres
  }
}

/** Room metadata (e.g. topic). Must be serializable. Read-only as Room hands it to you:
 *  build a new value to change any of it. */
type RoomMeta = Record<string, unknown>
/** Participant metadata (e.g. name, score). Must be serializable. Read-only as Room hands
 *  it to you: build a new value to change any of it. */
type ParticipantMeta = Record<string, unknown>
/** A participant's presence (e.g. its cursor, selection or typing status):
 *  fast-changing state everyone in the room sees, which Room keeps in
 *  memory only. Must be serializable. */
type PresenceState = Record<string, unknown>
/** A meta as Room hands it to you: read-only all the way down. Its objects and arrays are
 *  frozen, the methods that change a `Map`, `Set` or `Date` in it throw, and each read of
 *  a typed array in it gets a copy of its own. */
type ReadonlyMeta<T> = T extends Map<infer K, infer V>
  ? ReadonlyMap<ReadonlyMeta<K>, ReadonlyMeta<V>>
  : T extends Set<infer V>
    ? ReadonlySet<ReadonlyMeta<V>>
    : T extends Date | ArrayBufferView | ((...args: never[]) => unknown)
      ? T
      : T extends object
        ? { readonly [K in keyof T]: ReadonlyMeta<T[K]> }
        : T

/** An optional key also takes `undefined` to delete it, even with exact optional properties. */
type StateUpdate<T> = {
  readonly [K in keyof T]: ReadonlyMeta<T[K]> | Extract<undefined, T[K]>
}
/** A generic function can pass on a `Partial` of the metadata it was given or reads. */
type MetaUpdate<T> = Partial<T | ReadonlyMeta<T> | StateUpdate<T>>

/** A verified sender: a plain `{ id, meta, identity }`, or a live
 *  `RemoteParticipant`, which has the same fields. */
type Sender<P extends ParticipantMeta = ParticipantMeta> = {
  readonly id: string
  readonly meta: ReadonlyMeta<P>
  readonly identity: string | null
}

/** Decides a page's `room.join()`: return `true` to allow it. */
type JoinRule<P extends ParticipantMeta = ParticipantMeta> = (member: Sender<P>) => boolean | Promise<boolean>

/** Decides a page's `me.publish()` or `me.publishBinary()`: return `true` to allow it. `track` is `null` for a message
 *  on the room's message stream. */
type PublishRule<P extends ParticipantMeta = ParticipantMeta> = (
  from: Sender<P>,
  data: unknown,
  info: { track: string | null },
) => boolean | Promise<boolean>

/** Decides a page's `me.send()`: return `true` to allow it. */
type SendRule<P extends ParticipantMeta = ParticipantMeta> = (
  from: Sender<P>,
  to: Sender<P>,
  data: unknown,
) => boolean | Promise<boolean>

/** Return `true` to allow nonempty meta at join or a change with `me.setMeta()` or `me.updateMeta()`.
 *  `meta` is the whole new meta and `from.meta` the current one, which is `null` while they join. */
type MetaRule<P extends ParticipantMeta = ParticipantMeta> = (
  from: { readonly id: string; readonly meta: ReadonlyMeta<P> | null; readonly identity: string | null },
  meta: ReadonlyMeta<P>,
) => boolean | Promise<boolean>

/** Decides a presence a page sent: return `true` to allow it. A refused one leaves the participant's last one in place.
 *  Never async, as pages send presence many times a second. A cleared presence doesn't ask it. */
type PresenceRule<P extends ParticipantMeta = ParticipantMeta, Pres extends PresenceState = PresenceState> = (
  from: Sender<P>,
  presence: Pres,
) => boolean

/** A sent message's `seq` and `timestamp`: what `me.send()` without `ack`,
 *  `Room.publish()` and `Room.send()` resolve to, and what `onAfterSend` gets. */
type RoomSendReceipt = { seq: number; timestamp: number }

/** Runs after a room-wide text or binary publish commits (`data` is a binary frame's
 *  bytes); throwing cannot undo delivery. */
type AfterPublishHook<P extends ParticipantMeta = ParticipantMeta> = (
  from: Sender<P>,
  data: unknown,
  info: RoomSendReceipt & { track: string | null },
) => void | Promise<void>

/** Runs after a private message is delivered; throwing cannot undo delivery. */
type AfterSendHook<P extends ParticipantMeta = ParticipantMeta> = (
  from: Sender<P>,
  to: Sender<P>,
  data: unknown,
  info: RoomSendReceipt,
) => void | Promise<void>

/** Runs after a join commits and is announced; throwing cannot undo it. */
type AfterJoinHook<P extends ParticipantMeta = ParticipantMeta> = (
  member: Sender<P>,
  info: { joinedAt: number },
) => void | Promise<void>

/** What `Room.allow()` takes: what a page may do in the room it is returned, a boolean or a function per action.
 *  Only `true` allows the action. An action left out is refused.
 *  Throwing `Abort(reason)` in a rule closes everything the telefunction returned to that page. */
type RoomPermissions<P extends ParticipantMeta = ParticipantMeta, Pres extends PresenceState = PresenceState> = {
  /** `room.join()` */
  join?: boolean | JoinRule<P>
  /** `me.publish()` and `me.publishBinary()` */
  publish?: boolean | PublishRule<P>
  /** `me.send()` */
  send?: boolean | SendRule<P>
  /** `room.join()` with nonempty `meta`, `me.setMeta()` and `me.updateMeta()` */
  meta?: boolean | MetaRule<P>
  /** `me.setPresence()` and `me.updatePresence()` */
  presence?: boolean | PresenceRule<P, Pres>
  onAfterJoin?: AfterJoinHook<P>
  onAfterPublish?: AfterPublishHook<P>
  onAfterSend?: AfterSendHook<P>
}

/** One membership by id, or all memberships of an app identity. */
type ParticipantRef = { id: string } | { identity: string }

type InitialMeta<M> = {
  /** Metadata visible to all observers. Defaults to `{}` where no key is required. */
  meta: M
}
type MetaOption<M> = {} extends M ? Partial<InitialMeta<M>> : InitialMeta<M>
type OptionsArgument<O> = {} extends O ? [options?: O] : [options: O]

type SchemaFields = Exclude<ShieldArg, StandardSchemaV1>
type SchemaFor<T> = StandardSchemaV1<unknown, T> | (SchemaFields & { [K in keyof T]: SchemaFor<T[K]> })

type RoomSchema<P = ParticipantMeta, Pub = unknown, Pres = PresenceState> = {
  message?: SchemaFor<Pub>
  /** The presence schema must validate synchronously. */
  presence?: SchemaFor<Pres>
  meta?: SchemaFor<P>
}

type MetaInput<I, P> = I extends { meta: infer T } ? RecordInput<T> : P
type MessageInput<I, Pub> = I extends { message: infer T } ? T : Pub
type PresenceInput<I, Pres> = I extends { presence: infer T } ? RecordInput<T> : Pres
type RecordInput<T> = T extends ParticipantMeta ? T : ParticipantMeta
type Parsed<S, Default> = S extends ShieldArg ? InferOutput<S> : Default
type CheckedRoom<
  M extends RoomMeta,
  P extends ParticipantMeta,
  Pub,
  Pres extends PresenceState,
  S extends RoomSchema,
> = keyof S extends never
  ? Room<M, P, Pub, Pres>
  : Room<
      M,
      Parsed<S['meta'], P>,
      Parsed<S['message'], Pub>,
      Parsed<S['presence'], Pres>,
      { [K in keyof S]: InferInput<S[K]> }
    >

type SchemaOption<S> = {
  /** Check messages, presence and participant metadata from the page and the server. */
  schema?: S
}
type RoomOptions<M extends RoomMeta = RoomMeta, S extends RoomSchema = RoomSchema> = MetaOption<M> &
  RoomSetup &
  SchemaOption<S>
type GetOrCreateOptions<M extends RoomMeta = RoomMeta, S extends RoomSchema = RoomSchema> = MetaOption<M> &
  RoomSetup &
  RoomGetOptions<S>
interface RoomSetup {
  /** Milliseconds until close if no visible participant ever joined and no page has the room open.
   *  `Infinity` keeps it open. Default: `roomConfig.emptyTimeout` from `@telefunc/room`. */
  emptyTimeout?: number
  /** Milliseconds until close once no visible participant remains and no page has the room open.
   *  `Infinity` keeps it open. Default: `roomConfig.departureTimeout` from `@telefunc/room`. */
  departureTimeout?: number
}

type RoomGetOptions<S extends RoomSchema = RoomSchema> = SchemaOption<S> & {
  /** Hold a bounded server-side live tail until the client's first subscription. */
  tail?: boolean
}

/** What every `join()` takes, `meta` being optional unless `P` has a required key; `identity` and `hidden` are server-only. */
type CommonJoinOptions<P extends ParticipantMeta> = MetaOption<P> & {
  /** Whether the messages you publish are delivered back to the room
   *  object on your side (default: `true`). Turn off e.g. for video, where
   *  you don't want your own frames back. */
  selfDelivery?: boolean
  /** Trusted app identity, immutable for this membership. Server-only. */
  identity?: string
  /** Leave this full participant out of the roster. Server-only. */
  hidden?: boolean
}

/** Options for `join()`. */
type JoinOptions<P extends ParticipantMeta = ParticipantMeta> = CommonJoinOptions<P> & {
  /** Set together with `identity`: see `UniqueJoinOptions`. Server-only. */
  unique?: undefined
}

/** Who stays where a participant already has the `identity`: they (`'reject'`), or you
 *  (`'replace'`). */
type Unique = 'reject' | 'replace'

/** Options for a `join()` as the only participant with your `identity`, on any server.
 *  Server-only. */
type UniqueJoinOptions<
  P extends ParticipantMeta = ParticipantMeta,
  U extends Unique = Unique,
> = CommonJoinOptions<P> & {
  identity: string
  /** Where a participant has this `identity`, `'reject'` returns `null`, and
   *  `getParticipants()` shows them (a hidden one with `{ hidden: true }`); `'replace'`
   *  removes them, with the reason `'replaced'`. */
  unique: U
}

/** Immutable and reference-stable until the room changes. */
type RoomSnapshotView<
  M extends RoomMeta = RoomMeta,
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
> = {
  readonly id: string
  readonly meta: ReadonlyMeta<M>
  readonly count: number
  readonly isClosed: boolean
  readonly isConnected: boolean
  /** Each participant as of the snapshot: its methods, and its fields as
   *  they were. A participant that changed since the last snapshot is a
   *  new object, every other one the same. */
  readonly participants: readonly RemoteParticipant<P, Pub, Pres>[]
}

/** One participant's presence, as `room.onPresence()` lists it. */
type ParticipantPresence<
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
> = {
  /** The participant as `snapshot()` lists it. */
  readonly participant: RemoteParticipant<P, Pub, Pres>
  readonly state: ReadonlyMeta<Pres>
}

/** Lightweight room snapshot returned by `Room.list()`. */
type RoomInfo<M extends RoomMeta = RoomMeta> = {
  readonly id: string
  readonly meta: ReadonlyMeta<M>
  readonly count: number
  readonly isEmpty: boolean
}

/** Per-frame metadata of a track, straight from the frame header. */
type BinaryFrameInfo = {
  /** The track: its name, or `'main'` for what is published without one. */
  track: string
  /** Publisher metadata, or `null` when absent. */
  meta: Record<string, unknown> | null
}

/** Publish-side options for text messages. */
type PublishOptions = {
  /** Your named track (≤ 255 UTF-8 bytes) to publish on, which viewers `subscribe()` to
   *  with `{ track }`. Without it, the message goes on the room's message stream, where
   *  everyone gets every message in one order. */
  track?: string
  /** Keep this as the room's last-write-wins retained message, or the track's retained message. */
  retain?: boolean
} & (
  | { lossy?: false }
  | {
      track: string
      /** On a `track`: a newer message replaces one no connection has taken yet, so a
       *  page that can't keep up skips to the newest and the track's `info.seq` jumps
       *  over what it skipped. Without it, the message arrives, after the lossy ones
       *  published on its track before it. Needs `track`. */
      lossy: true
    }
)

/** Publish-side binary options. */
type BinaryPublishOptions = {
  /** Named substream (≤ 255 UTF-8 bytes). Subscribers can filter by it. Default: `'main'`. */
  track?: string
  /** Per-frame metadata surfaced as `info.meta` (≤ 65,535 bytes serialized). */
  meta?: Record<string, unknown>
  /** Keep this as the track's last-write-wins retained frame. */
  retain?: boolean
  /** A newer frame replaces one no connection has taken yet, so a page that can't
   *  keep up skips to the newest and the track's `info.seq` jumps over what it
   *  skipped. Without it, a page gets the frame, after the lossy ones published on
   *  its track before it, or leaves the room (`ChannelOverflowError`) where the
   *  server can't hold them. Default: `false`. */
  lossy?: boolean
}

/** What a room hands a listener with a message: its order, and `from`, who sent it,
 *  as it was when the message arrived. */
type MessageInfo<From> = ChannelPublishInfo & { from: From }

/** One message `messages()` yields: what a `subscribe()` or
 *  `subscribeBinary()` listener receives. */
type RoomMessage<Pub = unknown, P extends ParticipantMeta = ParticipantMeta> =
  | { type: 'text'; data: Pub; info: MessageInfo<Sender<P> | null> }
  | { type: 'binary'; data: Uint8Array; info: MessageInfo<Sender<P>> & BinaryFrameInfo }

type BinaryListener<P extends ParticipantMeta = ParticipantMeta> = (
  data: Uint8Array,
  info: MessageInfo<Sender<P>> & BinaryFrameInfo,
) => unknown

/** A returnable multi-party room with membership, meta, and events. Its
 *  reads answer at once: a page's room is current while the page is connected;
 *  a server's room is as of its `Room.get()`, and current from then on while
 *  you listen to it or have joined it. */
type Room<
  M extends RoomMeta = RoomMeta,
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  I = {},
> = {
  /** The ID the room was created with. */
  readonly id: string
  readonly meta: ReadonlyMeta<M>
  readonly count: number
  readonly isEmpty: boolean
  readonly isClosed: boolean
  /** False while Telefunc reconnects, and once the room closed. On a server, true until the
   *  room closes. */
  readonly isConnected: boolean

  /** Join the room with your participant `meta`, which may be left out where none of its
   *  keys is required. Returns your own participant handle. */
  join(options: UniqueJoinOptions<MetaInput<I, P>, 'replace'>): Promise<LocalParticipant<P, Pub, Pres, I>>
  join(options: UniqueJoinOptions<MetaInput<I, P>>): Promise<LocalParticipant<P, Pub, Pres, I> | null>
  join(...args: OptionsArgument<JoinOptions<MetaInput<I, P>>>): Promise<LocalParticipant<P, Pub, Pres, I>>

  /** Visible participants, or hidden participants when requested server-side. */
  getParticipants(options?: { hidden?: boolean }): RemoteParticipant<P, Pub, Pres>[]
  /** One participant, or `null`. */
  getParticipant(id: string): RemoteParticipant<P, Pub, Pres> | null

  /** Receive the messages published on `track`. Returns an unsubscribe function. */
  subscribe(
    callback: (data: Pub, info: MessageInfo<Sender<P>> & BinaryFrameInfo) => unknown,
    options: { track: string; signal?: AbortSignal },
  ): () => void
  /** Receive the room's messages: its participants', and your server's
   *  (`Room.publish()`), whose `info.from` is `null`. Returns an unsubscribe function. */
  subscribe(
    callback: (data: Pub, info: MessageInfo<Sender<P> | null>) => unknown,
    options?: { signal?: AbortSignal },
  ): () => void
  /** Receive all members' binary frames, optionally filtered to one track at the source. */
  subscribeBinary(
    callback: BinaryListener<P>,
    options?: {
      track?: string
      signal?: AbortSignal
    },
  ): () => void
  /** Iterate default-track messages and all binary frames until aborted,
   *  closed, or the loop ends. */
  messages(options?: { signal?: AbortSignal }): AsyncIterableIterator<RoomMessage<Pub, P>>

  /** A participant joined. */
  onJoin(callback: (member: RemoteParticipant<P, Pub, Pres>) => void, options?: { signal?: AbortSignal }): () => void
  /** A participant left: with `null` where they left or the room closed, `Abort` where your
   *  server removed them (`err.abortValue` is the `reason`), `NetworkError` where their page's
   *  connection is gone, or `RoomError` where why they left is no longer known. */
  onLeave(
    callback: (member: RemoteParticipant<P, Pub, Pres>, err: Error | null) => void,
    options?: { signal?: AbortSignal },
  ): () => void
  /** The last participant left. */
  onEmpty(callback: () => void, options?: { signal?: AbortSignal }): () => void
  /** The room closed: with `null` where `Room.close()` closed it or it ended by itself, or
   *  with `NetworkError` where the server lost messages of the room. On a page, also with
   *  `Abort` where the page's last participant of the room was removed (`err.abortValue` is
   *  the `reason`; the others leave with `null`) or the call was aborted, or with the
   *  error the page's connection ended with: `NetworkError`, or `ChannelOverflowError` where
   *  the page fell behind what the server holds for it. */
  onClose(callback: (err: Error | null) => void, options?: { signal?: AbortSignal }): () => void

  /** The page can't reach the room; it reconnects by itself. Never on a server. */
  onDisconnect(callback: () => void, options?: { signal?: AbortSignal }): () => void
  /** The page reaches the room again. */
  onReconnect(callback: () => void, options?: { signal?: AbortSignal }): () => void

  /** Anything `snapshot()` shows changed: someone joined or left, a
   *  participant's `meta`, connection or a field a package adds, the room's
   *  `meta` or connection, or the room closed. Gets the new `snapshot()`. */
  onChange(
    callback: (snapshot: RoomSnapshotView<M, P, Pub, Pres>) => void,
    options?: { signal?: AbortSignal },
  ): () => void
  /** Immutable whole-room view, reference-stable until the next change. */
  snapshot(): RoomSnapshotView<M, P, Pub, Pres>

  /** Receive the presence available on this page, in `snapshot()` order, then its
   *  changes while the room is open. The list is immutable, and an entry that
   *  didn't change is the same object. */
  onPresence(
    callback: (presence: readonly ParticipantPresence<P, Pub, Pres>[]) => void,
    options?: { signal?: AbortSignal },
  ): () => void
} & RoomShield<P, Pub, Pres>

/** Your returnable participant handle, returned by `join()`. */
interface LocalParticipant<
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
  I = {},
> extends RoomShield<P, Pub, Pres> {
  readonly id: string
  readonly meta: ReadonlyMeta<P>
  /** The app identity this membership was joined with (`null` when none was set). */
  readonly identity: string | null
  /** Whether the messages you publish are delivered back to the room
   *  object on your side. Set at `join()`. */
  readonly selfDelivery: boolean
  /** False while Telefunc reconnects the page holding you, and once you left. */
  readonly isConnected: boolean

  /** Publish a message to the whole room. */
  publish(data: MessageInput<I, Pub>, options?: PublishOptions): Promise<ChannelPublishInfo>
  /** Publish binary, optionally on a named track with per-frame metadata. */
  publishBinary(data: Uint8Array, options?: BinaryPublishOptions): Promise<ChannelPublishInfo>

  /** Send privately; `{ ack: true }` waits for the reply the recipient's `listen()`
   *  callback returns, and resolves to it. */
  send(to: string | Sender<P>, data: unknown): Promise<RoomSendReceipt>
  send(to: string | Sender<P>, data: unknown, options: { ack?: false }): Promise<RoomSendReceipt>
  send(to: string | Sender<P>, data: unknown, options: { ack: true }): Promise<unknown>
  /** Receive private messages, `info.from` being who sent it, or `null` for your server
   *  (`Room.send()`); returning a value answers an acknowledged send. */
  listen(
    callback: (data: unknown, info: { from: Sender<P> | null }) => unknown,
    options?: { signal?: AbortSignal },
  ): () => void

  /** Your tracks that someone receives now, by track name in code-unit
   *  order (as `sort()` orders strings). */
  readonly demand: readonly TrackDemand<P, Pub, Pres>[]
  /** What you show changed: your `meta`, whether you are connected, or `demand`.
   *  Synchronous changes are reported together. */
  onChange(callback: () => void, options?: { signal?: AbortSignal }): () => void
  /** Replace your metadata with the same input as at join. Propagates to all observers in real time. */
  setMeta(meta: ReadonlyMeta<MetaInput<I, P>>): Promise<void>
  /** Merge metadata per key; `undefined` deletes an optional key. */
  updateMeta(meta: MetaUpdate<MetaInput<I, P>>): Promise<void>

  /** Your presence as you last set it, or `null`. */
  readonly presence: ReadonlyMeta<Pres> | null
  /** Share fast-changing state, such as your cursor or selection: the room sends the
   *  latest up to about 30 times per second, keeps it in memory only, and removes it when
   *  you leave. Pass `null` to clear it. */
  setPresence(presence: ReadonlyMeta<PresenceInput<I, Pres>> | null): void
  /** Merge presence per key; `undefined` deletes an optional key. */
  updatePresence(presence: StateUpdate<PresenceInput<I, Pres>>): void

  leave(): Promise<void>
  /** You left: with `null` where you left or the room closed, `Abort` where your server removed
   *  you (`err.abortValue` is the `reason`, or `'replaced'` for a join with
   *  `unique: 'replace'`) or the call was aborted, or the error the page's connection
   *  ended with: `NetworkError`, or `ChannelOverflowError` where the page fell behind what the
   *  server holds for it. */
  onLeave(callback: (err: Error | null) => void, options?: { signal?: AbortSignal }): () => void
  /** The page holding you can't reach the room; the room keeps you meanwhile. */
  onDisconnect(callback: () => void, options?: { signal?: AbortSignal }): () => void
  /** The page holding you reaches the room again. */
  onReconnect(callback: () => void, options?: { signal?: AbortSignal }): () => void
}

/** Who receives some of your tracks: each person, and each page or
 *  server-side room with nobody to name, once. */
type TracksWatchers<
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
> = {
  readonly watchers: RemoteParticipant<P, Pub, Pres>[]
  readonly watcherCount: number
}

/** One of your tracks that someone receives now. */
type TrackDemand<
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
> = {
  /** The track; `'main'` for what you publish without one. The entry goes
   *  when the last one stops receiving it. */
  readonly track: string
  /** The people at the pages and server-side rooms receiving it, in the order your room
   *  lists its participants: never you, never a hidden participant. */
  readonly watchers: readonly RemoteParticipant<P, Pub, Pres>[]
  /** Everyone receiving it: the people in `watchers`, plus one for each
   *  page or server-side room that receives it and has nobody to list. At
   *  least 1, at least `watchers.length`. */
  readonly watcherCount: number
}

/** A returnable view of another room member, bound to its room's live state. An
 *  interface, so a package can add the fields it defines. */
interface RemoteParticipant<
  P extends ParticipantMeta = ParticipantMeta,
  Pub = unknown,
  Pres extends PresenceState = PresenceState,
> {
  /** Type-only: it is sent as a whole, so the shield generator looks for no functions inside it. */
  readonly [TELEFUNC_SHIELDS]?: {}
  readonly id: string
  readonly meta: ReadonlyMeta<P>
  /** The app identity stamped at join, or `null`. */
  readonly identity: string | null
  /** Unix epoch milliseconds. */
  readonly joinedAt: number
  /** False while the member's page can't be reached and the room waits for it, and once they left. */
  readonly isConnected: boolean

  /** Receive this member's messages on `track`. Returns an unsubscribe function. */
  subscribe(
    callback: (data: Pub, info: MessageInfo<Sender<P>> & BinaryFrameInfo) => unknown,
    options: { track: string; signal?: AbortSignal },
  ): () => void
  /** Receive only this member's messages. Returns an unsubscribe function. */
  subscribe(
    callback: (data: Pub, info: MessageInfo<Sender<P>>) => unknown,
    options?: { signal?: AbortSignal },
  ): () => void
  /** Receive only this member's binary frames, optionally filtered to one track. */
  subscribeBinary(
    callback: BinaryListener<P>,
    options?: {
      track?: string
      signal?: AbortSignal
    },
  ): () => void

  /** What this member shows changed: its `meta`, whether it is connected,
   *  or a field a package adds. */
  onChange(callback: () => void, options?: { signal?: AbortSignal }): () => void
  /** Receive this member's state or `null`, then updates until they
   *  leave (`onLeave()` tells when). */
  onPresence(callback: (state: ReadonlyMeta<Pres> | null) => void, options?: { signal?: AbortSignal }): () => void
  /** This member left the room. `err` as on `Room`'s `onLeave`. */
  onLeave(callback: (err: Error | null) => void, options?: { signal?: AbortSignal }): () => void
  /** This member's page can't be reached. The room keeps it until it's back,
   *  or it leaves with `NetworkError`. */
  onDisconnect(callback: () => void, options?: { signal?: AbortSignal }): () => void
  /** This member's page is back. */
  onReconnect(callback: () => void, options?: { signal?: AbortSignal }): () => void
}
