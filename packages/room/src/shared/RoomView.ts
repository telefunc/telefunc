export { RoomView, RoomRemotes, remoteBacking }

import { assert } from '../utils/assert.js'
import { getGlobalObject } from '../utils/getGlobalObject.js'
import { type ChannelPublishInfo, tetherTo, untether, type TELEFUNC_SHIELDS } from 'telefunc/__internal'
import type { ListenerOptions } from './disposer.js'
import type { MemberEntry, ResolvedSender } from './RoomModel.js'
import { readPresence } from './readers.js'
import type { Adder, DeliveryInfo, RoomState, TrackListenerOptions } from './RoomState.js'
import { fieldValue, participantFields } from './participantFields.js'
import { ownDelivered, ownDeliveredCause } from './arguments.js'
import { roomMessages } from './messages.js'
import type { MemberSnapshot } from './protocol.js'
import type {
  BinaryFrameInfo,
  LeaveCause,
  ParticipantMeta,
  ParticipantPresence,
  RemoteParticipant,
  Room,
  RoomMessage,
  RoomMeta,
  RoomSnapshotView,
  Sender,
} from '../types.js'

/** A listener the app gives `subscribe()` or `subscribeBinary()`. `info` is `any` because
 *  the public `subscribe()` overloads type it by `options.track`, which no implementation
 *  signature ties to the listener: with `unknown`, a room's class doesn't implement
 *  `Room` (TS2420), and as overloads over `info: DeliveryInfo & { from: Sender | null }`,
 *  the track overload isn't compatible with its implementation (TS2394). */
type ViewListener<Data> = (data: Data, info: any) => unknown

/** The participant `snapshot()` lists, with the meta, connection and package fields it shows. */
type ShownParticipant = {
  meta: ParticipantMeta
  isConnected: boolean
  fields: Readonly<Record<string, unknown>>
  participant: RemoteParticipant
}

/** A member's entry of `presence()`, with the serialized presence it shows. */
type ShownPresence = { serialized: string; value: ParticipantPresence }

/** Exact-keyed backing lets the serializer recover (room, member) without exposing a
 *  public brand. A remote and the participants `snapshot()` lists of it share one. */
type RemoteBacking = { state: RoomState; entry: MemberEntry }

function createGlobalObject() {
  return {
    remoteBackings: new WeakMap<object, RemoteBacking>(),
  }
}
declare module '../utils/getGlobalObject.js' {
  interface GlobalObjects {
    'shared/RoomView.ts': ReturnType<typeof createGlobalObject>
  }
}
const { remoteBackings } = getGlobalObject('shared/RoomView.ts', createGlobalObject)

/** The state and entry behind a minted `RemoteParticipant` (`null` for anything else). */
function remoteBacking(value: unknown): RemoteBacking | null {
  if (typeof value !== 'object' || value === null) return null
  return remoteBackings.get(value) ?? null
}

type RoomRemotesOptions = { state: RoomState; adder: Adder }

/** One adder's participants of a room: a remote per member, the participants its
 *  snapshots list, and the snapshots. What is added through them is the adder's. A side's
 *  handle makes the app's, which its participants share with the user's `Room`. */
class RoomRemotes {
  readonly state: RoomState
  readonly adder: Adder
  /** The room read through these, which a listener added on one of them holds
   *  open, as one added on the room does. */
  room: RoomView | null = null
  private readonly remotes = new WeakMap<MemberEntry, RemoteParticipant>()
  private readonly shown = new WeakMap<MemberEntry, ShownParticipant>()
  private latestSnapshot: { version: number; value: WeakRef<RoomSnapshotView> } | null = null
  /** Each member's entry of `presence()`, with the presence it
   *  shows, which is read once. */
  private readonly presences = new WeakMap<MemberEntry, ShownPresence>()
  /** What `presence()` returned last, returned again while its entries are the
   *  same; weak, as a listener holds it. */
  private lastPresence: WeakRef<readonly ParticipantPresence[]> | null = null

  constructor({ state, adder }: RoomRemotesOptions) {
    this.state = state
    this.adder = adder
  }

  get(id: string): RemoteParticipant | null {
    const entry = this.state.model.entry(id)
    if (!entry) return null
    return this.of(entry)
  }

  /** Who a listener hears from: the member's remote, or the snapshot of a
   *  sender this room doesn't know. */
  private sender(from: ResolvedSender): Sender {
    if (from.kind === 'member') return this.of(from.entry)
    return from.sender
  }

  /** A listener as the state calls it, with the sender it resolved, which the listener
   *  gets as `info.from`: `null` for the server. */
  taking<Data>(callback: ViewListener<Data>): (data: Data, info: DeliveryInfo, from: ResolvedSender | null) => unknown {
    return (data, info, sender) => {
      const from = sender && this.sender(sender)
      const { key, seq, timestamp } = info
      // A listener owns its info and delivered value. A spread costs about 200 more
      // instructions per message (the Room bench).
      if (info.kind === 'track') {
        // `fireTrack` already gave this listener bytes or a message of its own.
        return callback(data, {
          key,
          seq,
          timestamp,
          track: info.track,
          meta: ownDelivered(info.meta),
          from,
        })
      }
      return callback(ownDelivered(data), { key, seq, timestamp, from })
    }
  }

  visible(): RemoteParticipant[] {
    return this.state.model.visibleEntries().map((entry) => this.of(entry))
  }

  /** `join({ hidden: true })` members: routable, excluded from every roster read. */
  hidden(): RemoteParticipant[] {
    return [...this.state.model.entries()].filter((entry) => entry.hidden).map((entry) => this.of(entry))
  }

  /** Immutable view of the whole room, cached by the model's state
   *  version, so the reference is stable until something actually changes
   *  (the `useSyncExternalStore` contract). */
  snapshot(): RoomSnapshotView {
    const { model } = this.state
    const latest = this.latestSnapshot
    let cached: RoomSnapshotView | undefined
    if (latest?.version === model.version) cached = latest.value.deref()
    if (cached) return cached
    const participants = Object.freeze(model.visibleEntries().map((entry) => this.shownParticipant(entry)))
    const value = Object.freeze({
      id: model.roomId,
      meta: model.meta,
      count: model.count,
      isClosed: model.closed,
      isConnected: model.connected,
      participants,
    })
    untether(value) // holding a snapshot must not keep the room's wrapper alive
    this.latestSnapshot = { version: model.version, value: new WeakRef(value) }
    return value
  }

  /** The presence of each member `snapshot()` lists that has one, the same array while
   *  its entries are the same. */
  presence(): readonly ParticipantPresence[] {
    const entries: ParticipantPresence[] = []
    for (const entry of this.state.model.entries()) {
      if (entry.hidden || entry.presence === null) continue
      entries.push(this.presenceOf(entry, entry.presence))
    }
    const last = this.lastPresence?.deref()
    const same = last?.length === entries.length && entries.every((each, i) => each === last[i])
    if (same) return last
    const value = Object.freeze(entries)
    this.lastPresence = new WeakRef(value)
    return value
  }

  onPresence(callback: (presence: readonly ParticipantPresence[]) => void, options?: ListenerOptions): () => void {
    const deliver = deliverChanges(() => this.presence(), callback)
    return this.state.onPresence(deliver, options, this.adder)
  }

  /** The member's entry of `presence()`, the same object until its
   *  participant or its presence changes. */
  private presenceOf(entry: MemberEntry, serialized: string): ParticipantPresence {
    const participant = this.shownParticipant(entry)
    const shown = this.presences.get(entry)
    let state: ParticipantPresence['state']
    if (shown?.serialized === serialized) {
      if (shown.value.participant === participant) return shown.value
      state = shown.value.state
    } else {
      state = readPresence(serialized)
    }
    const value: ParticipantPresence = Object.freeze({ participant, state })
    this.presences.set(entry, { serialized, value })
    return value
  }

  /** The members of `ids` as `snapshot()` lists them now, in its order: a
   *  hidden member is never listed. */
  shownOf(ids: ReadonlySet<string>): RemoteParticipant[] {
    const shown: RemoteParticipant[] = []
    for (const entry of this.state.model.entries()) {
      if (shown.length === ids.size) break
      if (ids.has(entry.id) && !entry.hidden) shown.push(this.shownParticipant(entry))
    }
    return shown
  }

  /** A revived `RemoteParticipant`: the member's remote, or one that left
   *  where this room doesn't have it. */
  fromSnapshot(snap: MemberSnapshot): RemoteParticipant {
    return this.of(this.state.model.entryFromSnapshot(snap))
  }

  /** The member's remote, the same object while the entry lives. */
  of(entry: MemberEntry): RemoteParticipant {
    const existing = this.remotes.get(entry)
    if (existing) return existing
    const { state, adder } = this
    const { model } = state
    const remote: RemoteParticipant = {
      id: entry.id,
      get meta() {
        return entry.meta.object
      },
      get joinedAt() {
        return entry.joinedAt
      },
      get identity() {
        return entry.identity
      },
      get isConnected() {
        return model.isConnected(entry)
      },
      subscribe: (cb: ViewListener<unknown>, opts?: TrackListenerOptions) =>
        this.holding(state.subscribeMember(entry, this.taking(cb), opts, adder)),
      subscribeBinary: (cb, opts) => this.holding(state.subscribeMemberBinary(entry, this.taking(cb), opts, adder)),
      onChange: (cb, opts) => this.holding(state.onMember('change', cb, { entry, adder, options: opts })),
      onPresence: (cb, opts) => {
        const read = () => {
          if (entry.presence === null) return null
          return this.presenceOf(entry, entry.presence).state
        }
        const deliver = deliverChanges(read, cb)
        return this.holding(state.onMember('presence', deliver, { entry, adder, options: opts }))
      },
      onDisconnect: (cb, opts) => this.holding(state.onMember('disconnect', cb, { entry, adder, options: opts })),
      onReconnect: (cb, opts) => this.holding(state.onMember('reconnect', cb, { entry, adder, options: opts })),
      onLeave: (cb: (cause: LeaveCause) => void, opts?: ListenerOptions) =>
        this.holding(state.onMemberLeave((cause) => cb(ownDeliveredCause(cause)), { entry, adder, options: opts })),
    }
    for (const name of participantFields.keys()) {
      Object.defineProperty(remote, name, {
        get: () => fieldValue(entry.fields, name),
        enumerable: true,
      })
    }
    this.remotes.set(entry, remote)
    remoteBackings.set(remote, { state, entry })
    // Holding a remote doesn't hold its room open: a listener added on it
    // does, until it is removed.
    untether(remote)
    return remote
  }

  /** `stop` removes a listener: it holds the room open until it runs, as the stop of
   *  a listener added on the room does. */
  holding(stop: () => void): () => void {
    if (this.room) tetherTo(stop, this.room)
    return stop
  }

  /** The member's remote with its fields as they are now, the same object until they change. */
  private shownParticipant(entry: MemberEntry): RemoteParticipant {
    const meta = entry.meta.object
    const isConnected = this.state.model.isConnected(entry)
    const { fields } = entry
    const shown = this.shown.get(entry)
    if (shown?.meta === meta && shown.isConnected === isConnected && shown.fields === fields) {
      return shown.participant
    }
    const remote = this.of(entry)
    const values: PropertyDescriptorMap = {
      id: ownValue(entry.id),
      identity: ownValue(entry.identity),
      meta: ownValue(meta),
      joinedAt: ownValue(entry.joinedAt),
      isConnected: ownValue(isConnected),
    }
    for (const name of participantFields.keys()) values[name] = ownValue(fieldValue(fields, name))
    const participant: RemoteParticipant = Object.freeze(Object.create(remote, values))
    const backing = remoteBackings.get(remote)
    assert(backing !== undefined)
    remoteBackings.set(participant, backing)
    this.shown.set(entry, { meta, isConnected, fields, participant })
    return participant
  }
}

/** The side-neutral public `Room` over one adder's remotes: the user's (`ServerRoom`,
 *  `ClientRoom`), or the room a package's field sees, where what the field adds is the
 *  field's. Client and server keep their own I/O and lifecycle. */
class RoomView {
  /** Phantom: the publish shield rides the type only (see `RoomShield`), never a runtime field. */
  declare readonly [TELEFUNC_SHIELDS]: Room[typeof TELEFUNC_SHIELDS]
  protected readonly _remotes: RoomRemotes

  constructor(remotes: RoomRemotes) {
    this._remotes = remotes
    remotes.room = this
  }

  /** The remotes a read answers from; a server's room checks first how old its view is. */
  protected get _read(): RoomRemotes {
    return this._remotes
  }

  get id(): string {
    return this._remotes.state.model.roomId
  }

  get meta(): RoomMeta {
    return this._read.state.model.meta
  }

  get count(): number {
    return this._read.state.model.count
  }

  get isEmpty(): boolean {
    return this._read.state.model.count === 0
  }

  get isClosed(): boolean {
    return this._read.state.model.closed
  }

  get isConnected(): boolean {
    return this._read.state.model.connected
  }

  getParticipant(id: string): RemoteParticipant | null {
    return this._read.get(id)
  }

  snapshot(): RoomSnapshotView {
    return this._read.snapshot()
  }

  subscribe(callback: ViewListener<unknown>, options?: TrackListenerOptions): () => void {
    const remotes = this._remotes
    return remotes.state.subscribe(remotes.taking(callback), options, remotes.adder)
  }

  subscribeBinary(
    callback: (data: Uint8Array, info: ChannelPublishInfo & BinaryFrameInfo & { from: Sender }) => unknown,
    options?: TrackListenerOptions,
  ): () => void {
    const remotes = this._remotes
    return remotes.state.subscribeBinary(remotes.taking(callback), options, remotes.adder)
  }

  messages(options?: ListenerOptions): AsyncIterableIterator<RoomMessage> {
    return roomMessages(this, options?.signal, this._remotes.state.messageMemory())
  }

  onJoin(callback: (member: RemoteParticipant) => void, options?: ListenerOptions): () => void {
    const remotes = this._remotes
    return remotes.state.onJoin((entry) => callback(remotes.of(entry)), options, remotes.adder)
  }

  onLeave(callback: (member: RemoteParticipant, cause: LeaveCause) => void, options?: ListenerOptions): () => void {
    const remotes = this._remotes
    return remotes.state.onLeave(
      (entry, cause) => callback(remotes.of(entry), ownDeliveredCause(cause)),
      options,
      remotes.adder,
    )
  }

  onEmpty(callback: () => void, options?: ListenerOptions): () => void {
    return this._remotes.state.onEmpty(callback, options, this._remotes.adder)
  }

  onClose(callback: (cause: LeaveCause) => void, options?: ListenerOptions): () => void {
    const remotes = this._remotes
    return remotes.state.onClose((cause) => callback(ownDeliveredCause(cause)), options, remotes.adder)
  }

  onDisconnect(callback: () => void, options?: ListenerOptions): () => void {
    return this._remotes.state.onDisconnect(callback, options, this._remotes.adder)
  }

  onReconnect(callback: () => void, options?: ListenerOptions): () => void {
    return this._remotes.state.onReconnect(callback, options, this._remotes.adder)
  }

  onChange(callback: (snapshot: RoomSnapshotView) => void, options?: ListenerOptions): () => void {
    const remotes = this._remotes
    return remotes.state.onChange(() => callback(remotes.snapshot()), options, remotes.adder)
  }

  onPresence(callback: (presence: readonly ParticipantPresence[]) => void, options?: ListenerOptions): () => void {
    return this._remotes.onPresence(callback, options)
  }
}

/** A presence listener as the state calls it, on any change that may change what `read()`
 *  returns: `callback` gets each value it didn't get yet, never `undefined`. */
function deliverChanges<T>(read: () => T, callback: (value: T) => unknown): () => unknown {
  let delivered: T | undefined
  return () => {
    const value = read()
    if (value === delivered) return
    delivered = value
    return callback(value)
  }
}

/** A snapshot participant's value: its own, so it shadows the remote's getter. */
function ownValue(value: unknown): PropertyDescriptor {
  return { value, enumerable: true }
}
