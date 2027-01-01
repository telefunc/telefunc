// Room wire envelopes, requests and notices, shared by client and server.
export { joinOf, joinedMember, inboxMessageFromWire, dmNotice, leaveCauseFromWire, leaveCauseToWire, watchStates }
export type {
  MemberSnapshot,
  RoomSnapshotMetadata,
  ParticipantSeed,
  ParticipantStubMetadata,
  RemoteParticipantMetadata,
  RoomRosterEvent,
  RoomJoinedEvent,
  RoomDemandEvent,
  DemandChange,
  TrackWatch,
  TrackWatchState,
  RoomChangeEvent,
  RoomCtrlEnvelope,
  HostHolder,
  HostRecord,
  HostTurn,
  PartRecord,
  PartSave,
  RoomMetaEntry,
  RoomMetaUpdate,
  RoomDataEvent,
  SenderStamp,
  RoomDataPublish,
  RoomDmEnvelope,
  MemberMetaUpdate,
  WholeMemberUpdate,
  RoomFailure,
  RoomResult,
  RoomStubRequest,
  RoomWantParts,
  ParticipantStubWantParts,
  PresenceEntry,
  RoomPresenceEvent,
  PresenceDeclaration,
  ParticipantStubRequest,
  MemberMutationRequest,
  MemberRequest,
  ReliableStubNotice,
  OwnPresenceNotice,
  ParticipantStubNotice,
  MemberWants,
  InboxMessage,
  WireLeaveCause,
}

import { removedCause } from './leaveCause.js'
import type { TrackKey } from './binary.js'
import type { SetChange } from '../utils/sets.js'
import type { LeaveCause } from './leaveCause.js'
import type { ParticipantMeta } from '../types.js'
import type { RoomErrorCode } from './RoomError.js'

type MemberSnapshot = {
  id: string
  meta: ParticipantMeta
  joinedAt: number
  metaSeq: number
  identity?: string | null
  hidden?: boolean
  /** The page holding the member can't be reached, and the room waits for it. */
  disconnected?: true
}

/** A room as the response carries it, with its visible members; every
 *  later change relays on its channel. */
type RoomSnapshotMetadata = {
  channelId: string
  roomId: string
  meta: RoomMetaEntry[]
  closed: boolean
  /** The visible members, as of the response. */
  members: MemberSnapshot[]
  /** How many meta writes `meta` reflects, which orders later updates. */
  metaSeq: number
  maxFrameBytes?: number
}

/** Serializer metadata of a `RemoteParticipant` crossing the wire: its room,
 *  revived first, and the member snapshot. */
type RemoteParticipantMetadata = MemberSnapshot & { room: unknown; identity: string | null }

/** What a `LocalParticipant` starts with, `presence` serialized. */
type ParticipantSeed = {
  id: string
  meta: ParticipantMeta
  selfDelivery: boolean
  identity: string | null
  presence?: string
}

/** Serializer metadata of a `LocalParticipant` crossing the wire. */
type ParticipantStubMetadata = ParticipantSeed & {
  channelId: string
  roomId: string
  hidden?: boolean
  maxFrameBytes?: number
}

/** A change of the room, which its control lane carries. The origin applies its own event
 *  and later absorbs the echo: `join`/`leave`/`closed` are idempotent, `p-meta` and
 *  `update` order by `seq`, so every instance converges. */
type RoomChangeEvent =
  | {
      __r: 'join'
      id: string
      meta: ParticipantMeta
      joinedAt: number
      identity?: string
      hidden?: boolean
      /** Who had its identity and left as it joined with `unique: 'replace'`. */
      replaces?: string[]
    }
  | ({ __r: 'leave'; id: string; hidden?: boolean } & WireLeaveCause)
  | ({ __r: 'p-meta'; id: string; hidden?: boolean } & MemberMetaUpdate)
  | RoomMetaUpdate
  // The room closed, or, with `cause: 'removed'`, the page's last participant of it was removed.
  | ({ __r: 'closed' } & WireLeaveCause)

/** What the control lane carries: the room's changes, and what its instances ask each
 *  other, which no client gets. */
type RoomCtrlEnvelope =
  | RoomChangeEvent
  // An instance whose demand lane delivers, from now on or again, asks every other one
  // for its demand; one that missed a page of another's asks that one (`of`).
  | { __r: 'demand-ask'; instance: string; of?: string }
  // An instance whose presence lane delivers, from now on or again, asks every
  // other one for its members' presence.
  | { __r: 'presence-ask'; instance: string }
  // Who runs the room's host changed.
  | ({ __r: 'host' } & HostRecord)
  // Who hosts a part of the room changed, or the part was closed.
  | ({ __r: 'part'; name: string } & PartRecord)

/** Who hosts: the claim of its run, which a write of the room's host requires in the store,
 *  the lease it runs under, and its server, where the backend names servers
 *  (`ServerSigns`). */
type HostHolder = { claim: string; lease: string; server?: string }
/** What one server at a time hosts, `holder` null while nobody does. `turn` goes up with
 *  each run: of two records the newer one is known, whichever way each came. */
type HostTurn = { turn: number; holder: HostHolder | null }
/** The room's host. */
type HostRecord = HostTurn & { joinedAt: number }
/** A part of the room (`RoomPart`). `closes` counts how often it was closed, which counts
 *  as a turn too; until `closing`, by the authority's clock, its last host may still be
 *  saving, and nobody opens it. While `asked`, the host owes an answer. `refused` says why it
 *  couldn't save. */
type PartRecord = HostTurn & { closes: number; closing?: number; asked?: true; saved?: PartSave; refused?: string }
/** The last save that a part's host told of: its claim, and the turn up to which it saved what it had. */
type PartSave = { turn: number; claim: string }

/** A room meta key with its place: the `meta:seq` the write that added it
 *  read, and its index in that write. */
type RoomMetaEntry = [key: string, value: unknown, placeSeq: number, placeIndex: number]

/** The room meta at `seq`, whole, or as the write at `seq` changed it: a
 *  key it removed as `[key]`. */
type RoomMetaUpdate =
  | { __r: 'update'; seq: number; meta: RoomMetaEntry[]; changes?: never }
  | { __r: 'update'; seq: number; changes: (RoomMetaEntry | [key: string])[]; meta?: never }

/** A `LeaveCause` on the wire: no `cause` means the member left on its own. */
type WireLeaveCause = {
  cause?: 'removed' | 'disconnected' | 'closed' | 'unknown'
  reason?: unknown
}
/** The sender as its instance knew it at the send: its meta at `fromMetaSeq`, stamped
 *  by that instance, never the client. */
type SenderStamp = {
  fromMeta: ParticipantMeta
  fromMetaSeq: number
  fromIdentity?: string
  fromDisconnected?: true
}
/** A message as a client gets it: a member's, stamped only while the client can't name
 *  the sender yet, or the server's (`Room.publish()`), whose `from` is `''`. */
type RoomDataEvent = { __r: 'data'; from: string; data: unknown } & Partial<SenderStamp>
/** What a client sends upward to publish. Its instance verifies membership
 *  and stamps `fromMeta`. */
type RoomDataPublish = { __r: 'data'; from: string; data: unknown; retain?: boolean }

/** Sent once a roster read corrected a drift, a part per frame, numbered from 0, each
 *  part reflecting every event relayed before it; `more` on all but the last. `rewound`:
 *  a failover rewound the room's meta seqs, so the next whole meta of the room and of
 *  each member applies, whatever its seq. */
type RoomRosterEvent =
  | {
      __r: 'roster'
      members: MemberSnapshot[]
      part: number
      more?: true
    }
  | { __r: 'rewound' }

/** To the client whose `req-join` (`reqId`) admitted the member, before any event naming it. */
type RoomJoinedEvent = { __r: 'joined'; reqId: number; id: string }

/** Who receives one of a member's tracks changed: the participants it names from now on
 *  (`add`) and no longer (`remove`), and likewise the pages that receive it with nobody
 *  to name (`pages`). Nobody receives it once it names no participant and no page. */
type DemandChange = SetChange<string> & { pages?: SetChange<string> }
/** Who receives one of a member's tracks: the participants named, by id, and the
 *  pages with nobody to name, by token. */
type TrackWatch = { readonly watchers: ReadonlySet<string>; readonly pages: ReadonlySet<string> }
/** A track's `TrackWatch`, as a client that attaches is sent it. */
type TrackWatchState = { track: TrackKey; watchers: string[]; pages: string[] }

/** Who receives each of a member's own tracks, told as it changes; a client that attaches
 *  again gets the whole state, since its offline buffer may have dropped changes. */
type RoomDemandEvent =
  | ({ __r: 'demand'; member: string; track: TrackKey } & DemandChange)
  | { __r: 'demand-state'; member: string; tracks: TrackWatchState[] }

/** On the recipient's inbox lane, which only its owner subscribes. `ackId` asks for a
 *  reply on the sender's inbox. A room-authored one has no sender (`from: ''`,
 *  `fromMeta: null`); a client that names the sender gets it unstamped. */
type RoomDmEnvelope = {
  __r: 'dm'
  to: string
  from: string
  data: unknown
  ackId?: string
  /** A package's message: for the field of that name
   *  (`defineParticipantField()`), never the app's `listen()`. */
  field?: string
  /** To the room's host: the claim of the run it is for, where its sender's server knew one. */
  claim?: string
} & (SenderStamp | UnstampedDm)
/** A DM with no stamp: the server's (`Room.send()`), whose `fromMeta` is null, or one
 *  relayed to a client that can already name its sender. */
type UnstampedDm = { fromMeta?: null } & { [K in Exclude<keyof SenderStamp, 'fromMeta'>]?: never }

/** A member's meta and connection at `seq`, whole, or as the write at `seq`
 *  changed them: a merge, with a key it removed as `undefined`, or the
 *  connection of the page holding the member. */
type MemberMetaUpdate =
  | { seq: number; meta: ParticipantMeta; disconnected?: true; attrs?: never; connected?: never }
  | { seq: number; attrs: ParticipantMeta; meta?: never; connected?: never }
  | { seq: number; connected: boolean; meta?: never; attrs?: never }
type WholeMemberUpdate = Extract<MemberMetaUpdate, { meta: ParticipantMeta }>

/** A safe Room failure: an Abort's value, or a caller-facing message tagged with the
 *  error it rejects as, a `RoomError`'s with its code. */
type RoomFailure =
  | { ok: false; kind: 'abort'; abortValue: unknown }
  | { ok: false; kind: 'shield' | 'overflow'; message: string }
  | { ok: false; kind: 'error'; code: RoomErrorCode; message: string }

/** A Room answer: to a request or publish, or an ack DM's reply; the value the call
 *  resolves to, or what it rejects with. */
type RoomResult = { ok: true; value: unknown } | RoomFailure

/** A member's meta, attributes and DM requests, as a participant stub carries them. */
type MemberMutationRequest =
  | { __r: 'req-set-meta'; meta: ParticipantMeta }
  | { __r: 'req-update-meta'; attrs: ParticipantMeta }
  | { __r: 'req-dm'; to: string; data: unknown; ack?: boolean }
  | { __r: 'req-private'; to: string; field: string; data: unknown }

/** What a member asks of its room: the requests both stubs take, and what
 *  a server participant does itself. */
type MemberRequest = MemberMutationRequest | { __r: 'req-leave' }

/** Client→server requests on a room stub; `id` is the acting member. */
type RoomStubRequest =
  | { __r: 'req-join'; reqId: number; meta: ParticipantMeta; selfDelivery: boolean }
  | (MemberRequest & { id: string })
  | { __r: 'dm-reply'; ackId: string; reply: RoomResult }
  | PresenceDeclaration

/** What a page wants of its room besides the room-wide messages: the members whose
 *  messages it wants, the member and track pairs whose bytes it wants (`null` naming
 *  every member or every track), and whose presence it wants. The parts of its
 *  broadcast's want, which carries the room-wide one as its text. */
type RoomWantParts = ParticipantStubWantParts & {
  members: string[]
  tracks: Array<[member: string | null, track: string | null]>
}

/** What a participant stub's page wants besides its notices: whose presence it
 *  wants, of the people its notices name. */
type ParticipantStubWantParts = {
  /** Every member's while the page has a room-level `onPresence()` listener, else the
   *  members with one of their own. */
  presence?: true | string[]
}

/** A member's presence, serialized, or `null` for none. */
type PresenceEntry = [id: string, presence: string | null]

/** The presence that changed since the page's last one, or, with `all`,
 *  every member's that has one. */
type RoomPresenceEvent = { __r: 'presence'; entries: PresenceEntry[]; all?: true }

/** A page's presence, sent without an ack at its tick: the presence of each member it
 *  holds on the channel, so the newest replaces one still waiting without losing another
 *  member's. `seq` orders a participant stub's server-originated presence notices against
 *  the holding client's own writes. */
type PresenceDeclaration = { __r: 'presence'; entries: PresenceEntry[]; seq?: number }

/** Client→server requests on a participant stub; an ack DM's reply is a
 *  `dm-reply`, as on a room stub. */
type ParticipantStubRequest =
  | {
      __r: 'req-publish'
      data: unknown
      retain?: boolean
    }
  | MemberRequest

/** What a participant stub's page never misses. Its participant's own meta is a `p-meta`
 *  with its id, as on a room's channel. Once someone receives one of its tracks, the
 *  room's roster and its events follow, which name them. */
type ReliableStubNotice =
  | ({ __r: 'left' } & WireLeaveCause)
  | RoomRosterEvent
  | Extract<RoomCtrlEnvelope, { __r: 'join' | 'leave' | 'p-meta' | 'update' }>
  | {
      __r: 'dm'
      from: string
      fromMeta: ParticipantMeta | null
      fromIdentity?: string
      data: unknown
      ackId?: string
      field?: string
    }
  | ({ __r: 'demand'; track: TrackKey } & DemandChange)
  | { __r: 'demand-state'; tracks: TrackWatchState[] }

/** A participant stub's own participant's presence, as server code set it. */
type OwnPresenceNotice = { __r: 'p-presence'; presence: string | null; after: number }

/** Server→client notices on a participant stub, with the presence its page wants. */
type ParticipantStubNotice = ReliableStubNotice | OwnPresenceNotice | RoomPresenceEvent

/** Which members' streams a holder wants on the text lane: `all` for room-level
 *  listeners, or a specific member set for participant-scoped ones. */
type MemberWants = { all: boolean; members: ReadonlySet<string> }

/** A delivered private message, as stamped by the sender's instance. `ackId` is present
 *  when the sender awaits a reply (`send(…, { ack: true })`). */
type InboxMessage = {
  from: string
  fromMeta: ParticipantMeta | null
  fromIdentity: string | null
  data: unknown
  ackId?: string
  /** A package's message, for the field of that name: it never reaches the app's `listen()`. */
  field?: string
}

type WireDm = Omit<RoomDmEnvelope, '__r' | 'to'>

function inboxMessageFromWire(dm: WireDm): InboxMessage {
  const msg: InboxMessage = {
    from: dm.from,
    fromMeta: dm.fromMeta ?? null,
    fromIdentity: dm.fromIdentity ?? null,
    data: dm.data,
  }
  if (dm.ackId) msg.ackId = dm.ackId
  if (dm.field !== undefined) msg.field = dm.field
  return msg
}

/** Who receives each track, whole, as a client that attaches is sent it. */
function watchStates(watches: ReadonlyMap<TrackKey, TrackWatch>): TrackWatchState[] {
  return Array.from(watches, ([track, { watchers, pages }]) => ({
    track,
    watchers: [...watchers],
    pages: [...pages],
  }))
}

function dmNotice(msg: InboxMessage): Extract<ReliableStubNotice, { __r: 'dm' }> {
  const notice: Extract<ReliableStubNotice, { __r: 'dm' }> = {
    __r: 'dm',
    from: msg.from,
    fromMeta: msg.fromMeta,
    data: msg.data,
  }
  if (msg.fromIdentity !== null) notice.fromIdentity = msg.fromIdentity
  if (msg.ackId) notice.ackId = msg.ackId
  if (msg.field !== undefined) notice.field = msg.field
  return notice
}

function leaveCauseFromWire(event: WireLeaveCause): LeaveCause {
  if (event.cause === 'removed') return removedCause(event.reason)
  return { type: event.cause ?? 'left' }
}

function leaveCauseToWire(cause: LeaveCause): WireLeaveCause {
  if (cause.type === 'removed') {
    if (cause.reason === undefined) return { cause: 'removed' }
    return { cause: 'removed', reason: cause.reason }
  }
  if (cause.type === 'left') return {}
  return { cause: cause.type }
}

/** The event of `member`'s join, as it is now. */
function joinOf({ id, meta, joinedAt, identity, hidden }: MemberSnapshot): Extract<RoomCtrlEnvelope, { __r: 'join' }> {
  const join: Extract<RoomCtrlEnvelope, { __r: 'join' }> = { __r: 'join', id, meta, joinedAt }
  if (identity) join.identity = identity
  if (hidden) join.hidden = true
  return join
}

/** The member a `join` event announces, before any meta write or track. */
function joinedMember(event: Extract<RoomCtrlEnvelope, { __r: 'join' }>): MemberSnapshot {
  const member: MemberSnapshot = {
    id: event.id,
    meta: event.meta,
    joinedAt: event.joinedAt,
    metaSeq: 0,
    identity: event.identity ?? null,
  }
  if (event.hidden) member.hidden = true
  return member
}
