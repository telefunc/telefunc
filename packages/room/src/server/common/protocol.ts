// Room storage records and the lane envelopes only instances read.
export type {
  RoomConfigRecord,
  HoldConfig,
  RoomIncarnation,
  RoomIncarnationId,
  RoomMemberRecord,
  DemandEntry,
  WhoEntry,
  RoomDemandPage,
  PresenceRelay,
  RoomDataEnvelope,
  RoomDmAckEnvelope,
}

import type { PresenceEntry, RoomResult, SenderStamp } from '../../shared/protocol.js'
import type { RoomMeta } from '../../types.js'

/** The head's config. `meta` is the one the room was created with, until its first meta
 *  write (see `meta.ts`). `inc` is random, not a counter: a room recreated after its
 *  tombstone lapses can't reuse an id a stale handle holds. */
type RoomConfigRecord = {
  meta: RoomMeta
  inc: string
  /** Its hold timeouts (see `hold.ts`); a room that never closes on its own has none. */
  hold: HoldConfig | null
}

type HoldConfig = { emptyTimeout: number; departureTimeout: number }

/** A room incarnation as the server's writes and lanes carry it: its id,
 *  its `inc` and its hold timeouts. */
type RoomIncarnation = RoomIncarnationId & { hold: HoldConfig | null }

/** A room incarnation as a store read or write names it. */
type RoomIncarnationId = { id: string; inc: string }

/** A member cell. It lives while the lease that joined it does (see `lease.ts`). Its meta
 *  is a cell per key in generation `metaGen` (see `memberMetaGenPrefix`). */
type RoomMemberRecord = {
  joinedAt: number
  /** The lease hosting the member; stored as `session`. */
  session: string
  /** Issued by the member's single owner, counting its meta and connection
   *  writes; orders `p-meta` events. */
  metaSeq: number
  /** The `metaSeq` of the replace that wrote the meta's keys, 0 for the join's. */
  metaGen: number
  identity?: string
  /** Joined with `unique: true`: its `identity`'s cell is its own. */
  unique?: true
  /** Hidden (`join({ hidden: true })`): routable, but not in the count, the
   *  roster or its events. */
  hidden?: boolean
  /** The page holding the member can't be reached, and the room waits for it. */
  disconnected?: true
}

/** What an instance receives: one track of a member, every track of a member (no
 *  `track`), or one track of every member but `except`, told once, then each member it
 *  starts (`on`) or stops being told without (`except: true`). A track it fetches by
 *  member (`byMember`) covers only the members it tells `{ member, byMember }` for, each
 *  told once that member's tracks reach it. `''` is the default track. */
type DemandEntry =
  | { kind: 'pair'; member: string; track: string }
  | { kind: 'member'; member: string }
  | { kind: 'fetched'; member: string; byMember: true }
  | { kind: 'track'; track: string; except: readonly string[]; byMember?: true }
  | { kind: 'except'; track: string; member: string; except: true }
  | WhoEntry

/** Who at a page receives what the page asks for: `track` of `member`, every
 *  track of `member` (no `track`), `track` of every member (no `member`), or
 *  every track of every member. `page` is a token the reporting instance minted
 *  for the page, and `by` one of the participants the page holds; a page holding
 *  none it may name is told without `by`. */
type WhoEntry = { kind: 'who'; page: string; by?: string; member?: string; track?: string }

/** Demand between instances, on the demand lane: entries one instance starts or stops
 *  receiving, in the order it told them, at most `ROOM_DEMAND_PAGE_ENTRIES`, its `page`th
 *  page. Its entries from `{ again: true }` to `{ again: false }` are all it receives. */
type RoomDemandPage = {
  __r: 'demand'
  instance: string
  page: number
  wants: Array<({ on: boolean } & DemandEntry) | { kind: 'again'; again: boolean }>
}

/** Presence between instances, on the presence lane: what the
 *  members `instance` owns set. */
type PresenceRelay = { instance: string; entries: PresenceEntry[] }

/** A message on the lane; its order rides the transport frame. A member's is stamped, so
 *  a receiver behind on the roster still names the sender; the server's
 *  (`Room.publish()`) has no sender, and `from: ''`. */
type RoomDataEnvelope = { __r: 'data'; from: string; data: unknown } & (
  | SenderStamp
  | { [K in keyof SenderStamp]?: never }
)
/** An ack DM's reply, on the original sender's inbox lane. */
type RoomDmAckEnvelope = { __r: 'dm-ack'; to: string; ackId: string } & RoomResult
