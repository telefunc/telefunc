export { HOLD_VIEWS, REMOVE_VIEW, END_LEASE, REMOVE_LEASE, holdViews, removeView, reapLeases, removeLeases }

// A server's lease in one room incarnation, on the store's clock: the members it joined
// and the pages' views it holds name it, and its server renews it. Once it lapsed, any
// server that wasn't out of touch itself ends it, removes what it hosted, then the lease.
// Several may do so at once, as each step finds what another did, and one that stops
// halfway leaves the ended lease to the next.

import { hostLocal } from 'telefunc/__internal'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { RoomOperation } from '../../backend/contract.js'
import { getRoomPlane } from '../../backend/plane.js'
import type { RoomStore } from '../../backend/RoomStore.js'
import { afterHoldChange, holdDelta } from '../lifecycle/hold.js'
import { outOfTouchMs } from '../common/liveness.js'
import type { HoldConfig, RoomIncarnation } from '../common/protocol.js'
import { leaseCellKey, lastIdOfCellKey, leaseMemberCellPrefix, leaseViewCellPrefix, viewCellKey } from './cells.js'
import { readPrefix } from './cellStore.js'
import { eachInFlight, failingAfter } from './inFlight.js'
import { evictMember } from './members.js'
import { runOperation } from './operations.js'
import {
  endedLeaseMutation,
  isEndedLease,
  leaseHosting,
  runHosted,
  type LeaseState,
  type RoomLease,
} from './RoomLease.js'
assertIsNotBrowser()

type HoldViewsArgs = { lease: LeaseState; ids: string[]; hold: HoldConfig }

/** Writes pages' views under a lease; each holds the room. Writing views
 *  already held changes nothing. It reads the views before the lease, so
 *  Redis reads them all in one round trip. */
const HOLD_VIEWS: RoomOperation<'holdViews', HoldViewsArgs, { keys: string[]; added: number } | 'lease-lost'> = {
  name: 'holdViews',
  plan(tx, { lease, ids, hold }) {
    const keys = ids.map((id) => viewCellKey(lease.id, id))
    const added = keys.filter((key) => tx.cell(key) === undefined)
    const leaseWrites = leaseHosting(lease, tx)
    if (leaseWrites === null) return 'lease-lost'
    for (const mutation of leaseWrites) tx.write(mutation)
    for (const key of added) tx.write({ key, bytes: new Uint8Array() })
    for (const count of holdDelta(hold, added.length).counts) tx.count(count)
    return { keys, added: added.length }
  },
}

/** Removes a view; false once it was gone. */
const REMOVE_VIEW: RoomOperation<
  'removeView',
  {
    key: string
    hold: HoldConfig | null
  },
  boolean
> = {
  name: 'removeView',
  plan(tx, { key, hold }) {
    if (tx.cell(key) === undefined) return false
    tx.write({ key, bytes: null })
    for (const count of holdDelta(hold, -1).counts) tx.count(count)
    return true
  },
}

/** Ends a lease that lapsed, or whose server is `gone`: its server can't renew it, and
 *  hosts nothing more under it. False where it was renewed or removed. */
const END_LEASE: RoomOperation<'endLease', { id: string; gone: boolean }, boolean> = {
  name: 'endLease',
  plan(tx, { id, gone }) {
    const key = leaseCellKey(id)
    const raw = tx.cell(key)
    if (raw === undefined || !(gone || tx.lapsed(key))) return false
    if (!isEndedLease(raw)) tx.write(endedLeaseMutation(id))
    return true
  },
}

/** Removes an ended lease. */
const REMOVE_LEASE: RoomOperation<'removeLease', { id: string }, void> = {
  name: 'removeLease',
  plan(tx, { id }) {
    const key = leaseCellKey(id)
    const raw = tx.cell(key)
    if (raw !== undefined && isEndedLease(raw)) tx.write({ key, bytes: null })
  },
}

/** Writes pages' views under the lease in one write, and returns their cells' keys; a
 *  room without hold timeouts keeps none. */
async function holdViews(store: RoomStore, room: RoomIncarnation, lease: RoomLease, ids: string[]): Promise<string[]> {
  const { hold } = room
  if (hold === null) return []
  const { value, counters } = await runHosted(lease, (state) =>
    runOperation(store, room, HOLD_VIEWS, { lease: state, ids, hold }),
  )
  if (value.added > 0) afterHoldChange(room, holdDelta(hold, value.added).after(counters))
  return value.keys
}

/** Removes a view by the key `holdViews` returned. */
async function removeView(store: RoomStore, room: RoomIncarnation, key: string): Promise<void> {
  const { value: removed, counters } = await runOperation(store, room, REMOVE_VIEW, { key, hold: room.hold })
  if (removed) afterHoldChange(room, holdDelta(room.hold, -1).after(counters))
}

const LEASES_HEARD = Symbol('telefunc.room.leasesHeard')

/** Asked at each answer of the store about a room's leases: whether a lapsed one tells
 *  that its server is gone. An outage of the store keeps every server from renewing, and
 *  a server that was frozen can't tell. So one that heard nothing for
 *  `outOfTouchMs()` trusts no lapse until a check-in interval after it heard again:
 *  by then each server that lives has renewed its lease. */
function trustsLapses(): boolean {
  const heard = hostLocal(LEASES_HEARD, () => ({ at: Infinity, trustedFrom: 0 }))
  const now = Date.now()
  if (now - heard.at > outOfTouchMs()) heard.trustedFrom = now + getRoomPlane().checkInMs
  heard.at = now
  return now >= heard.trustedFrom
}

/** Given the lapsed leases of an answer, by their cells' keys: ends each and removes what
 *  it hosted. False where it left them as they were (`trustsLapses()`) or there were none. */
async function reapLeases(store: RoomStore, room: RoomIncarnation, lapsed: ReadonlySet<string>): Promise<boolean> {
  if (!trustsLapses() || lapsed.size === 0) return false
  await removeLeases(store, room, { ids: Array.from(lapsed, lastIdOfCellKey), gone: false })
  return true
}

/** Ends each lease that lapsed, or all where their server is `gone`, and removes what
 *  they hosted. */
async function removeLeases(
  store: RoomStore,
  room: RoomIncarnation,
  { ids, gone }: { ids: readonly string[]; gone: boolean },
): Promise<void> {
  await eachInFlight(ids, (id) => reapOnce(store, room, { id, gone }))
}

type ReapedLease = { id: string; gone: boolean }
type Reap = { store: RoomStore; done: Promise<void> }

const REAPS = Symbol('telefunc.room.reaps')

/** One reap of a lease at a time in this server: whoever finds it under way waits for it. */
async function reapOnce(store: RoomStore, room: RoomIncarnation, lease: ReapedLease): Promise<void> {
  const { id } = lease
  const reaps = hostLocal(REAPS, () => new Map<string, Reap>())
  const underWay = reaps.get(id)
  if (underWay !== undefined) return await store.join(underWay.store, underWay.done)
  const done = reapLease(store, room, lease)
  reaps.set(id, { store, done })
  try {
    await done
  } finally {
    reaps.delete(id)
  }
}

/** The lease goes last: while it is there, a check-in finds what a reap that failed left. */
async function reapLease(store: RoomStore, room: RoomIncarnation, { id, gone }: ReapedLease): Promise<void> {
  const { value: ended } = await runOperation(store, room, END_LEASE, { id, gone })
  if (!ended) return
  // A failed eviction is told at once, and the store refuses the removals the
  // views would still hand over; a failed removal is told once the evictions,
  // which wait for each leave's handoff, settled.
  const evicting = evictMembers(store, room, id)
  await Promise.all([evicting, failingAfter(evicting, removeViews(store, room, id))])
  await runOperation(store, room, REMOVE_LEASE, { id })
}

/** Each member the lease hosted leaves `'disconnected'`. */
async function evictMembers(store: RoomStore, room: RoomIncarnation, lease: string): Promise<void> {
  const marks = await readPrefix(store, room, leaseMemberCellPrefix(lease))
  await eachInFlight(marks.keys(), (key) => evictMember(store, room, lastIdOfCellKey(key), { type: 'disconnected' }))
}

async function removeViews(store: RoomStore, room: RoomIncarnation, lease: string): Promise<void> {
  const views = await readPrefix(store, room, leaseViewCellPrefix(lease))
  await eachInFlight(views.keys(), (key) => removeView(store, room, key))
}
