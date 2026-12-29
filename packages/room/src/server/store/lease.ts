export { HOLD_VIEWS, REMOVE_VIEW, END_LEASE, REMOVE_LEASE, holdViews, removeView, reapLeases }

// A server's lease in one room incarnation, on the store's clock: the members it joined
// and the pages' views it holds name it, and its server renews it. An outage of the store
// keeps every server from renewing, so whoever finds a lease lapsed first gives it a last
// call, which its server, if it lives, answers with its next check-in or write. Once that
// lapsed too, any server ends the lease, removes what it hosted, then the ended lease.
// Several may do so at once, as each step finds what another did, and one that stops
// halfway leaves the ended lease to the next.

import { hostLocal } from 'telefunc/__internal'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { RoomOperation } from '../../backend/contract.js'
import type { RoomStore } from '../../backend/RoomStore.js'
import { afterHoldChange, holdDelta } from '../lifecycle/hold.js'
import type { HoldConfig, RoomIncarnation } from '../common/protocol.js'
import {
  endedLeaseCellKey,
  HOST_CELL_KEY,
  lastIdOfCellKey,
  leaseCellKey,
  leaseMemberCellPrefix,
  leaseViewCellPrefix,
  viewCellKey,
} from './cells.js'
import { readPrefix } from './cellStore.js'
import { endHolder, hostRecordIn } from './host.js'
import { eachInFlight, failingAfter } from './inFlight.js'
import { evictMember } from './members.js'
import { runOperation } from './operations.js'
import { releasePartsOf } from './part.js'
import { isLastCall, lastCallMutation, leaseHosting, runHosted, type LeaseState, type RoomLease } from './RoomLease.js'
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

/** Ends a lease whose last call lapsed: its server can't renew it, and hosts nothing more
 *  under it, the room's host (`host`, its member id) included. A lease that lapsed without
 *  one gets its last call. True once it is ended. */
const END_LEASE: RoomOperation<'endLease', { id: string; host: string }, boolean> = {
  name: 'endLease',
  plan(tx, { id, host }) {
    const key = leaseCellKey(id)
    const raw = tx.cell(key)
    // With the lease, as a plan that reads on asks the store once more.
    const record = hostRecordIn(tx.cell(HOST_CELL_KEY))
    if (raw === undefined) return true
    if (!tx.lapsed(key)) return false
    if (!isLastCall(raw)) {
      tx.write(lastCallMutation(id))
      return false
    }
    tx.write({ key, bytes: null })
    tx.write({ key: endedLeaseCellKey(id), bytes: new Uint8Array(), lapsesInMs: -1 })
    if (record?.holder?.lease === id) endHolder(tx, host, record)
    return true
  },
}

/** Removes an ended lease. */
const REMOVE_LEASE: RoomOperation<'removeLease', { id: string }, void> = {
  name: 'removeLease',
  plan(tx, { id }) {
    const key = endedLeaseCellKey(id)
    if (tx.cell(key) !== undefined) tx.write({ key, bytes: null })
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

/** Given the lapsed leases of an answer, by their cells' keys: gives each its last call, or
 *  ends it and removes what it hosted. Whether one is ended: only that changes who is in
 *  the room. */
async function reapLeases(store: RoomStore, room: RoomIncarnation, lapsed: ReadonlySet<string>): Promise<boolean> {
  let ended = false
  await eachInFlight(lapsed, async (key) => {
    if (await reapOnce(store, room, lastIdOfCellKey(key))) ended = true
  })
  return ended
}

type Reap = { store: RoomStore; done: Promise<boolean> }

const REAPS = Symbol('telefunc.room.reaps')

/** One reap of a lease at a time in this server: whoever finds it under way waits for it. */
async function reapOnce(store: RoomStore, room: RoomIncarnation, id: string): Promise<boolean> {
  const reaps = hostLocal(REAPS, () => new Map<string, Reap>())
  const underWay = reaps.get(id)
  if (underWay !== undefined) return await store.join(underWay.store, underWay.done)
  const done = reapLease(store, room, id)
  reaps.set(id, { store, done })
  try {
    return await done
  } finally {
    reaps.delete(id)
  }
}

/** The lease goes last: while it is there, a check-in finds what a reap that failed left. */
async function reapLease(store: RoomStore, room: RoomIncarnation, id: string): Promise<boolean> {
  const { value: ended } = await runOperation(store, room, END_LEASE, { id, host: room.inc })
  if (!ended) return false
  // A failed eviction is told at once, and the store refuses the removals the
  // views would still hand over; a failed removal is told once the evictions,
  // which wait for each leave's handoff, settled.
  const evicting = evictMembers(store, room, id)
  const removing = [removeViews(store, room, id), releasePartsOf(store, room, id)]
  await Promise.all([evicting, ...removing.map((step) => failingAfter(evicting, step))])
  await runOperation(store, room, REMOVE_LEASE, { id })
  return true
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
