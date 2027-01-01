export {
  newHoldConfig,
  newRoomHold,
  holdDelta,
  storedHoldRecord,
  afterHoldChange,
  scheduleNewRoomClose,
  maintainHold,
  cancelClose,
}
export type { HoldDelta }

// An unheld room closes on its own: the backend closes it (`RoomDriver.closesUnheld`), or
// else, and only then is there anything to do here, the server whose write leaves it unheld
// does on a timer, and the head's lapse, which every heartbeat on the room keeps ahead,
// removes it if no server is left to.

import { unrefTimer } from 'telefunc/__internal'
import { assert } from '../../utils/assert.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import { getGlobalObject } from '../../utils/getGlobalObject.js'
import { getRoomPlane } from '../../backend/plane.js'
import type { CellCount, CellCounter, HeadNext, RoomHead } from '../../backend/contract.js'
import type { RoomStore } from '../../backend/RoomStore.js'
import { decodeCellCounter, isOpenIncarnation } from '../../backend/semantics.js'
import { TIMER_DELAY_MAX_MS } from '../../shared/constants.js'
import { ROOM_HEARTBEAT_INTERVAL_MS, ROOM_LAPSE_AFTER_CLOSE_MS, ROOM_UNRENEWED_LAPSE_MS } from '../common/constants.js'
import type { HoldConfig, RoomIncarnation } from '../common/protocol.js'
import { HOLD_CELL_KEYS, HOLDS_CELL_KEY, JOINS_CELL_KEY } from '../store/cells.js'
import type { RoomCheck } from '../store/checkIn.js'
import { closeIncarnation } from './close.js'
import { EXCHANGE_CONFLICT, retryCompareExchange } from '../store/retryCompareExchange.js'
import { reportRoomError } from '../common/reportRoomError.js'
assertIsNotBrowser()

/** What holds a room (its non-hidden members and pages' views), and how many joins it had. */
type HoldCounts = { holds: number; joins: number }

/** `closesIn` is set while nothing holds the room: how long after `readAt` it closes, its
 *  unheld timeout counted from the last hold change. `readAt` is on the authority's
 *  clock, which an app server's may differ from. */
type HoldRecord = HoldConfig & HoldCounts & { closesIn?: number; readAt: number }

type HoldChange = { before: HoldCounts; after: HoldRecord }

/** A write's change to the hold counts: the counts it commits, and the
 *  change they made once committed. */
type HoldDelta = {
  counts: CellCount[]
  after(counters: ReadonlyMap<string, CellCounter>): HoldChange | null
}

function newHoldConfig(emptyTimeout: number, departureTimeout: number): HoldConfig | null {
  if (emptyTimeout === Infinity && departureTimeout === Infinity) return null
  return { emptyTimeout, departureTimeout }
}

/** Adds `delta` holds, and one join when `joining`; each count creates a counter it
 *  lacks, and the commit returns them. A room without hold timeouts counts nothing. */
function holdDelta(config: HoldConfig | null, delta: number, opts?: { joining?: boolean }): HoldDelta {
  let joins = 0
  if (opts?.joining) joins = 1
  if (config === null) return { counts: [], after: () => null }
  return {
    counts: [
      { key: HOLDS_CELL_KEY, delta, create: true },
      { key: JOINS_CELL_KEY, delta: joins, create: true },
    ],
    after(counters) {
      const after = holdRecord(config, counters)
      return { before: { holds: after.holds - delta, joins: after.joins - joins }, after }
    },
  }
}

/** The record from both counters, which every count creates. Without `readAt` (after an
 *  exchange), the record is as of the counters' last change. */
function holdRecord(config: HoldConfig, counters: ReadonlyMap<string, CellCounter>, readAt?: number): HoldRecord {
  const holds = counters.get(HOLDS_CELL_KEY)
  const joins = counters.get(JOINS_CELL_KEY)
  assert(holds !== undefined && joins !== undefined)
  const at = readAt ?? Math.max(holds.changedAt, joins.changedAt)
  const { emptyTimeout, departureTimeout } = config
  const record: HoldRecord = {
    emptyTimeout,
    departureTimeout,
    holds: holds.value,
    joins: joins.value,
    readAt: at,
  }
  const timeout = unheldTimeout(record)
  if (record.holds <= 0 && timeout !== Infinity) record.closesIn = holds.changedAt + timeout - at
  return record
}

/** The record from the counters among the cells read. */
function storedHoldRecord(hold: HoldConfig, { cells, now }: Pick<RoomCheck, 'cells' | 'now'>): HoldRecord {
  const counters = new Map<string, CellCounter>()
  for (const key of HOLD_CELL_KEYS) {
    const raw = cells.get(key)
    if (raw !== undefined) counters.set(key, decodeCellCounter(raw))
  }
  return holdRecord(hold, counters, now)
}

function unheldTimeout({ joins, emptyTimeout, departureTimeout }: HoldConfig & HoldCounts): number {
  if (joins > 0) return departureTimeout
  return emptyTimeout
}

/** After a committed hold change: an unheld room gets its close timer, a
 *  newly held one its lapse pushed out. */
function afterHoldChange(room: RoomIncarnation, change: HoldChange | null): void {
  if (change === null || getRoomPlane().closesUnheld) return
  const { before, after } = change
  if (after.closesIn !== undefined) return scheduleClose(room, after.closesIn)
  if (before.holds === 0 || before.joins > 0 !== after.joins > 0) {
    void extendLapseUntilDone(room, after, before.holds === 0)
  }
}

/** Again while it fails: until it wrote, a held room's head may lapse as an unheld one's. */
async function extendLapseUntilDone(room: RoomIncarnation, held: HoldRecord, firstHold: boolean): Promise<void> {
  let delay = 1_000
  for (;;) {
    try {
      return await extendLapse(getRoomPlane().call(), room, held, { firstHold })
    } catch (error) {
      reportRoomError(error)
      await new Promise((resolve) => unrefTimer(setTimeout(resolve, delay)))
      delay = Math.min(delay * 2, ROOM_HEARTBEAT_INTERVAL_MS)
    }
  }
}

/** A new room's hold, which the exchange creating its head writes with it: both counters,
 *  and the head's lapse just after the room would close, as nothing holds it yet. */
function newRoomHold(hold: HoldConfig | null): Pick<HeadNext, 'counts' | 'ttlMs'> {
  if (hold === null) return {}
  const { counts } = holdDelta(hold, 0)
  if (hold.emptyTimeout === Infinity || getRoomPlane().closesUnheld) return { counts }
  return { counts, ttlMs: hold.emptyTimeout + ROOM_LAPSE_AFTER_CLOSE_MS }
}

/** A new room nothing holds yet closes `emptyTimeout` after its creation. */
function scheduleNewRoomClose(room: RoomIncarnation): void {
  if (room.hold === null || room.hold.emptyTimeout === Infinity || getRoomPlane().closesUnheld) return
  scheduleClose(room, room.hold.emptyTimeout)
}

/** Each heartbeat keeps a held room's lapse ahead, or arms the close of an unheld one,
 *  whose timer's server may be gone. */
async function maintainHold(room: RoomIncarnation, check: RoomCheck): Promise<void> {
  if (room.hold === null || getRoomPlane().closesUnheld) return
  const record = storedHoldRecord(room.hold, check)
  if (record.closesIn !== undefined) scheduleClose(room, record.closesIn)
  else await extendLapse(getRoomPlane().direct, room, record, { head: check.head })
}

/** A held room's head lapses `ROOM_UNRENEWED_LAPSE_MS` and its timeout after a server last
 *  renewed it, which a heartbeat does once more than its interval of that has passed. A
 *  first hold always writes: the head lapses as a new room's until then. A `head` already
 *  read saves the first read; if it changed since, the exchange reads it again. */
async function extendLapse(
  store: RoomStore,
  { id, inc }: RoomIncarnation,
  record: HoldRecord,
  opts: { firstHold?: boolean; head?: RoomHead },
): Promise<void> {
  const firstHold = opts.firstHold === true
  let known = opts.head
  let held = record
  await retryCompareExchange(async () => {
    const head = known ?? (await store.reads.readHead(id))
    if (!isOpenIncarnation(head, inc)) return
    if (known === undefined && held.joins === 0) {
      // The first join changes the timeout. Read after the head, so a later join's renewal wins over this one.
      const read = await store.reads.readCells(id, inc, { keys: HOLD_CELL_KEYS })
      if (read.kind === 'stale-incarnation') return
      held = storedHoldRecord(held, read)
    }
    known = undefined
    const ttlMs = heldHeadTtl(unheldTimeout(held))
    const { expiresAt } = head
    if (!firstHold && ttlMs === undefined && expiresAt === undefined) return
    const bothLapse = ttlMs !== undefined && expiresAt !== undefined
    if (!firstHold && bothLapse && expiresAt >= held.readAt + ttlMs - getRoomPlane().checkInMs) {
      return
    }
    const result = await store.compareExchangeHead(
      id,
      { form: 'rev', rev: head.rev },
      {
        head: { rev: crypto.randomUUID(), currentInc: inc, state: 'open', config: head.config },
        ttlMs,
      },
    )
    if (result.kind === 'conflict') return EXCHANGE_CONFLICT
    return undefined
  })
}

/** The `ttlMs` of a held room's head: none where its timeout never ends. */
function heldHeadTtl(timeout: number): number | undefined {
  if (timeout === Infinity) return undefined
  return ROOM_UNRENEWED_LAPSE_MS + timeout
}

/** One close timer per room in this process, with the incarnation it closes; it
 *  checks the record again when it fires. */
function createGlobalObject() {
  return {
    closeTimers: new Map<string, { inc: string; timer: ReturnType<typeof setTimeout> }>(),
  }
}
declare module '../../utils/getGlobalObject.js' {
  interface GlobalObjects {
    'server/lifecycle/hold.ts': ReturnType<typeof createGlobalObject>
  }
}
const { closeTimers } = getGlobalObject('server/lifecycle/hold.ts', createGlobalObject)

function scheduleClose(room: RoomIncarnation, closesIn: number): void {
  clearTimeout(closeTimers.get(room.id)?.timer)
  const delay = Math.min(Math.max(closesIn, 0), TIMER_DELAY_MAX_MS)
  const timer = unrefTimer(
    setTimeout(() => {
      if (closeTimers.get(room.id)?.timer === timer) closeTimers.delete(room.id)
      void closeIfUnheld(room).catch(reportRoomError)
    }, delay),
  )
  closeTimers.set(room.id, { inc: room.inc, timer })
}

/** Incarnation `inc` closed: its close timer goes, a recreated room's stays. */
function cancelClose(id: string, inc: string): void {
  const scheduled = closeTimers.get(id)
  if (scheduled?.inc !== inc) return
  clearTimeout(scheduled.timer)
  closeTimers.delete(id)
}

/** Closes the room if nothing has held it for its timeout, in one step with the counts
 *  that say so: whoever joins meanwhile keeps it open. */
async function closeIfUnheld(room: RoomIncarnation): Promise<void> {
  const { id, inc, hold } = room
  if (hold === null) return
  const store = getRoomPlane().call()
  for (;;) {
    const read = await store.reads.readCells(id, inc, { keys: HOLD_CELL_KEYS })
    if (read.kind === 'stale-incarnation') return
    const { closesIn } = storedHoldRecord(hold, read)
    if (closesIn === undefined) return
    if (closesIn > 0) return scheduleClose(room, closesIn)
    const cells = HOLD_CELL_KEYS.map((key) => ({ key, version: read.versions.get(key) ?? null }))
    if ((await closeIncarnation(store, id, { inc, cells })) !== null) return
  }
}
