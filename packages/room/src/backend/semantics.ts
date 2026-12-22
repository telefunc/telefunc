export {
  headExpectationHolds,
  commitPreconditionHolds,
  hasLapsed,
  unheldRequiredCell,
  isOpenIncarnation,
  materializeHead,
  publicHead,
  nextOrdering,
  countCell,
  encodeCellCounter,
  decodeCellCounter,
}
export type { StoredHead, HeldCell }

import type { CellCount, CellCounter, HeadExpectation, HeadNext, LaneId, RequiredCells, RoomHead } from './contract.js'
import { isObject, type OrderingInfo } from 'telefunc/__internal'
import { assert } from '../utils/assert.js'

// The authority rules both TypeScript drivers apply; Redis spells the same rules in Lua.

const counterTextEncoder = new TextEncoder()
const counterTextDecoder = new TextDecoder()

/** A head as an authority stores it; `expiresAt` is when it lapses. */
type StoredHead = Omit<RoomHead, 'expiresAt'> & { expiresAt: number | null }

/** The exchange's next head as stored: its expiry and close-lease deadline are minted
 *  here, from authority time, and never supplied by a caller. */
function materializeHead(next: HeadNext, now: number): StoredHead {
  const { rev, currentInc, state, config, closeLease } = next.head
  const { ttlMs } = next
  let expiresAt: number | null = null
  if (ttlMs !== undefined) expiresAt = now + ttlMs
  const stored: StoredHead = { rev, currentInc, state, config, expiresAt }
  if (closeLease !== undefined) {
    stored.closeLease = { id: closeLease.id, until: now + closeLease.durationMs }
  }
  return stored
}

/** A stored head as a read hands it out, with the `config` bytes the driver hands out. */
function publicHead(head: StoredHead, config: Uint8Array): RoomHead {
  const view: RoomHead = { rev: head.rev, currentInc: head.currentInc, state: head.state, config }
  if (head.closeLease !== undefined) {
    view.closeLease = { id: head.closeLease.id, until: head.closeLease.until }
  }
  if (head.expiresAt !== null) view.expiresAt = head.expiresAt
  return view
}

function isOpenIncarnation<H extends Omit<RoomHead, 'expiresAt'>>(head: H | null, inc: string): head is H {
  return head?.currentInc === inc && head.state === 'open'
}

function headExpectationHolds(
  expected: HeadExpectation,
  current: Omit<RoomHead, 'expiresAt'> | null,
  now: number,
): boolean {
  if (expected.form === 'absent') return current === null
  if (current === null || current.rev !== expected.rev) return false
  switch (expected.form) {
    case 'rev':
      return true
    case 'takeover':
      return current.state === 'closing' && current.closeLease !== undefined && current.closeLease.until < now
    case 'finalize':
      return current.state === 'closing' && current.closeLease?.id === expected.lease
  }
}

/** A lane commit needs its incarnation open; only the close's own control
 *  commit lands while it is closing. */
function commitPreconditionHolds(
  head: Omit<RoomHead, 'expiresAt'> | null,
  {
    inc,
    laneKind,
    closingLease,
    now,
  }: { inc: string; laneKind: LaneId['kind']; closingLease: string | undefined; now: number },
): boolean {
  if (head === null || head.currentInc !== inc) return false
  if (closingLease === undefined) return head.state === 'open'
  return (
    laneKind === 'control' &&
    head.state === 'closing' &&
    head.closeLease?.id === closingLease &&
    now <= head.closeLease.until
  )
}

/** Whether a cell that lapses at `lapsesAt` (authority time, none for a cell that
 *  never lapses) has lapsed by `now`. */
function hasLapsed(lapsesAt: number | undefined, now: number): boolean {
  return lapsesAt !== undefined && lapsesAt < now
}

/** A cell as a commit's check of its required cells finds it. */
type HeldCell = { bytes: Uint8Array; lapsed: boolean }

const referenceDecoder = new TextDecoder()

/** The first of `required.keys` that doesn't hold (`RequiredCells`), each cell as
 *  `cell` finds it; none once all hold. */
function unheldRequiredCell(
  { keys, beside }: RequiredCells,
  cell: (key: string) => HeldCell | undefined,
): string | undefined {
  for (const key of keys) {
    if (cell(key) === undefined) return key
    if (beside === undefined || !key.startsWith(beside.of)) continue
    const reference = cell(beside.reference + key.slice(beside.of.length))
    const target = reference && cell(beside.target + referenceDecoder.decode(reference.bytes))
    if (target === undefined || target.lapsed) return key
  }
  return undefined
}

/** `seq` strictly increases per domain; `timestamp` is authority time,
 *  clamped so it never goes back. */
function nextOrdering(previous: OrderingInfo | undefined, now: number): OrderingInfo {
  return { seq: (previous?.seq ?? 0) + 1, timestamp: Math.max(now, previous?.timestamp ?? 0) }
}

/** A counter cell after `count` at authority time `now`: `written` when it changed,
 *  null when absent and not created. */
function countCell(
  current: Uint8Array | undefined,
  count: CellCount,
  now: number,
): { counter: CellCounter; written: boolean } | null {
  const { delta, create } = count
  if (current === undefined) {
    if (!create) return null
    return { counter: { value: delta, changedAt: now }, written: true }
  }
  const counter = decodeCellCounter(current)
  if (delta === 0) return { counter, written: false }
  return { counter: { value: counter.value + delta, changedAt: now }, written: true }
}

function encodeCellCounter(counter: CellCounter): Uint8Array {
  return counterTextEncoder.encode(JSON.stringify(counter))
}

/** A counter cell as `encodeCellCounter()` wrote it. */
function decodeCellCounter(bytes: Uint8Array): CellCounter {
  const counter: unknown = JSON.parse(counterTextDecoder.decode(bytes))
  assert(isObject(counter), 'A counter cell is not an object')
  const { value, changedAt } = counter
  assert(typeof value === 'number' && typeof changedAt === 'number', 'A counter cell has no value or change time')
  return { value, changedAt }
}
