export { RoomLease, serverOfLease, leaseMutation, lastCallMutation, isLastCall, leaseHosting, runHosted }
export type { LeaseState }

import type { CellCounter, CellMutation, KeptCell, OperationTx } from '../../backend/contract.js'
import { getRoomPlane } from '../../backend/plane.js'
import { lastCallMs, leaseTtlMs } from '../common/liveness.js'
import { leaseCellKey } from './cells.js'

/** The lease's cell, written again: it lapses `leaseTtlMs()` from now. */
function leaseMutation(id: string): KeptCell {
  return { key: leaseCellKey(id), bytes: new Uint8Array(), lapsesInMs: leaseTtlMs() }
}

const LAST_CALL = new TextEncoder().encode('last-call')

/** The cell of a lapsed lease as its last call: live again, until `lastCallMs()` from
 *  now or until its server writes it as `leaseMutation()` does. */
function lastCallMutation(id: string, raw: Uint8Array): CellMutation {
  const bytes = new Uint8Array(LAST_CALL.length + raw.length)
  bytes.set(LAST_CALL)
  bytes.set(raw, LAST_CALL.length)
  return { key: leaseCellKey(id), bytes, lapsesInMs: lastCallMs() }
}

function isLastCall(raw: Uint8Array): boolean {
  return LAST_CALL.every((byte, i) => raw[i] === byte)
}

/** A new lease's id, `<its server's name>.<a random id>`. */
function newLeaseId(): string {
  return `${getRoomPlane().serverName()}.${crypto.randomUUID().slice(0, 8)}`
}

/** The name of the server a lease is of. */
function serverOfLease(id: string): string {
  return id.slice(0, id.lastIndexOf('.'))
}

/** One per replica. Its id changes once the lease is lost: ended, or removed since. */
class RoomLease {
  private _id = newLeaseId()
  /** Whether a write hosting something under `_id` committed, so its cell was written. */
  private _created = false

  get id(): string {
    return this._id
  }

  get created(): boolean {
    return this._created
  }

  hosted(id: string): void {
    if (id === this._id) this._created = true
  }

  /** The lease `id` was found lost; what it hosted is its cleaner's. */
  lost(id: string): void {
    if (id !== this._id) return
    this._id = newLeaseId()
    this._created = false
  }
}

/** A lease as a write hosting something under it saw it: its id, and
 *  whether a write created its cell. */
type LeaseState = { id: string; created: boolean }

/** What a write hosting something under `lease` adds, given its plan's read of the
 *  lease's cell: nothing while it is live, the lease written again where it lapsed, has
 *  its last call or wasn't created yet, `null` once it is lost. */
function leaseHosting({ id, created }: LeaseState, tx: OperationTx): CellMutation[] | null {
  const key = leaseCellKey(id)
  const raw = tx.cell(key)
  if (raw === undefined) {
    if (created) return null
    return [leaseMutation(id)]
  }
  if (tx.lapsed(key) || isLastCall(raw)) return [leaseMutation(id)]
  return []
}

/** Runs an operation that hosts something under `lease`, as `run` runs it under the
 *  lease's state. A lease found lost is replaced, and the operation runs again under the
 *  replacement, whose cell it writes. */
async function runHosted<Value>(
  lease: RoomLease,
  run: (state: LeaseState) => Promise<{
    value: Value | 'lease-lost'
    counters: Map<string, CellCounter>
  }>,
): Promise<{ value: Value; counters: Map<string, CellCounter> }> {
  for (;;) {
    const id = lease.id
    const { value, counters } = await run({ id, created: lease.created })
    if (value !== 'lease-lost') {
      lease.hosted(id)
      return { value, counters }
    }
    lease.lost(id)
  }
}
