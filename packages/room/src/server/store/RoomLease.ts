export { RoomLease, leaseMutation, leaseHosting, runHosted }
export type { LeaseState }

import type { CellCounter, CellMutation, OperationTx } from '../../backend/contract.js'
import { ROOM_LEASE_TTL_MS } from '../common/constants.js'
import { leaseCellKey, leaseClaimCellKey } from './cells.js'

/** The lease's cell, written again: it lapses `ROOM_LEASE_TTL_MS` from now. */
function leaseMutation(id: string): CellMutation {
  return { key: leaseCellKey(id), bytes: new Uint8Array(), lapsesInMs: ROOM_LEASE_TTL_MS }
}

/** One per replica. Its id changes once its cell is lost: claimed, or removed after a claim. */
class RoomLease {
  private _id = crypto.randomUUID()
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
    this._id = crypto.randomUUID()
    this._created = false
  }
}

/** A lease as a write hosting something under it saw it: its id, and
 *  whether a write created its cell. */
type LeaseState = { id: string; created: boolean }

/** What a write hosting something under `lease` adds, given its plan's read of the
 *  lease's cell: nothing while the cell is live, the lease written again while it lapsed
 *  unclaimed or wasn't created yet, `null` once the lease is lost: a claim took its
 *  cell. A lease not known as created may still have been, by a write whose reply was
 *  lost, so its claim is read with its cell. */
function leaseHosting({ id, created }: LeaseState, tx: OperationTx): CellMutation[] | null {
  const key = leaseCellKey(id)
  const claimed = !created && tx.cell(leaseClaimCellKey(id)) !== undefined
  if (tx.cell(key) === undefined) {
    if (created || claimed) return null
    return [leaseMutation(id)]
  }
  if (tx.lapsed(key)) return [leaseMutation(id)]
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
    if (value === 'lease-lost') {
      lease.lost(id)
      continue
    }
    if (value !== 'identity-taken') lease.hosted(id)
    return { value, counters }
  }
}
