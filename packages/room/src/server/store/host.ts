export { TAKE_HOST, RELEASE_HOST, takeHost, releaseHost, hostRecordIn, endHolder }

import type { OperationTx, RoomOperation } from '../../backend/contract.js'
import type { RoomStore } from '../../backend/RoomStore.js'
import type { HostHolder, HostRecord } from '../../shared/protocol.js'
import { fieldsOf, hostRecordOf } from '../../shared/readers.js'
import type { RoomIncarnationId, RoomMemberRecord } from '../common/protocol.js'
import { decodeRoomRecord, encodeRoomRecord } from '../lanes/lanes.js'
import { HOST_CELL_KEY, hostClaimCellKey, leaseCellKey, memberCellKey, memberLeaseCellKey } from './cells.js'
import { runOperation } from './operations.js'
import { isEndedLease, leaseHosting, runHosted, type LeaseState, type RoomLease } from './RoomLease.js'

// A room's host is a hidden member whose id is the incarnation's: it joins with its first
// run and stays until the room closes. Who runs it changes in one step with its claim, the
// cell each write of a run requires.

/** Who runs the host, as its cell tells; null before its first run. */
function hostRecordIn(raw: Uint8Array | undefined): HostRecord | null {
  if (raw === undefined) return null
  return hostRecordOf(fieldsOf(decodeRoomRecord(raw), "The host's record"))
}

type TakeHostArgs = {
  /** The host's member id, the incarnation's. */
  id: string
  /** The lease the run is to be under. */
  lease: LeaseState
  /** The run's own, never used before. */
  claim: string
  server: string | null
  /** The claim whose server was found gone: taken from it though its lease is live. */
  gone: string | null
  now: number
}

/** The host's record once it ran: held by `claim`, unless another run's server is there. */
const TAKE_HOST: RoomOperation<'takeHost', TakeHostArgs, HostRecord | 'lease-lost'> = {
  name: 'takeHost',
  plan(tx, { id, lease, claim, server, gone, now }) {
    const leaseWrites = leaseHosting(lease, tx)
    if (leaseWrites === null) return 'lease-lost'
    const record = hostRecordIn(tx.cell(HOST_CELL_KEY)) ?? { turn: 0, joinedAt: now, holder: null }
    const { turn, joinedAt, holder } = record
    if (holder !== null && holder.claim !== gone && holder.lease !== lease.id && isLive(tx, holder.lease)) {
      return record
    }
    for (const mutation of leaseWrites) tx.write(mutation)
    if (holder !== null) tx.write({ key: hostClaimCellKey(holder.claim), bytes: null })
    if (turn === 0) {
      const member: RoomMemberRecord = { joinedAt, metaSeq: 0, metaGen: 0, session: lease.id, hidden: true }
      tx.write({ key: memberCellKey(id), bytes: encodeRoomRecord(member) })
    }
    tx.write({ key: memberLeaseCellKey(id), bytes: new TextEncoder().encode(lease.id) })
    tx.write({ key: hostClaimCellKey(claim), bytes: new Uint8Array() })
    const taker: HostHolder = { claim, lease: lease.id }
    if (server !== null) taker.server = server
    return hostChanged(tx, { turn: turn + 1, joinedAt, holder: taker })
  },
}

function isLive(tx: OperationTx, lease: string): boolean {
  const key = leaseCellKey(lease)
  const raw = tx.cell(key)
  return raw !== undefined && !isEndedLease(raw) && !tx.lapsed(key)
}

function hostChanged(tx: OperationTx, record: HostRecord): HostRecord {
  tx.write({ key: HOST_CELL_KEY, bytes: encodeRoomRecord(record) })
  tx.commit(encodeRoomRecord({ __r: 'host', ...record }))
  return record
}

/** Ends the run that holds the host `id`: nobody runs it from here on. */
function endHolder(tx: OperationTx, id: string, record: HostRecord): HostRecord {
  const { turn, joinedAt, holder } = record
  if (holder === null) return record
  tx.write({ key: hostClaimCellKey(holder.claim), bytes: null })
  tx.write({ key: memberLeaseCellKey(id), bytes: null })
  return hostChanged(tx, { turn, joinedAt, holder: null })
}

/** The host's record once the run of `claim` holds it no longer. */
const RELEASE_HOST: RoomOperation<'releaseHost', { id: string; claim: string }, HostRecord | null> = {
  name: 'releaseHost',
  plan(tx, { id, claim }) {
    const record = hostRecordIn(tx.cell(HOST_CELL_KEY))
    if (record?.holder?.claim !== claim) return record
    return endHolder(tx, id, record)
  },
}

async function takeHost(
  store: RoomStore,
  room: RoomIncarnationId,
  lease: RoomLease,
  taker: Pick<TakeHostArgs, 'claim' | 'server' | 'gone'>,
): Promise<HostRecord> {
  const now = Date.now()
  const { value } = await runHosted(lease, (state) =>
    runOperation(store, room, TAKE_HOST, { ...taker, id: room.inc, lease: state, now }),
  )
  return value
}

async function releaseHost(store: RoomStore, room: RoomIncarnationId, claim: string): Promise<HostRecord | null> {
  const { value } = await runOperation(store, room, RELEASE_HOST, { id: room.inc, claim })
  return value
}
