export { Demands }

import { BYTES_AXIS } from './credit.js'
import type { PathEstimate } from './PathEstimate.js'
import { receiptReqBytes } from '../wire/frame.js'

type DemandsOptions = {
  path: PathEstimate
  send: (frame: Uint8Array<ArrayBuffer>) => void
  touchTaskEnd: () => void
  /** Whether channel `ix`'s frames still wait on the wire's carrier, which runs the task end again as it hands them. */
  dataWaits: (ix: number) => boolean
}

/** A channel whose credit ran out: what reads the axes it ran out on, and whether its side still queues frames of it
 *  above the wire. */
type Row = { starved: () => number; queued: () => boolean }

const never = () => false

/** A wire's credit demands. A channel queues a frame, then charges it: the frame its credit runs out on raises a debt,
 *  a row that reads the axes it ran out on, and whether its side still queues frames of it (`queued`). An ask names the
 *  rows that go now in one RECEIPT_REQ, as the task ends or as a batch POST packs (`take`): a debt for bytes alone waits
 *  while its channel's frames do, queued or on the carrier (`waits`). An upgrade hands the debts to the new wire
 *  (`handOver`). */
class Demands {
  private readonly path: PathEstimate
  private readonly send: (frame: Uint8Array<ArrayBuffer>) => void
  private readonly touchTaskEnd: () => void
  private readonly dataWaits: (ix: number) => boolean
  /** Each channel whose credit ran out. */
  private readonly starved = new Map<number, Row>()

  constructor({ path, send, touchTaskEnd, dataWaits }: DemandsOptions) {
    this.path = path
    this.send = send
    this.touchTaskEnd = touchTaskEnd
    this.dataWaits = dataWaits
  }

  add(ix: number, starved: () => number, queued: () => boolean = never): void {
    this.starved.set(ix, { starved, queued })
    this.touchTaskEnd()
  }

  /** Channel `ix` lets go of its frames: it asks for nothing. */
  delete(ix: number): void {
    this.starved.delete(ix)
  }

  endTask(): void {
    const ask = this.take(this.dataWaits)
    if (ask !== null) this.send(ask)
  }

  /** Whether a channel's credit is still out, but for bytes alone while its frames are `stuck`. */
  pending(stuck: (ix: number) => boolean): boolean {
    for (const [ix, row] of this.starved) {
      const axes = row.starved()
      if (axes !== 0 && (axes !== BYTES_AXIS || !stuck(ix))) return true
    }
    return false
  }

  /** Whether a demand goes now (`take`). */
  ready(waits: (ix: number) => boolean): boolean {
    for (const [ix, row] of this.starved) if (goes(row, row.starved(), ix, waits)) return true
    return false
  }

  /** The RECEIPT_REQ that names each channel whose demand goes now, once; null where none goes, or where it takes more
   *  than `maxBytes`: they wait for the next. A demand for bytes alone waits while its channel's frames do, queued
   *  above the wire or on its carrier (`waits`): its peer reads them first, and grants on what it consumes meanwhile. */
  take(waits: (ix: number) => boolean, maxBytes = Number.POSITIVE_INFINITY): Uint8Array<ArrayBuffer> | null {
    const rows: { ix: number; axes: number }[] = []
    for (const [ix, row] of this.starved) {
      const axes = row.starved()
      // A grant came meanwhile: it asks for nothing.
      if (axes === 0) this.starved.delete(ix)
      else if (goes(row, axes, ix, waits)) rows.push({ ix, axes })
    }
    if (rows.length === 0 || receiptReqBytes(rows.length) > maxBytes) return null
    for (const { ix } of rows) this.starved.delete(ix)
    return this.path.mark(performance.now(), { roundUs: this.path.roundUs, rows })
  }

  /** An upgrade moves the uplink to `to`'s wire: each channel still out of credit asks there. */
  handOver(to: Demands): void {
    for (const [ix, row] of this.starved) if (row.starved() !== 0) to.add(ix, row.starved, row.queued)
    this.starved.clear()
  }
}

/** Whether channel `ix`'s demand for the `axes` it ran out on goes now: but for bytes alone while its frames wait. */
function goes(row: Row, axes: number, ix: number, waits: (ix: number) => boolean): boolean {
  return axes !== 0 && (axes !== BYTES_AXIS || !(row.queued() || waits(ix)))
}
