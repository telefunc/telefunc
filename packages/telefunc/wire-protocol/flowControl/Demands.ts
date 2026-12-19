export { Demands }
export type { Ask }

import { BYTES_AXIS } from './credit.js'
import type { PathEstimate } from './PathEstimate.js'
import { receiptReqBytes } from '../wire/frame.js'
import { SEQ_OFFSET, readU32 } from '../wire/header.js'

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

/** A RECEIPT_REQ naming channels whose credit ran out, and their rows, which a POST the server never read gives back
 *  (`putBack`). */
type Ask = { frame: Uint8Array<ArrayBuffer>; rows: Map<number, Row> }

const never = () => false

/** A wire's credit demands. A channel queues a frame, then charges it: the frame its credit runs out on raises a debt,
 *  a row that reads the axes it ran out on, and whether its side still queues frames of it (`queued`). An ask names the
 *  rows that go now in one RECEIPT_REQ, as the task ends or as a batch POST packs (`take`): a debt for bytes alone waits
 *  while its channel's frames do, queued or on the carrier (`waits`). A POST the server never read gives its ask back
 *  (`putBack`); an upgrade hands the debts to the new wire (`handOver`). */
class Demands {
  private readonly path: PathEstimate
  private readonly send: (frame: Uint8Array<ArrayBuffer>) => void
  private readonly touchTaskEnd: () => void
  private readonly dataWaits: (ix: number) => boolean
  /** Each channel whose credit ran out. */
  private readonly starved = new Map<number, Row>()
  /** Where an upgrade moved the uplink (`handOver`): the rows a POST still out gives back go there. */
  private successor: Demands | null = null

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
    if (ask !== null) this.send(ask.frame)
  }

  /** Whether a channel's credit is still out, but for bytes alone while its frames are `stuck`. */
  pending(stuck: (ix: number) => boolean = never): boolean {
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
  take(waits: (ix: number) => boolean, maxBytes = Number.POSITIVE_INFINITY): Ask | null {
    const named: { ix: number; axes: number }[] = []
    const rows = new Map<number, Row>()
    for (const [ix, row] of this.starved) {
      const axes = row.starved()
      // A grant came meanwhile: it asks for nothing.
      if (axes === 0) this.starved.delete(ix)
      else if (goes(row, axes, ix, waits)) {
        named.push({ ix, axes })
        rows.set(ix, row)
      }
    }
    if (named.length === 0 || receiptReqBytes(named.length) > maxBytes) return null
    for (const ix of rows.keys()) this.starved.delete(ix)
    return { frame: this.path.mark(performance.now(), { roundUs: this.path.roundUs, rows: named }), rows }
  }

  /** The POST that carried `ask` wasn't read: its mark goes unanswered, and each of its channels still out of credit
   *  asks again, on the wire the uplink moved to if it did, unless it asked anew there. */
  putBack({ frame, rows }: Ask): void {
    this.path.forget(readU32(frame, SEQ_OFFSET))
    const to = this.successor ?? this
    to.keep(rows)
  }

  /** An upgrade moves the uplink to `to`'s wire: each channel still out of credit asks there, and so does each that a
   *  POST still out gives back. */
  handOver(to: Demands): void {
    to.keep(this.starved)
    this.starved.clear()
    this.successor = to
  }

  /** Each of `rows` still out of credit asks here, unless its channel asked anew. */
  private keep(rows: ReadonlyMap<number, Row>): void {
    for (const [ix, row] of rows)
      if (row.starved() !== 0 && !this.starved.has(ix)) this.add(ix, row.starved, row.queued)
  }
}

/** Whether channel `ix`'s demand for the `axes` it ran out on goes now: but for bytes alone while its frames wait. */
function goes(row: Row, axes: number, ix: number, waits: (ix: number) => boolean): boolean {
  return axes !== 0 && (axes !== BYTES_AXIS || !(row.queued() || waits(ix)))
}
