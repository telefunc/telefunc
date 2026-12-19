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

/** Combine each channel's exhausted axes in one request: as the task ends, or as a carrier that packs its own messages
 *  forms one (`take`). */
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

  /** Whether a channel's credit is still out. */
  get pending(): boolean {
    for (const row of this.starved.values()) if (row.starved() !== 0) return true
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
}

/** Whether channel `ix`'s demand for the `axes` it ran out on goes now: but for bytes alone while its frames wait. */
function goes(row: Row, axes: number, ix: number, waits: (ix: number) => boolean): boolean {
  return axes !== 0 && (axes !== BYTES_AXIS || !(row.queued() || waits(ix)))
}
