export { Demands }

import { BYTES_AXIS } from './credit.js'
import type { PathEstimate } from './PathEstimate.js'

type DemandsOptions = {
  path: PathEstimate
  send: (frame: Uint8Array<ArrayBuffer>) => void
  touchTaskEnd: () => void
  /** Whether channel `ix`'s frames still wait on the wire's carrier, which runs the task end again as it hands them. */
  dataWaits: (ix: number) => boolean
}

/** Combine each channel's exhausted axes in one request per flush. */
class Demands {
  private readonly path: PathEstimate
  private readonly send: (frame: Uint8Array<ArrayBuffer>) => void
  private readonly touchTaskEnd: () => void
  private readonly dataWaits: (ix: number) => boolean
  /** Each channel whose credit ran out, with what reads the axes it ran out on. */
  private readonly starved = new Map<number, () => number>()

  constructor({ path, send, touchTaskEnd, dataWaits }: DemandsOptions) {
    this.path = path
    this.send = send
    this.touchTaskEnd = touchTaskEnd
    this.dataWaits = dataWaits
  }

  add(ix: number, starved: () => number): void {
    this.starved.set(ix, starved)
    this.touchTaskEnd()
  }

  endTask(): void {
    if (this.starved.size === 0) return
    const rows: { ix: number; axes: number }[] = []
    for (const [ix, starved] of this.starved) {
      const axes = starved()
      // A demand for bytes waits behind the channel's frames: its peer reads them first, so it lacks a grant only where
      // one never reached this side, and grants on what it consumes meanwhile.
      if (axes === BYTES_AXIS && this.dataWaits(ix)) continue
      this.starved.delete(ix)
      if (axes !== 0) rows.push({ ix, axes })
    }
    if (rows.length > 0) this.send(this.path.mark(performance.now(), { roundUs: this.path.roundUs, rows }))
  }
}
