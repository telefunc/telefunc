export { Demands }

import { encode } from '../wire/frame.js'
import type { PathEstimate } from './PathEstimate.js'

type DemandsOptions = {
  path: PathEstimate
  send: (frame: Uint8Array<ArrayBuffer>) => void
  /** Has `endTask` run as this task ends: the wire's `TaskEnd`. */
  touchTaskEnd: () => void
}

/** The channels whose credit ran out on a wire, and on which axes: one RECEIPT_REQ says so for all of them as this
 *  task ends, with the path's round, which tells their receivers how fast a window of theirs was read. */
class Demands {
  private readonly path: PathEstimate
  private readonly send: (frame: Uint8Array<ArrayBuffer>) => void
  private readonly touchTaskEnd: () => void
  private readonly axes = new Map<number, number>()

  constructor({ path, send, touchTaskEnd }: DemandsOptions) {
    this.path = path
    this.send = send
    this.touchTaskEnd = touchTaskEnd
  }

  /** Channel `ix`'s credit ran out on `axes`. */
  add(ix: number, axes: number): void {
    this.axes.set(ix, (this.axes.get(ix) ?? 0) | axes)
    this.touchTaskEnd()
  }

  /** As the task ends, the channels whose credit ran out in it are named. */
  endTask(): void {
    if (this.axes.size === 0) return
    const rows = [...this.axes].map(([ix, axes]) => ({ ix, axes }))
    this.axes.clear()
    this.send(this.path.mark(performance.now(), { roundUs: this.path.roundUs, rows }))
  }
}
