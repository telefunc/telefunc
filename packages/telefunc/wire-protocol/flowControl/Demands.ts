export { Demands }

import type { PathEstimate } from './PathEstimate.js'

type DemandsOptions = {
  path: PathEstimate
  send: (frame: Uint8Array<ArrayBuffer>) => void
  touchTaskEnd: () => void
}

/** Combine each channel's exhausted axes in one request per flush. */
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

  add(ix: number, axes: number): void {
    this.axes.set(ix, (this.axes.get(ix) ?? 0) | axes)
    this.touchTaskEnd()
  }

  endTask(): void {
    if (this.axes.size === 0) return
    const rows = [...this.axes].map(([ix, axes]) => ({ ix, axes }))
    this.axes.clear()
    this.send(this.path.mark(performance.now(), { roundUs: this.path.roundUs, rows }))
  }
}
