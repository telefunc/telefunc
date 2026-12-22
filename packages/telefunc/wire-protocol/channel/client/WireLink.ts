export { WireLink }

import { Demands } from '../../flowControl/Demands.js'
import { Ingress, type IngressOwner } from '../../flowControl/Ingress.js'
import type { PathEstimate } from '../../flowControl/PathEstimate.js'
import { TaskEnd } from '../../flowControl/TaskEnd.js'
import type { SentUrgency } from '../../flowControl/credit.js'

type WireLinkOptions = {
  path: PathEstimate
  /** Hands the wire a frame of its own, owed at `urgency`. */
  send: (frame: Uint8Array<ArrayBuffer>, urgency: SentUrgency) => void
  /** What its carrier sends as the task ends, behind the demands and the receipt the task
   *  raised. */
  endTask: () => void
  /** Whether channel `ix`'s frames still wait on the carrier (`Demands`). */
  dataWaits: (ix: number) => boolean
  /** Whether the carrier takes the demands as it forms each message (`Demands.take`), rather
   *  than as the task ends: a batch POST, which carries only part of what waits. */
  takesDemands: () => boolean
}

/** A page's wire as its channels' credit sees it: the RECEIPTs that carry their grants, the
 *  RECEIPT_REQs that carry their demands, and the path the page's frames take. One per wire,
 *  with the wire's `TaskEnd`. */
class WireLink implements IngressOwner {
  readonly ingress = new Ingress(this)
  readonly path: PathEstimate
  readonly demands: Demands
  readonly sendReceipt: (frame: Uint8Array<ArrayBuffer>, urgency: SentUrgency) => void
  /** What the wire's parts owe goes as this task ends. */
  readonly touchTaskEnd: () => void

  constructor({ path, send, endTask, dataWaits, takesDemands }: WireLinkOptions) {
    this.path = path
    this.sendReceipt = send
    const taskEnd = new TaskEnd({
      demands: () => {
        if (!takesDemands()) this.demands.endTask()
      },
      receipt: () => this.ingress.endTask(),
      carrier: endTask,
    })
    this.touchTaskEnd = taskEnd.touch
    this.demands = new Demands({
      path,
      send: (frame) => send(frame, 'urgent-flow-control'),
      touchTaskEnd: this.touchTaskEnd,
      dataWaits,
    })
  }

  /** A prompt mark: the receipt the server owes, the channels it let go included, goes as its
   *  task ends. */
  askReceipt(): void {
    this.sendReceipt(this.path.mark(performance.now()), 'flow-control')
  }
}
