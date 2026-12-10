export { WireLink }

import { Demands } from '../../flowControl/Demands.js'
import { Ingress, type IngressOwner } from '../../flowControl/Ingress.js'
import type { PathEstimate } from '../../flowControl/PathEstimate.js'
import { TaskEnd } from '../../flowControl/TaskEnd.js'
import type { Urgency } from '../../flowControl/credit.js'

type WireLinkOptions = {
  path: PathEstimate
  /** Hands the wire a frame of its own, owed at `urgency`. */
  send: (frame: Uint8Array<ArrayBuffer>, urgency: Exclude<Urgency, 'acknowledgement'>) => void
  /** What its carrier sends as the task ends, behind the demands and the receipt the task raised. */
  endTask: () => void
}

/** A page's wire as its channels' credit sees it: the RECEIPTs that carry their grants, the RECEIPT_REQs that carry
 *  their demands, and the path the page's frames take. One per wire, with the wire's `TaskEnd`. */
class WireLink implements IngressOwner {
  readonly ingress = new Ingress(this)
  readonly path: PathEstimate
  readonly demands: Demands
  private readonly send: (frame: Uint8Array<ArrayBuffer>, urgency: Exclude<Urgency, 'acknowledgement'>) => void
  private readonly taskEnd: TaskEnd

  constructor({ path, send, endTask }: WireLinkOptions) {
    this.path = path
    this.send = send
    this.taskEnd = new TaskEnd([() => this.demands.endTask(), () => this.ingress.endTask(), endTask])
    this.demands = new Demands({
      path,
      send: (frame) => send(frame, 'urgent-flow-control'),
      touchTaskEnd: this.touchTaskEnd,
    })
  }

  /** What the wire's parts owe goes as this task ends. */
  readonly touchTaskEnd = (): void => this.taskEnd.touch()

  sendReceipt(frame: Uint8Array<ArrayBuffer>, urgency: Exclude<Urgency, 'acknowledgement'>): void {
    this.send(frame, urgency)
  }

  /** A prompt mark: the receipt the server owes, the channels it let go included, goes as its task ends. */
  askReceipt(): void {
    this.send(this.path.mark(performance.now()), 'flow-control')
  }
}
