export { WireLink }

import { Demands, Ingress, type IngressOwner, type PathEstimate } from '../../flowControl/PathEstimate.js'
import type { Urgency } from '../../flowControl/credit.js'

/** A page's wire as its channels' credit sees it: the RECEIPTs that carry their grants, the RECEIPT_REQs that carry
 *  their demands, and the path the page's frames take. One per wire. */
class WireLink implements IngressOwner {
  readonly ingress = new Ingress(this)
  readonly path: PathEstimate
  readonly demands: Demands
  private readonly send: (frame: Uint8Array<ArrayBuffer>, urgency: Urgency) => void

  /** `send`: hands the wire a frame of its own, or has it ride the next frame where `urgency` is an `acknowledgement`. */
  constructor(path: PathEstimate, send: (frame: Uint8Array<ArrayBuffer>, urgency: Urgency) => void) {
    this.path = path
    this.send = send
    this.demands = new Demands(path, (frame) => send(frame, 'urgent-flow-control'))
  }

  sendReceipt(frame: Uint8Array<ArrayBuffer>, urgency: Urgency): void {
    this.send(frame, urgency)
  }
}
