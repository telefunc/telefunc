export { BYTES_AXIS, MESSAGES_AXIS, creditWindowOf }
export type { CreditOwner, SentUrgency, Urgency }

import { CREDIT_WINDOW_MAX_BYTES } from '../constants.js'

/** A demand's axes: the sender's bytes, and its messages. */
const BYTES_AXIS = 1
const MESSAGES_AXIS = 2

/** How soon a grant goes: `urgent-flow-control` at once, for a sender that waits; `flow-control` as the carrier sends
 *  feedback; an `acknowledgement` rides the next frame this side sends, at the latest the next heartbeat. Also its page
 *  frame kind. */
type Urgency = 'urgent-flow-control' | 'acknowledgement' | 'flow-control'
/** The urgency of a receipt that goes in a message of its own: an `acknowledgement` only rides. */
type SentUrgency = Exclude<Urgency, 'acknowledgement'>

/** What a channel's credits act through. */
interface CreditOwner {
  /** The channel owes its peer its grant row (`ReceiveCredit.limits`), which acknowledges what arrived. */
  grant(urgency: Urgency): void
  /** Its credit ran out: its next RECEIPT_REQ names the axes `starved` reads as it goes, none where a grant came
   *  meanwhile. */
  demand(starved: () => number): void
  /** On a server: whether it holds enough that this side grants no more credit. */
  holdsEnough?(): boolean
  /** In ms, how long a grant that rides waits for the next frame this side sends: up to the wire's next heartbeat
   *  (including the round trip on the server, where the page drives PINGs). */
  rideMs(): number
  /** In ms, the heartbeat's hold on SSE batch POSTs, which the byte window covers so that its grants ride them; 0 on
   *  other carriers, where a grant the sender would run out of bytes before goes as flow control. */
  batchHoldMs?(): number
}

/** The largest credit window, each way, of a server whose channels hold `maxMemory` together and `maxChannelMemory`
 *  each: what a small host or channel holds is small. */
function creditWindowOf(maxMemory: number, maxChannelMemory: number): number {
  return Math.min(CREDIT_WINDOW_MAX_BYTES, Math.min(maxMemory, maxChannelMemory) / 2)
}
