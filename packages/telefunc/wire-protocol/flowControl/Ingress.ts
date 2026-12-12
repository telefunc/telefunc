export { Ingress }
export type { IngressOwner }

import { LOSSY_RTT_WINDOW_MS } from '../constants.js'
import {
  RECEIPT_ROW_BYTES,
  RECEIPT_SPAN_BYTES,
  RECEIPT_TIMING_BYTES,
  encode,
  type GrantRow,
  type ReceiptReq,
} from '../wire/frame.js'
import { HEADER } from '../wire/header.js'
import type { SentUrgency, Urgency } from './credit.js'

/** A riding mark that arrived this much later after the one before than it was sent, or an eighth of the time between
 *  their sends if more, spread out behind a queue. */
const SPREAD_SLACK_MS = 30

/** Sends the RECEIPTs of a wire's ingress, and reads its channels' grants. */
interface IngressOwner {
  /** Sends `frame` now, owed at `urgency`: a receipt that only rides goes as a message's rider (`takeRider`). */
  sendReceipt(frame: Uint8Array<ArrayBuffer>, urgency: SentUrgency): void
  /** Has the ingress's `endTask` run as this task ends: the wire's `TaskEnd`. */
  touchTaskEnd(): void
}

const URGENCY_RANK: Record<Urgency, number> = { acknowledgement: 0, 'flow-control': 1, 'urgent-flow-control': 2 }

/** A read at its arrival: which one, and when. */
type Read = { n: number; at: number }

/** One direction of a wire as its receiver reads it: the bytes read, when its marks arrived, and the grants its
 *  channels owe the sender. Its RECEIPTs carry all three. */
class Ingress {
  private readonly owner: IngressOwner
  /** The bytes read that count (`countsFrontier`). */
  private frontier = 0
  private read: Read = { n: 0, at: 0 }
  /** The newest mark that arrived since the last receipt, and an earlier one read apart from it. */
  private latest: { mark: number; read: Read } | null = null
  private prior: { mark: number; read: Read } | null = null
  /** The newest riding mark: the sender's ms as it went, when it was read, and how far it spread out past the one before,
   *  in slacks. */
  private riding: { sentMs: number; at: number; spread: number } | null = null
  /** The channels whose grant the next receipt carries, by ix. */
  private readonly rows = new Map<number, () => GrantRow>()
  /** The channels this side let go since the last receipt, which the next one names. */
  private readonly released = new Set<number>()
  /** The most urgent receipt owed, null for none. */
  private owed: Urgency | null = null

  constructor(owner: IngressOwner) {
    this.owner = owner
  }

  /** A physical read at `at`: a WebSocket message, or a chunk of an event stream or a POST; its records share its time. */
  arrived(at: number): void {
    this.read = { n: this.read.n + 1, at }
  }

  /** A record of `units` that counts was read. */
  counted(units: number): void {
    this.frontier += units
  }

  /** A RECEIPT_REQ was read: a receipt goes as this task ends, urgent where its sender waits on it (`demand`). One that
   *  rides goes with whatever this side sends next, but as an alarm: where riding marks arrived later after each other
   *  than they were sent, past the slack twice in a row or three times it once, a queue is forming that their sender
   *  can't see. */
  marked({ mark, demand, sentMs }: ReceiptReq): void {
    if (this.latest !== null && this.latest.read.n !== this.read.n) this.prior = this.latest
    this.latest = { mark, read: this.read }
    if (sentMs === null) return this.owe(demand === null ? 'flow-control' : 'urgent-flow-control')
    const last = this.riding
    const { at } = this.read
    const sentIn = last === null ? 0 : (sentMs - last.sentMs) | 0
    // A pair out of order, or across an idle, times nothing.
    const timed = last !== null && sentIn > 0 && sentIn <= LOSSY_RTT_WINDOW_MS
    const spread = timed ? (at - last.at - sentIn) / Math.max(SPREAD_SLACK_MS, sentIn / 8) : 0
    this.riding = { sentMs, at, spread }
    const alarms = spread > 3 || (spread > 1 && last !== null && last.spread > 1)
    this.owe(alarms ? 'flow-control' : 'acknowledgement')
  }

  /** Channel `ix` owes the sender its grant, which `row` reads as the receipt goes. */
  grant(ix: number, row: () => GrantRow, urgency: Urgency): void {
    this.rows.set(ix, row)
    this.owe(urgency)
  }

  /** The channel `ix` left the wire: it owes nothing on it. */
  forget(ix: number): void {
    this.rows.delete(ix)
  }

  /** This side let go of channel `ix`: it owes no grant on it, and the next receipt says so, riding. */
  release(ix: number): void {
    this.rows.delete(ix)
    this.released.add(ix)
    this.owe('acknowledgement')
  }

  /** What is owed goes in one receipt, as urgent as the most urgent of it: as this task ends, or where it only rides,
   *  in the next message this side forms. */
  private owe(urgency: Urgency): void {
    if (this.owed !== null && URGENCY_RANK[urgency] <= URGENCY_RANK[this.owed]) return
    this.owed = urgency
    if (urgency !== 'acknowledgement') this.owner.touchTaskEnd()
  }

  /** A receipt is owed: none went since, or a `takeRider` had too few bytes for all of it. */
  get owes(): boolean {
    return this.owed !== null
  }

  /** As the task ends, a receipt owed past riding goes. */
  endTask(): void {
    const urgency = this.owed
    // A message formed meanwhile took what was owed as its rider.
    if (urgency === null || urgency === 'acknowledgement') return
    this.owner.sendReceipt(this.take(), urgency)
  }

  /** Takes the receipt owed, built as a message forms so that it rides it, or null where nothing is owed. Within
   *  `maxBytes`, it carries the grants and releases that fit and owes the rest, or is null where none of it fits. */
  takeRider(maxBytes = Number.POSITIVE_INFINITY): Uint8Array<ArrayBuffer> | null {
    if (this.owed === null || this.headBytes() > maxBytes) return null
    return this.take(maxBytes)
  }

  /** The bytes of the receipt owed ahead of its releases and rows: its header, flags and timing. */
  private headBytes(): number {
    const { latest, prior } = this
    if (latest === null) return HEADER + 1
    return HEADER + 1 + RECEIPT_TIMING_BYTES + (hasSpan(prior, latest) ? RECEIPT_SPAN_BYTES : 0)
  }

  /** The receipt owed, as it goes now, in at most `maxBytes`. */
  private take(maxBytes = Number.POSITIVE_INFINITY): Uint8Array<ArrayBuffer> {
    const now = performance.now()
    let room = maxBytes - this.headBytes()
    const { latest, prior } = this
    const timing =
      latest === null
        ? null
        : {
            mark: latest.mark,
            arrivedMs: Math.floor(latest.read.at) >>> 0,
            writtenMs: Math.floor(now) >>> 0,
            span: hasSpan(prior, latest) ? spanOf(prior, latest) : null,
          }
    if (latest !== null) this.prior = latest
    this.latest = null
    // Rows before releases, as the server applies them, so releases wait for a receipt that carries the last row.
    const rows: GrantRow[] = []
    for (const [ix, row] of this.rows) {
      if (room < RECEIPT_ROW_BYTES) break
      rows.push(row())
      this.rows.delete(ix)
      room -= RECEIPT_ROW_BYTES
    }
    const released: number[] = []
    if (this.rows.size === 0) {
      for (const ix of this.released) {
        // The first release also takes the u16 count ahead of them.
        const size = released.length === 0 ? 4 : 2
        if (room < size) break
        released.push(ix)
        this.released.delete(ix)
        room -= size
      }
    }
    if (this.rows.size === 0 && this.released.size === 0) this.owed = null
    return encode.receipt({ frontier: this.frontier >>> 0, timing, released, rows })
  }
}

/** Whether a receipt naming `latest` spans back to `prior`, read apart from it. */
function hasSpan(
  prior: { mark: number; read: Read } | null,
  latest: { read: Read },
): prior is { mark: number; read: Read } {
  return prior !== null && prior.read.n !== latest.read.n
}

/** The µs between two marks' reads, as a receipt's span says it. */
function spanOf(prior: { mark: number; read: Read }, latest: { read: Read }): { mark: number; us: number } {
  return { mark: prior.mark, us: Math.min(0xffffffff, Math.round((latest.read.at - prior.read.at) * 1000)) }
}
