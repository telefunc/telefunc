export { Ingress }
export type { IngressOwner }

import { LOSSY_RTT_WINDOW_MS } from '../constants.js'
import {
  RECEIPT_RELEASE_BYTES,
  RECEIPT_ROW_BYTES,
  encode,
  receiptHeadBytes,
  type GrantRow,
  type ReceiptReq,
} from '../wire/frame.js'
import type { SentUrgency, Urgency } from './credit.js'

const SPREAD_SLACK_MS = 30

interface IngressOwner {
  sendReceipt(frame: Uint8Array<ArrayBuffer>, urgency: SentUrgency): void
  touchTaskEnd(): void
}

const URGENCY_RANK: Record<Urgency, number> = { acknowledgement: 0, 'flow-control': 1, 'urgent-flow-control': 2 }

/** A read at its arrival. Each read is its own object, which tells apart reads at the same time. */
type Read = { readonly at: number }

/** One direction of a wire as its receiver reads it: the bytes read, when its marks arrived, and the grants its
 *  channels owe the sender. Its RECEIPTs carry them, and the channels its side let go. */
class Ingress {
  private readonly owner: IngressOwner
  /** The bytes read that count (`countsFrontier`), and those the last receipt said. */
  private frontier = 0
  private reported = 0
  private read: Read = { at: 0 }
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

  /** A read at `at`, whose records share its time: a WebSocket message, a chunk of the event stream the page reads, or
   *  each record of an upload or a batch POST as the server dispatches it. */
  arrived(at: number): void {
    this.read = { at }
  }

  /** A record of `units` that counts was read. */
  counted(units: number): void {
    this.frontier += units
  }

  /** Report a growing delay after two spreads above the threshold or one above triple it. */
  marked({ mark, demand, sentMs }: ReceiptReq): void {
    if (this.latest !== null && this.latest.read !== this.read) this.prior = this.latest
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

  /** Returns null when no receipt is due, or none in `maxBytes` tells the sender anything new. Remaining grants and
   *  releases stay pending. */
  takeRider(maxBytes = Number.POSITIVE_INFINITY): Uint8Array<ArrayBuffer> | null {
    if (this.owed === null) return null
    const news = this.newsBytes()
    // With nothing new to tell, nothing is owed.
    if (news === null) this.owed = null
    if (news === null || this.headBytes() + news > maxBytes) return null
    return this.take(maxBytes)
  }

  /** The bytes of the least receipt owed that tells the sender something new. */
  get leastRiderBytes(): number {
    return this.headBytes() + (this.newsBytes() ?? 0)
  }

  /** The bytes past its head of the least receipt that tells the sender something new: none for a mark's timing or more
   *  read, else a row, else a release; null where it would tell nothing new. */
  private newsBytes(): number | null {
    if (this.latest !== null || this.frontier !== this.reported) return 0
    if (this.rows.size > 0) return RECEIPT_ROW_BYTES
    if (this.released.size > 0) return 2 * RECEIPT_RELEASE_BYTES
    return null
  }

  /** The bytes of the receipt owed ahead of its releases and rows: its header, flags and timing. */
  private headBytes(): number {
    const { latest, prior } = this
    return receiptHeadBytes(latest !== null, latest !== null && hasSpan(prior, latest))
  }

  /** The receipt owed, as it goes now, in at most `maxBytes`: with nothing owed, it says what was read. */
  take(maxBytes = Number.POSITIVE_INFINITY): Uint8Array<ArrayBuffer> {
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
        // The first release also takes the count ahead of them.
        const size = released.length === 0 ? 2 * RECEIPT_RELEASE_BYTES : RECEIPT_RELEASE_BYTES
        if (room < size) break
        released.push(ix)
        this.released.delete(ix)
        room -= size
      }
    }
    if (this.rows.size === 0 && this.released.size === 0) this.owed = null
    this.reported = this.frontier
    return encode.receipt({ frontier: this.frontier >>> 0, timing, released, rows })
  }
}

/** Whether a receipt naming `latest` spans back to `prior`, read apart from it. */
function hasSpan(
  prior: { mark: number; read: Read } | null,
  latest: { read: Read },
): prior is { mark: number; read: Read } {
  return prior !== null && prior.read !== latest.read
}

/** The µs between two marks' reads, as a receipt's span says it. */
function spanOf(prior: { mark: number; read: Read }, latest: { read: Read }): { mark: number; us: number } {
  return { mark: prior.mark, us: Math.min(0xffffffff, Math.round((latest.read.at - prior.read.at) * 1000)) }
}
