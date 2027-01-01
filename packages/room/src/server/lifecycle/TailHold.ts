export { TailHold }
export type { TailEntry, TailHoldOwner }

import { Fifo, heldFrameBytes, MemoryAccount, unrefTimer, utf8ByteLength } from 'telefunc/__internal'
import { assert } from '../../utils/assert.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import { ROOM_TAIL_ATTACH_TIMEOUT_MS } from '../common/constants.js'
import { reportDeliveryLost } from '../common/config.js'
import type { OrderingInfo } from 'telefunc/__internal'
assertIsNotBrowser()

type TailEntry = { serialized: string; ord: OrderingInfo; from: string }
type HeldEntry = { entry: TailEntry; bytes: number }

/** The room or stub whose tail it holds. */
interface TailHoldOwner {
  /** The room's id, which a report of what the tail dropped names. */
  readonly roomId: string
  /** The lease expired before the holder subscribed. */
  tailExpired(): void
}

type TailHoldOptions = {
  owner: TailHoldOwner
  seed?: TailEntry[]
}

/** The recent text, held within `config.channel.maxMemory` until its holder subscribes,
 *  or until its lease expires. It drops its oldest to make room; what it drops is
 *  reported, once per hold, as a delivery Room lost. */
class TailHold {
  private readonly owner: TailHoldOwner
  private readonly account = new MemoryAccount({ shed: (toBytes) => this.shed(toBytes) })
  private entries = new Fifo<HeldEntry>()
  private dropReported = false
  private lease?: ReturnType<typeof setTimeout>

  constructor({ owner, seed = [] }: TailHoldOptions) {
    this.owner = owner
    for (const entry of seed) this.push(entry)
  }

  startLease(): void {
    this.lease = unrefTimer(
      setTimeout(() => {
        const held = this.entries.length
        if (held > 0) {
          let dropped: string
          if (held === 1) dropped = 'the message'
          else dropped = `the ${held} messages`
          this.reportDrop(
            `its tail dropped ${dropped} it held, as no page subscribed ` +
              `within ${ROOM_TAIL_ATTACH_TIMEOUT_MS / 1000} s`,
          )
        }
        this.end()
        this.owner.tailExpired()
      }, ROOM_TAIL_ATTACH_TIMEOUT_MS),
    )
  }

  push(entry: TailEntry): void {
    const bytes = heldFrameBytes(utf8ByteLength(entry.serialized))
    while (!this.account.tryHold(bytes)) {
      if (this.entries.length === 0) {
        this.reportDrop('its tail dropped a message that does not fit within the channel memory budget')
        return
      }
      this.dropOldest()
    }
    this.entries.push({ entry, bytes })
  }

  /** Frees its oldest messages when the server's channels need the memory. */
  private shed(toBytes: number): void {
    while (this.account.heldBytes > toBytes && this.entries.length > 0) this.dropOldest()
  }

  private dropOldest(): void {
    const oldest = this.entries.shift()
    assert(oldest)
    this.account.letGo(oldest.bytes)
    this.reportDrop('its tail dropped its oldest message to stay within the channel memory budget')
  }

  private reportDrop(reason: string): void {
    if (this.dropReported) return
    this.dropReported = true
    reportDeliveryLost(this.owner.roomId, reason)
  }

  /** Ends the lease and hands over the held entries, oldest first. */
  take(): TailEntry[] {
    const held: TailEntry[] = []
    for (const { entry } of this.entries) held.push(entry)
    this.end()
    return held
  }

  end(): void {
    clearTimeout(this.lease)
    this.account.release()
    this.entries = new Fifo()
  }
}
