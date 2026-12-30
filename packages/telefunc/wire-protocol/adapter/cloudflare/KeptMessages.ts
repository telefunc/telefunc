export { KeptMessages, FIRST_PLACE, isUpTo, payloadBytes }
export type { MissedMessage, MissedMessages, Place }

import { getBroadcastConfig } from '../../../node/server/serverConfig.js'
import { Fifo } from '../../../utils/Fifo.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { utf8ByteLength } from '../../../utils/utf8ByteLength.js'
import type { BroadcastPayload } from '../../backend/driver.js'
import type { OrderingInfo } from '../../backend/driverOrdering.js'
import type { MessageId } from '../../backend/HeardSenders.js'

/** Where a message came among those of one run of its object. */
type Place = { run: string; at: number }

/** Before every message of every run. */
const FIRST_PLACE: Place = { run: '', at: 0 }

/** Whether `place` is one of `last`'s run, and not after it. */
function isUpTo(place: Place, last: Place | null): boolean {
  return last?.run === place.run && place.at <= last.at
}

type Message = { payload: BroadcastPayload; info: OrderingInfo; id?: MessageId }
type KeptMessage = Message & { at: number; bytes: number }
type Lane = {
  /** The scopes its messages reach. */
  scopes: readonly string[]
  messages: Fifo<KeptMessage>
  bytes: number
  /** Its last message that was dropped, 0 where none was. */
  droppedAt: number
}

type MissedMessage = Message & { scopes: readonly string[]; place: Place }
type MissedMessages = {
  /** The scopes on which a message that was missed is gone. */
  gapped: string[]
  /** Oldest first. */
  messages: MissedMessage[]
  /** What was missed up to here is told, and `more` came after it. */
  place: Place
  more: boolean
}

/** What the messages of all lanes take at most: an object has 128 MB. */
const OBJECT_KEPT_MAX_BYTES = 32 * 1024 * 1024
/** What a message takes beside its payload, about. */
const MESSAGE_BYTES = 200
/** The size past which the rest of an answer comes in the next: Workers RPC takes 32 MiB. */
const PART_BYTES = 4 * 1024 * 1024

/** The last messages of a Durable Object, in its memory, for the servers whose connection is
 *  gone meanwhile. An object that starts again has all since its start. */
class KeptMessages {
  private readonly run = crypto.randomUUID()
  private readonly lanes = new Map<string, Lane>()
  private bytes = 0
  private at = 0
  private sweptAt = Date.now()
  /** The last message as of the last sweep. */
  private sweptPlace = 0

  /** The place of the last message. */
  get place(): Place {
    return this.placeOf(this.at)
  }

  /** Keeps a message of `lane`, which reaches `scopes`, as far as `config.broadcast` allows.
   *  Its payload isn't copied. */
  keep(lane: string, { scopes, payload, info, id }: Omit<MissedMessage, 'place'>): Place {
    const { reconnectTimeout, maxMemory, maxKeyMemory } = getBroadcastConfig()
    this.sweep(reconnectTimeout)
    this.at++
    const kept = getOrCreate(this.lanes, lane, () => {
      return { scopes, messages: new Fifo<KeptMessage>(), bytes: 0, droppedAt: 0 }
    })
    const bytes = MESSAGE_BYTES + payloadBytes(payload)
    if (bytes > maxKeyMemory || this.bytes + bytes > Math.min(maxMemory, OBJECT_KEPT_MAX_BYTES)) {
      kept.droppedAt = this.at
      return this.place
    }
    kept.messages.push({ payload, info, id, at: this.at, bytes })
    this.count(kept, bytes)
    while (kept.bytes > maxKeyMemory) this.dropOldest(kept)
    return this.place
  }

  /** Forgets a message whose sender is told that it was lost. */
  forget(lane: string, { at }: Place): void {
    const kept = this.lanes.get(lane)
    if (kept === undefined) return
    kept.messages.remove((message) => {
      if (message.at !== at) return false
      this.count(kept, -message.bytes)
      return true
    })
  }

  /** What each scope of `after` had after its place there. `goneBefore`: some of an earlier run is gone. */
  missed(after: ReadonlyMap<string, Place>, goneBefore: boolean): MissedMessages {
    const gapped = new Set<string>()
    for (const [scope, place] of after) if (goneBefore && place.run !== this.run) gapped.add(scope)
    const messages: (MissedMessage & { bytes: number })[] = []
    for (const lane of this.lanes.values()) {
      let from = Infinity
      for (const scope of lane.scopes) {
        const place = after.get(scope)
        if (place === undefined) continue
        const at = this.atOf(place)
        if (lane.droppedAt > at) gapped.add(scope)
        from = Math.min(from, at)
      }
      if (from === Infinity) continue
      for (const entry of lane.messages) {
        if (entry.at <= from) continue
        const { payload, info, id, bytes, at } = entry
        messages.push({ payload, info, id, bytes, scopes: lane.scopes, place: this.placeOf(at) })
      }
    }
    messages.sort((a, b) => a.place.at - b.place.at)
    return { gapped: [...gapped], ...this.firstPart(messages) }
  }

  private firstPart(messages: (MissedMessage & { bytes: number })[]): Omit<MissedMessages, 'gapped'> {
    let bytes = 0
    const end = messages.findIndex((message) => {
      bytes += message.bytes
      return bytes >= PART_BYTES
    })
    const last = messages[end]
    if (last === undefined || end === messages.length - 1) return { messages, place: this.place, more: false }
    return { messages: messages.slice(0, end + 1), place: last.place, more: true }
  }

  /** An earlier run's messages say nothing about this one's. */
  private atOf({ run, at }: Place): number {
    if (run !== this.run) return 0
    return at
  }

  private placeOf(at: number): Place {
    return { run: this.run, at }
  }

  /** Every `reconnectTimeout`, drops what is as old, so a message stays twice as long at most.
   *  That one was dropped is known for as long again. */
  private sweep(reconnectTimeout: number): void {
    const now = Date.now()
    if (now - this.sweptAt < reconnectTimeout) return
    for (const [name, lane] of this.lanes) {
      if (lane.messages.length === 0 && lane.droppedAt <= this.sweptPlace) this.lanes.delete(name)
      for (let oldest = lane.messages.peek(); oldest !== undefined; oldest = lane.messages.peek()) {
        if (oldest.info.timestamp > now - reconnectTimeout) break
        this.dropOldest(lane)
      }
    }
    this.sweptAt = now
    this.sweptPlace = this.at
  }

  private dropOldest(lane: Lane): void {
    const oldest = lane.messages.shift()
    if (oldest === undefined) return
    lane.droppedAt = Math.max(lane.droppedAt, oldest.at)
    this.count(lane, -oldest.bytes)
  }

  private count(lane: Lane, bytes: number): void {
    lane.bytes += bytes
    this.bytes += bytes
  }
}

function payloadBytes(payload: BroadcastPayload): number {
  if (typeof payload === 'string') return utf8ByteLength(payload)
  return payload.byteLength
}
