export { OtherServers }

import { Broadcast } from 'telefunc'
import { markHandled } from 'telefunc/__internal'
import type * as Y from 'yjs'
import * as decoding from 'lib0/decoding'
import * as encoding from 'lib0/encoding'
import { readMessage, stateVectorMessage } from './syncMessages.js'

const EVERY_SERVER = 0
/** In the place of the server a message is from, whose IDs start at 1: `Doc.close()` was called. */
const CLOSED = 0
const LEFT = new Uint8Array()

/** The other servers that have a doc open, over a broadcast. A server alone with its doc publishes no edits. An edit of
 *  another server is applied to the doc with `Broadcast` as its origin, and with this class as its origin where this
 *  server had missed it and asked for it.
 *
 *  Only an edit and the subscription's opening make a server ask the others: a failed publish never causes another. */
class OtherServers {
  private readonly id = 1 + Math.floor(Math.random() * 0xffffffff)
  private readonly known = new Set<number>()
  /** Whether a publish failed since this server last asked, so the others may lack some of its edits. */
  private behind = false
  private readonly key: string
  private readonly unsubscribe: () => void
  private readonly onUnreachable: () => void
  private readonly onClosed: () => void

  constructor(
    private readonly doc: Y.Doc,
    { onUnreachable, onClosed }: { onUnreachable: () => void; onClosed: () => void },
  ) {
    this.onUnreachable = onUnreachable
    this.onClosed = onClosed
    this.key = keyOf(doc.guid)
    const unsubscribe = Broadcast.subscribeBinary(this.key, (message) => this.receive(message), {
      onOpen: () => this.askEveryone(),
    })
    this.unsubscribe = unsubscribe
    unsubscribe.opened.catch(onUnreachable)
  }

  /** Tells every server that has the doc open that it was closed. */
  static async tellClosed(id: string): Promise<void> {
    await Broadcast.publishBinary(keyOf(id), Uint8Array.of(CLOSED))
  }

  publish(edits: Uint8Array): void {
    if (this.known.size > 0) void this.send(EVERY_SERVER, edits)
    if (this.behind) this.askEveryone()
  }

  leave(): void {
    // Where it fails, the others only keep publishing their edits for this server
    if (this.known.size > 0) void markHandled(this.publishFrame(EVERY_SERVER, LEFT))
    this.unsubscribe()
  }

  private receive(message: Uint8Array): void {
    const decoder = decoding.createDecoder(message)
    const from = decoding.readVarUint(decoder)
    if (from === CLOSED) {
      this.onClosed()
      return
    }
    const to = decoding.readVarUint(decoder)
    if (from === this.id || (to !== EVERY_SERVER && to !== this.id)) return
    if (!decoding.hasContent(decoder)) {
      this.known.delete(from)
      return
    }
    this.known.add(from)
    let origin: unknown = Broadcast
    if (to === this.id) origin = OtherServers
    const answer = readMessage(this.doc, decoder, { origin })
    if (answer) {
      void this.send(from, answer)
      // A server that asks everyone may hold edits this one lacks
      if (to === EVERY_SERVER) void this.send(from, stateVectorMessage(this.doc))
    } else if (to === EVERY_SERVER && this.behind) {
      // An edit made on another server
      this.askEveryone()
    }
  }

  /** Asks everyone for what this server lacks, and they ask back for what they lack. */
  private askEveryone(): void {
    // Before the others' answers, which can arrive before the publish resolves
    this.behind = false
    void this.send(EVERY_SERVER, stateVectorMessage(this.doc))
  }

  /** Where it fails, nothing is sent again until the next edit, here or on another server, or the subscription's next
   *  opening. */
  private async send(to: number, message: Uint8Array): Promise<void> {
    try {
      await this.publishFrame(to, message)
    } catch {
      // Servers that have never heard from this one publish no edits for it, so none would make it ask again
      if (this.known.size === 0) this.onUnreachable()
      else this.behind = true
    }
  }

  private async publishFrame(to: number, message: Uint8Array): Promise<void> {
    const framed = encoding.encode((encoder) => {
      encoding.writeVarUint(encoder, this.id)
      encoding.writeVarUint(encoder, to)
      encoding.writeUint8Array(encoder, message)
    })
    await Broadcast.publishBinary(this.key, framed)
  }
}

function keyOf(id: string): string {
  return `yjs:${id}`
}
