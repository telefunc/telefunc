export { OtherServers }

import { Broadcast } from 'telefunc'
import { markHandled } from 'telefunc/__internal'
import type * as Y from 'yjs'
import * as decoding from 'lib0/decoding'
import * as encoding from 'lib0/encoding'
import { readMessage, stateVectorMessage } from './syncMessages.js'

// The IDs of servers start at 1
const EVERY_SERVER = 0
/** In the place of the server a message is from: `Doc.close()` was called. */
const CLOSED = 0
const LEFT = new Uint8Array()

/** `isKept`: the server it is from keeps the edit until it is saved. Else the servers that store the doc do. */
type Frame = { to: number; isKept: boolean; message: Uint8Array }

/** The other servers that have a doc open, over a broadcast. A server alone with its doc publishes no edits. An edit of
 *  another server is applied to the doc with `Broadcast` as its origin where that server keeps it, else with this class
 *  as its origin. So is an edit that this server had missed and asked for.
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

  publish(edits: Uint8Array, { isKept }: { isKept: boolean }): void {
    if (this.known.size > 0) void this.send({ to: EVERY_SERVER, isKept, message: edits })
    if (this.behind) this.askEveryone()
  }

  leave(): void {
    // Where it fails, the others only keep publishing their edits for this server
    if (this.known.size > 0) void markHandled(this.publishFrame({ to: EVERY_SERVER, isKept: false, message: LEFT }))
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
    const isKept = decoding.readVarUint(decoder) === 1
    if (from === this.id || (to !== EVERY_SERVER && to !== this.id)) return
    if (!decoding.hasContent(decoder)) {
      this.known.delete(from)
      return
    }
    this.known.add(from)
    let origin: unknown = OtherServers
    if (isKept) origin = Broadcast
    const answer = readMessage(this.doc, decoder, { origin })
    if (answer) {
      void this.send({ to: from, isKept: false, message: answer })
      // A server that asks everyone may hold edits this one lacks
      if (to === EVERY_SERVER) void this.send({ to: from, isKept: false, message: stateVectorMessage(this.doc) })
    } else if (to === EVERY_SERVER && this.behind) {
      // An edit made on another server
      this.askEveryone()
    }
  }

  /** Asks everyone for what this server lacks, and they ask back for what they lack. */
  private askEveryone(): void {
    // Before the others' answers, which can arrive before the publish resolves
    this.behind = false
    void this.send({ to: EVERY_SERVER, isKept: false, message: stateVectorMessage(this.doc) })
  }

  /** Where it fails, nothing is sent again until the next edit, here or on another server, or the subscription's next
   *  opening. */
  private async send(frame: Frame): Promise<void> {
    try {
      await this.publishFrame(frame)
    } catch {
      // Servers that have never heard from this one publish no edits for it, so none would make it ask again
      if (this.known.size === 0) this.onUnreachable()
      else this.behind = true
    }
  }

  private async publishFrame({ to, isKept, message }: Frame): Promise<void> {
    const framed = encoding.encode((encoder) => {
      encoding.writeVarUint(encoder, this.id)
      encoding.writeVarUint(encoder, to)
      encoding.writeVarUint(encoder, Number(isKept))
      encoding.writeUint8Array(encoder, message)
    })
    await Broadcast.publishBinary(this.key, framed)
  }
}

function keyOf(id: string): string {
  return `yjs:${id}`
}
