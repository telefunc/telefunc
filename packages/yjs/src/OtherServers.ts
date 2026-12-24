export { OtherServers }

import { Broadcast } from 'telefunc'
import { markHandled } from 'telefunc/__internal'
import type * as Y from 'yjs'
import * as decoding from 'lib0/decoding'
import * as encoding from 'lib0/encoding'
import { readMessage, stateVectorMessage } from './syncMessages.js'

const EVERY_SERVER = 0
const LEFT = new Uint8Array()

/** The other servers that have a doc open, over a broadcast. A server alone with its doc publishes no edits. */
class OtherServers {
  private readonly id = 1 + Math.floor(Math.random() * 0xffffffff)
  private readonly known = new Set<number>()
  /** Whether a failed publish left the others without some of this server's edits. */
  private behind = false
  private readonly key: string
  private readonly unsubscribe: () => void

  constructor(
    private readonly doc: Y.Doc,
    { onUnreachable }: { onUnreachable: () => void },
  ) {
    this.key = `yjs:${doc.guid}`
    const unsubscribe = Broadcast.subscribeBinary(this.key, (message) => this.receive(message), {
      onOpen: () => void this.send(EVERY_SERVER, stateVectorMessage(doc)),
    })
    this.unsubscribe = unsubscribe
    unsubscribe.opened.catch(onUnreachable)
  }

  publish(edits: Uint8Array): void {
    if (this.behind) void this.syncWithEveryone()
    else if (this.known.size > 0) void this.send(EVERY_SERVER, edits)
  }

  leave(): void {
    // Where it fails, the others only keep publishing their edits for this server
    if (this.known.size > 0) void markHandled(this.publishFrame(EVERY_SERVER, LEFT))
    this.unsubscribe()
  }

  private receive(message: Uint8Array): void {
    const decoder = decoding.createDecoder(message)
    const from = decoding.readVarUint(decoder)
    const to = decoding.readVarUint(decoder)
    if (from === this.id || (to !== EVERY_SERVER && to !== this.id)) return
    if (!decoding.hasContent(decoder)) {
      this.known.delete(from)
      return
    }
    this.known.add(from)
    if (this.behind) void this.syncWithEveryone()
    const answer = readMessage(this.doc, decoder, { origin: Broadcast })
    if (!answer) return
    void this.send(from, answer)
    // A server that asks everyone may hold edits this one lacks
    if (to === EVERY_SERVER) void this.send(from, stateVectorMessage(this.doc))
  }

  private async send(to: number, message: Uint8Array): Promise<void> {
    try {
      await this.publishFrame(to, message)
    } catch {
      await this.syncWithEveryone()
    }
  }

  /** Asks everyone for what this server lacks, and they ask back for what they lack. Where that fails too, the next edit
   *  here or message from another server asks again, as does the subscription's next opening. */
  private async syncWithEveryone(): Promise<void> {
    try {
      await this.publishFrame(EVERY_SERVER, stateVectorMessage(this.doc))
      this.behind = false
    } catch {
      this.behind = true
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
