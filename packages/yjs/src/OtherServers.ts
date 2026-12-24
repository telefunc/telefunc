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
  private readonly key: string
  private readonly unsubscribe: () => void

  constructor(
    private readonly doc: Y.Doc,
    { onUnreachable }: { onUnreachable: () => void },
  ) {
    this.key = `yjs:${doc.guid}`
    const unsubscribe = Broadcast.subscribeBinary(this.key, (message) => this.receive(message), {
      onOpen: () => this.send(EVERY_SERVER, stateVectorMessage(doc)),
    })
    this.unsubscribe = unsubscribe
    unsubscribe.opened.catch(onUnreachable)
  }

  publish(edits: Uint8Array): void {
    if (this.known.size > 0) this.send(EVERY_SERVER, edits)
  }

  leave(): void {
    if (this.known.size > 0) this.send(EVERY_SERVER, LEFT)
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
    const answer = readMessage(this.doc, decoder, { origin: Broadcast })
    if (!answer) return
    this.send(from, answer)
    // A server that asks everyone may hold edits this one lacks
    if (to === EVERY_SERVER) this.send(from, stateVectorMessage(this.doc))
  }

  private send(to: number, message: Uint8Array): void {
    const framed = encoding.encode((encoder) => {
      encoding.writeVarUint(encoder, this.id)
      encoding.writeVarUint(encoder, to)
      encoding.writeUint8Array(encoder, message)
    })
    void markHandled(Promise.resolve(Broadcast.publishBinary(this.key, framed)))
  }
}
