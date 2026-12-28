export { stateVectorMessage, updateMessage, readMessage, refusalMessage, readRefusal, takenBackMessage, isTakenBack }

import * as decoding from 'lib0/decoding'
import * as encoding from 'lib0/encoding'
import * as sync from 'y-protocols/sync'
import * as Y from 'yjs'

/** Asks the other side for what `doc` misses. */
function stateVectorMessage(doc: Y.Doc): Uint8Array {
  return encoding.encode((encoder) => sync.writeSyncStep1(encoder, doc))
}

function updateMessage(update: Uint8Array): Uint8Array {
  return encoding.encode((encoder) => sync.writeUpdate(encoder, update))
}

/** Applies the message `decoder` is at to `doc` with `origin`, and returns the answer to a state vector. */
function readMessage(doc: Y.Doc, decoder: decoding.Decoder, { origin }: { origin: unknown }): Uint8Array | null {
  const encoder = encoding.createEncoder()
  sync.readSyncMessage(decoder, encoder, doc, origin)
  if (!encoding.hasContent(encoder)) return null
  return encoding.toUint8Array(encoder)
}

/** The first byte of a refusal. The messages of `y-protocols/sync` start with 0, 1 or 2. */
const REFUSAL = 3

/** Tells a page that its edit was refused, and what `doc` holds without it. */
function refusalMessage(doc: Y.Doc): Uint8Array {
  return encoding.encode((encoder) => {
    encoding.writeVarUint(encoder, REFUSAL)
    encoding.writeUint8Array(encoder, Y.encodeSnapshot(Y.snapshot(doc)))
  })
}

function readRefusal(message: Uint8Array): Y.Snapshot | null {
  if (message[0] !== REFUSAL) return null
  return Y.decodeSnapshot(message.subarray(1))
}

/** The page's answer to a refusal: its next edits don't build on the refused one. */
function takenBackMessage(): Uint8Array {
  return new Uint8Array()
}

function isTakenBack(message: Uint8Array): boolean {
  return message.byteLength === 0
}
