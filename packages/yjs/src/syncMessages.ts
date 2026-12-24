export { stateVectorMessage, updateMessage, readMessage }

import * as decoding from 'lib0/decoding'
import * as encoding from 'lib0/encoding'
import * as sync from 'y-protocols/sync'
import type * as Y from 'yjs'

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
