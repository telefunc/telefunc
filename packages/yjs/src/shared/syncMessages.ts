export { updateMessage, readMessage }
export { refusalMessage, readRefusal, takenBackMessage, isTakenBack }
export { caretsMessage, readCarets, readNamedCarets, watchMessage, isWatch }

import * as decoding from 'lib0/decoding'
import * as encoding from 'lib0/encoding'
import * as sync from 'y-protocols/sync'
import * as Y from 'yjs'
import { caretsOf, type Caret, type NamedCaret } from '../carets/carets.js'

function updateMessage(update: Uint8Array): Uint8Array {
  return encoding.encode((encoder) => sync.writeUpdate(encoder, update))
}

/** Applies the edit in `message` to `doc` with `origin`. */
function readMessage(doc: Y.Doc, message: Uint8Array, { origin }: { origin: unknown }): void {
  sync.readSyncMessage(decoding.createDecoder(message), encoding.createEncoder(), doc, origin)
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

const CARETS = 4
/** From a page: whether it shows the carets of others, which it is sent only then. */
const WATCH = 5

function caretsMessage(carets: NamedCaret[]): Uint8Array {
  return encoding.encode((encoder) => {
    encoding.writeVarUint(encoder, CARETS)
    encoding.writeVarString(encoder, JSON.stringify(carets))
  })
}

/** From a page. */
function readCarets(message: Uint8Array): Caret[] | null {
  if (message[0] !== CARETS) return null
  return caretsOf(jsonIn(message))
}

/** From the server. */
function readNamedCarets(message: Uint8Array): NamedCaret[] | null {
  if (message[0] !== CARETS) return null
  return JSON.parse(jsonIn(message))
}

function jsonIn(message: Uint8Array): string {
  return decoding.readVarString(decoding.createDecoder(message.subarray(1)))
}

function watchMessage(): Uint8Array {
  return Uint8Array.of(WATCH)
}

function isWatch(message: Uint8Array): boolean {
  return message[0] === WATCH
}
