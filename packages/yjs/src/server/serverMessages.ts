export { encodeServerMessage, decodeServerMessage }
export type { ServerMessage }

import * as decoding from 'lib0/decoding'
import * as encoding from 'lib0/encoding'
import * as Y from 'yjs'
import { caretsOf, type Caret } from '../carets/carets.js'

/** What the servers that have a doc open tell each other:
 *  - `edit`: an edit, or carets that changed.
 *  - `askHost`, `askAll`: what the server that saves the doc has, or each of the others, that `snapshot` lacks.
 *  - `answer`: that, with a `snapshot` of what the answering server has.
 *  - `tooLarge`: the answer doesn't fit in a message.
 *  - `saveAgain`: a save that took too long ended, and may have replaced a newer one.
 *  - `leave`: the server has the doc open no more. */
const KINDS = ['edit', 'askHost', 'askAll', 'answer', 'tooLarge', 'saveAgain', 'leave'] as const

type ServerMessage = {
  kind: (typeof KINDS)[number]
  /** The server that sent it, by the client ID of its copy. */
  from: number
  /** The server that asked. */
  to?: number
  update?: Uint8Array
  snapshot?: Y.Snapshot
  carets?: Caret[]
}

function encodeServerMessage({ kind, from, to = 0, update, snapshot, carets }: ServerMessage): Uint8Array {
  return encoding.encode((encoder) => {
    encoding.writeVarUint(encoder, KINDS.indexOf(kind))
    encoding.writeVarUint(encoder, from)
    encoding.writeVarUint(encoder, to)
    encoding.writeVarUint8Array(encoder, update ?? new Uint8Array())
    encoding.writeVarString(encoder, JSON.stringify(carets ?? []))
    if (snapshot) encoding.writeVarUint8Array(encoder, Y.encodeSnapshot(snapshot))
  })
}

function decodeServerMessage(message: Uint8Array): ServerMessage {
  const decoder = decoding.createDecoder(message)
  const kind = KINDS[decoding.readVarUint(decoder)]
  if (!kind) throw new Error('[@telefunc/yjs] The servers run different versions of @telefunc/yjs')
  const from = decoding.readVarUint(decoder)
  const to = decoding.readVarUint(decoder)
  const update = decoding.readVarUint8Array(decoder)
  const decoded: ServerMessage = { kind, from, to, carets: caretsOf(decoding.readVarString(decoder)) }
  if (update.byteLength > 0) decoded.update = update
  if (kind === 'askHost' || kind === 'askAll' || kind === 'answer') {
    decoded.snapshot = Y.decodeSnapshot(decoding.readVarUint8Array(decoder))
  }
  return decoded
}
