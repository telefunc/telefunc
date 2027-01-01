export { caretsOf, STATE_MAX_LENGTH }
export type { Caret, NamedCaret }

import type { ParticipantMeta } from '@telefunc/room'

/** What participant `me` shows in a doc as the Yjs client `clientID`: their awareness state as JSON, or `null` once
 *  they show nothing. */
type Caret = [me: string, clientID: number, state: string | null]

/** As a page is told it: with the participant's `meta`, unless the page was told that one before. */
type NamedCaret = [...Caret, meta?: ParticipantMeta]

const STATE_MAX_LENGTH = 4096

/** The carets in what a page or a server sent. A page can send anything: lib0 never finishes writing `Infinity`. */
function caretsOf(json: string): Caret[] {
  const values: unknown = JSON.parse(json)
  if (!Array.isArray(values)) return []
  return values.filter(isCaret).map(([me, clientID, state]) => [me, clientID, state])
}

function isCaret(value: unknown): value is Caret {
  if (!Array.isArray(value) || value.length < 3) return false
  const [me, clientID, state] = value
  if (typeof me !== 'string' || !Number.isSafeInteger(clientID) || clientID < 0) return false
  return state === null || (typeof state === 'string' && state.length <= STATE_MAX_LENGTH)
}
