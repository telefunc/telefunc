export { leaveError, channelEndCause, removedCause, replacedCause, unknownLeaveCause }
export type { LeaveCause }

import { Abort, NetworkError } from 'telefunc/client'
import { ownDelivered } from './arguments.js'
import { RoomError } from './RoomError.js'

/** Why a participant left or a room closed, as the store and the wire keep it. `error` is what its
 *  callbacks get, on this side only. */
type LeaveCause =
  | { readonly type: 'left' }
  | { readonly type: 'closed' }
  | { readonly type: 'removed'; readonly reason?: unknown; error?: Error }
  | { readonly type: 'disconnected'; error?: Error }
  /** They left while this side didn't follow the room, and why is no longer kept. */
  | { readonly type: 'unknown'; error?: Error }

/** What the callbacks of a leave or a close get: `null` for a normal one, else one error for all
 *  of them, made for the first that asks. */
function leaveError(cause: LeaveCause): Error | null {
  if (cause.type === 'left' || cause.type === 'closed') return null
  cause.error ??= createLeaveError(cause)
  return cause.error
}

function createLeaveError(cause: Exclude<LeaveCause, { type: 'left' | 'closed' }>): Error {
  switch (cause.type) {
    case 'removed':
      return Abort(ownDelivered(cause.reason))
    case 'disconnected':
      return new NetworkError('Participant left: their page closed, or lost its connection for too long', true)
    case 'unknown':
      return new RoomError(
        'PARTICIPANT_LEFT',
        'Participant left while this side did not follow the room: why is unknown',
      )
  }
}

/** The cause of a close or a leave that came with the end of the page's own channel. */
function channelEndCause(error: Error | null): LeaveCause {
  if (error === null) return { type: 'closed' }
  return { type: 'disconnected', error }
}

function removedCause(reason: unknown): LeaveCause {
  if (reason === undefined) return { type: 'removed' }
  return { type: 'removed', reason }
}

/** How a member leaves whose place a join with `unique: 'replace'` took. */
function replacedCause(): LeaveCause {
  return removedCause('replaced')
}

function unknownLeaveCause(): LeaveCause {
  return { type: 'unknown' }
}
