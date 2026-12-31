export {
  RoomError,
  roomClosedError,
  participantGoneError,
  participantLeftError,
  messageLostError,
  messagesDroppedError,
  toRoomFailure,
  ROOM_BUG_MESSAGE,
  CLIENT_ROOM_BUG_MESSAGE,
  HIDDEN_PRESENCE_MESSAGE,
  roomFailureError,
  roomResultValue,
  publishAck,
  DM_FAILURE,
}

import { Abort, ChannelOverflowError, ShieldValidationError, isShieldValidationError } from 'telefunc/client'
import { isChannelOverflowError, type ChannelPublishAck } from 'telefunc/__internal'
import type { RoomFailure } from './protocol.js'
import { RoomError, isRoomError } from './RoomError.js'
import { fieldsOf, numberOf, roomFailureOf, textOf } from './readers.js'

// Error contract: Abort carries its value, RoomError carries a code and a safe message,
// and bugs are reported on the throwing side and hidden from the caller.

function roomClosedError(roomId: string): RoomError {
  return new RoomError('ROOM_CLOSED', `Room is closed: ${roomId}`)
}

function participantGoneError(memberId: string): RoomError {
  return new RoomError('PARTICIPANT_NOT_FOUND', `Participant not found: ${memberId}`)
}

const PARTICIPANT_LEFT = 'Participant left the room'

function participantLeftError(): RoomError {
  return new RoomError('PARTICIPANT_LEFT', PARTICIPANT_LEFT)
}

/** A message whose handoff to its recipient failed after it was committed; it isn't sent again. */
function messageLostError(): RoomError {
  return new RoomError(
    'MESSAGE_LOST',
    "Message may not be delivered: its handoff to the recipient failed, and it isn't sent again",
  )
}

/** Private messages that waited for the first `listen()` and passed the most that is held of them. */
function messagesDroppedError(): RoomError {
  return new RoomError(
    'DM_INBOX_OVERFLOW',
    'Private messages were dropped: over 2 MiB arrived before the participant called listen(). Call it right after join()',
  )
}

const ROOM_BUG_MESSAGE = 'Internal Server Error — see server logs'
const CLIENT_ROOM_BUG_MESSAGE = "Internal client room error — see the recipient's client logs"
const HIDDEN_PRESENCE_MESSAGE = 'A hidden participant has no presence: use a track to share its updates'

/** An error as a Room answer carries it: an Abort with its value, a
 *  shield's or an overflow's message, a RoomError's code and message, a bug
 *  reported and hidden behind `bugMessage`. */
function toRoomFailure(err: unknown, report: (err: unknown) => void, bugMessage: string): RoomFailure {
  if (err instanceof Abort) return { ok: false, kind: 'abort', abortValue: err.abortValue }
  if (isRoomError(err)) return { ok: false, kind: 'error', code: err.code, message: err.message }
  if (isShieldValidationError(err)) return { ok: false, kind: 'shield', message: err.message }
  if (isChannelOverflowError(err)) return { ok: false, kind: 'overflow', message: err.message }
  report(err)
  return { ok: false, kind: 'error', code: 'INTERNAL', message: bugMessage }
}

/** The error a caller's promise rejects with. */
function roomFailureError(failure: RoomFailure): Error {
  switch (failure.kind) {
    case 'abort':
      return Abort(failure.abortValue)
    case 'shield':
      return new ShieldValidationError(failure.message)
    case 'overflow':
      return new ChannelOverflowError(failure.message)
    case 'error':
      return new RoomError(failure.code, failure.message)
  }
}

/** A Room answer's value, else the error its failure rejects with. */
async function roomResultValue(answer: Promise<unknown>): Promise<unknown> {
  const result = fieldsOf(await answer, 'A Room answer')
  if (result.ok === true) return result.value
  throw roomFailureError(roomFailureOf(result))
}

/** The value of a Room answer to a publish: the place the publish took. */
function publishAck(value: unknown): ChannelPublishAck {
  const fields = fieldsOf(value, "A publish's answer")
  return {
    key: textOf(fields.key, "A publish's key"),
    seq: numberOf(fields.seq, "A publish's seq"),
    timestamp: numberOf(fields.timestamp, "A publish's time"),
  }
}

/** The replies an `{ ack: true }` sender gets when no one handler of the recipient answered. */
const DM_FAILURE = {
  left: { ok: false, kind: 'error', code: 'PARTICIPANT_LEFT', message: PARTICIPANT_LEFT },
  noListener: {
    ok: false,
    kind: 'error',
    code: 'DM_NO_LISTENER',
    message: 'No participant inbox listener is attached',
  },
  overflow: {
    ok: false,
    kind: 'error',
    code: 'DM_INBOX_OVERFLOW',
    message: 'Inbox overflowed before the message was handled',
  },
  timeout: {
    ok: false,
    kind: 'error',
    code: 'DM_TIMEOUT',
    message: "Timed out waiting for the recipient's reply.",
  },
  roomClosed: { ok: false, kind: 'error', code: 'ROOM_CLOSED', message: 'Room is closed' },
  twoReplies: {
    ok: false,
    kind: 'error',
    code: 'DM_TWO_REPLIES',
    message: 'Only one listen() callback may return a reply',
  },
  // A handler's own error stays where it ran, as a telefunction's stays on the server.
  handlerThrew: {
    ok: false,
    kind: 'error',
    code: 'DM_HANDLER_THREW',
    message: "The recipient's listen() callback threw: its error is logged where the recipient runs",
  },
  wentAway: {
    ok: false,
    kind: 'error',
    code: 'DM_RECIPIENT_WENT_AWAY',
    message: 'The recipient went away after it got the message, before it replied',
  },
} as const satisfies Record<string, RoomFailure>
