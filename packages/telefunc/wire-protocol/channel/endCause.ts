export { END_CAUSE, endCauseOf, refusalCauseOf }
export type { EndCause, FrameRefusalCause, RefusalCause, SessionCause }

import { assert } from '../../utils/assert.js'
import { NetworkError } from '../../shared/NetworkError.js'
import { CHANNEL_HOLD_MAX_BYTES } from '../constants.js'
import { WIRE_ERROR_CODE } from '../wire/tags.js'
import { ChannelClosedError, ChannelOverflowError } from './channelErrors.js'

/** Why a channel ended, as both ends of it say so: `code` is what an `ERROR` frame and a refusal carry on the wire,
 *  `error` what the channel ends with, given the page's `reconnectTimeout`; `reason` and `scope`, of a cause a `frames`
 *  refusal names, the sentence it carries and what it ends. */
type EndCause = {
  readonly code: number
  readonly error: (reconnectTimeoutMs: number) => Error
} & ({ readonly reason: string; readonly scope: RefusalScope } | { readonly reason?: never; readonly scope?: never })

/** Every cause a channel can end for that crosses from one end to the other, by name. Each code is one cause on both
 *  ends, so a page and a server agree on a channel's error from the code alone. */
const END_CAUSE = {
  /** Its page fell behind what the server holds for it, sent more than the server holds while its listeners work on it,
   *  or the server can't hold even a refusal of its ack requests. */
  overflow: {
    code: WIRE_ERROR_CODE.OVERFLOW,
    reason: 'The channel exceeded what the server holds for it.',
    scope: 'channel',
    error: () =>
      new ChannelOverflowError(
        `Channel closed: messages the client hadn't received or the server was still handling exceeded config.channel.maxChannelMemory (${CHANNEL_HOLD_MAX_BYTES / 2 ** 20} MiB by default) or the shared config.channel.maxMemory budget. Read messages faster, send less or await each send and publish(), or raise the budget that was exceeded. For broadcasts that can drop older queued messages to make room for newer ones, publish with \`lossy: true\`.`,
      ),
  },
  /** A reconnect needed frames its sender's replay buffer had dropped to stay within its size. */
  lost: {
    code: WIRE_ERROR_CODE.LOST,
    error: () =>
      new NetworkError(
        "Channel closed: a reconnect needed messages the client's replay buffer had dropped to stay within its size. Await your sends.",
        true,
      ),
  },
  /** A broadcast's subscription didn't take effect: its backend refused it, or a call that carries it waited
   *  `connectTtl` for it, or its request went first. What the backend said stays on the server. */
  notInEffect: {
    code: WIRE_ERROR_CODE.NOT_IN_EFFECT,
    error: () =>
      new ChannelClosedError(
        'Broadcast closed: its subscription did not take effect on the server. Get the broadcast from a telefunction again to subscribe again.',
      ),
  },
  /** A broadcast's subscription that was in effect ended: its backend ended it for good.
   *  What the backend said stays on the server. */
  ended: {
    code: WIRE_ERROR_CODE.ENDED,
    error: () =>
      new ChannelClosedError(
        'Broadcast closed: its subscription was in effect on the server until its backend ended it. Get the broadcast from a telefunction again to subscribe again.',
      ),
  },
  /** Its server missed messages of a broadcast or a room while it was cut off from its backend, which no longer
   *  keeps them. */
  gapped: {
    code: WIRE_ERROR_CODE.GAPPED,
    error: () =>
      new NetworkError(
        'Channel closed: the server was disconnected from its broadcast backend, and messages sent meanwhile are gone. Get the broadcast or room from a telefunction again.',
        true,
      ),
  },
  /** A graceful close's deadline passed before both ends were done: from the end that decides the close. */
  closeTimedOut: {
    code: WIRE_ERROR_CODE.CLOSE_TIMED_OUT,
    error: () => new ChannelClosedError('Channel close timed out'),
  },
  /** Its page sent a frame of it over the server's frame limit. */
  frameOverLimit: frameCause(WIRE_ERROR_CODE.FRAME_OVER_LIMIT, "A frame is over the server's frame limit."),
  /** Its page sent a frame of it the protocol doesn't allow. */
  frameRefused: frameCause(WIRE_ERROR_CODE.FRAME_REFUSED, "The server can't take a frame of the page's."),
  /** Its page hasn't confirmed what the server sent on it for over `reconnectTimeout` of reconnects. */
  unconfirmed: {
    code: WIRE_ERROR_CODE.UNCONFIRMED,
    error: (reconnectTimeoutMs: number) =>
      new NetworkError(
        `Channel closed: the page hasn't confirmed what the server sent on it for over ${reconnectTimeoutMs / 1_000} s of reconnects`,
        true,
      ),
  },
  /** Its page's connection sent what the server can't read as frames, or a frame of an index its session holds in no
   *  form: every channel of the session ends. */
  unreadable: sessionCause(
    WIRE_ERROR_CODE.UNREADABLE,
    ChannelClosedError,
    "The server can't read what the page sent on its connection.",
  ),
  /** Its page's connection sent more than the server holds while it works on what came before: every channel of the
   *  session ends. */
  receiveBudget: sessionCause(
    WIRE_ERROR_CODE.RECEIVE_BUDGET,
    ChannelOverflowError,
    'The page sent more on its connection than the server holds while it works on what came before.',
  ),
  /** A reconnect needed its channel's end, which the server had no room to keep. */
  endNotKept: {
    code: WIRE_ERROR_CODE.END_NOT_KEPT,
    error: () =>
      new NetworkError(
        "Channel closed: a reconnect needed the channel's end, which the server had no room to keep within config.channel.maxMemory.",
        true,
      ),
  },
} as const satisfies Record<string, EndCause>

/** The causes of a frame of one channel the server can't take, which end that channel. */
type FrameRefusalCause = 'frameOverLimit' | 'frameRefused' | 'overflow'
/** The causes that end every channel of the page's session, the page's connection with them. */
type SessionCause = 'unreadable' | 'receiveBudget'
/** The causes a `frames` refusal names. */
type RefusalCause = FrameRefusalCause | SessionCause
type RefusalEndCause = Extract<EndCause, { scope: RefusalScope }>
/** What a `frames` refusal's cause ends: the channel it names, or the page's session, naming none. */
type RefusalScope = 'channel' | 'session'

const causeOfCode: ReadonlyMap<number, EndCause> = new Map(Object.values(END_CAUSE).map((cause) => [cause.code, cause]))
// Two causes on one code would end a channel with one cause's error on one end and the other's on the other.
assert(causeOfCode.size === Object.keys(END_CAUSE).length)

/** The cause `code` names; undefined for one this copy of Telefunc doesn't know. */
function endCauseOf(code: number): EndCause | undefined {
  return causeOfCode.get(code)
}

/** The cause of a `frames` refusal `code` names, with its scope; undefined for a code no refusal names. */
function refusalCauseOf(code: number): RefusalEndCause | undefined {
  const cause = causeOfCode.get(code)
  return cause && cause.scope !== undefined ? cause : undefined
}

/** A frame the server can't take for `reason`, the sentence its refusal carries. */
function frameCause<Code extends number>(code: Code, reason: string) {
  const scope: RefusalScope = 'channel'
  return {
    code,
    reason,
    scope,
    error: () => new ChannelClosedError(`Channel closed: the server refused what the page sent on it: ${reason}`),
  }
}

/** The page's connection ends for `reason`, the sentence its refusal carries: of the connection, so that it is true of
 *  every channel that ends with it, the ones that sent nothing wrong too. */
function sessionCause<Code extends number>(code: Code, errorClass: new (message: string) => Error, reason: string) {
  const scope: RefusalScope = 'session'
  return { code, reason, scope, error: () => new errorClass(`Channel closed: the page's connection ended: ${reason}`) }
}
