export { encodeStreamError }

import { stringify } from '@brillout/json-serializer/stringify'
import { stringifyValue } from '../channel/channel.js'
import { textEncoder } from '../wire/envelope.js'

/** What a stream's error frame carries, inline or on its channel: the telefunction's `Abort()` with its value, or a bug,
 *  whose detail stays on the server. */
type StreamErrorPayload = { type: 'abort'; abortValue: unknown } | { type: 'bug' }

/** Throws when the abort value cannot be encoded. */
function encodeStreamError(payload: StreamErrorPayload): Uint8Array<ArrayBuffer> {
  return textEncoder.encode(
    payload.type === 'abort' ? stringifyValue(payload.abortValue, 'abort', payload) : stringify(payload),
  )
}
