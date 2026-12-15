export { encodeStreamError }

import { stringify } from '@brillout/json-serializer/stringify'
import { stringifyValue } from '../channel/channel.js'
import { textEncoder } from '../wire/envelope.js'
import type { StreamErrorPayload } from './client/throwStreamError.js'

/** Throws when the abort value cannot be encoded. */
function encodeStreamError(payload: StreamErrorPayload): Uint8Array<ArrayBuffer> {
  return textEncoder.encode(
    payload.type === 'abort' ? stringifyValue(payload.abortValue, 'abort', payload) : stringify(payload),
  )
}
