export { encodeStreamError, throwStreamError }

import { parse } from '@brillout/json-serializer/parse'
import { stringify } from '@brillout/json-serializer/stringify'
import { stringifyValue } from '../channel/channel.js'
import { assert } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { textDecoder, textEncoder } from '../wire/envelope.js'
import { throwAbortError, throwBugError } from '../../client/remoteTelefunctionCall/errors.js'
import type { TelefuncId } from '../../shared/TelefuncId.js'

/** What a stream's error frame carries, inline or on its channel: the telefunction's `Abort()` with its value, or a bug,
 *  whose detail stays on the server. */
type StreamErrorPayload = { type: 'abort'; abortValue: unknown } | { type: 'bug' }

/** Throws a usage error for an abort value JSON can't hold. */
function encodeStreamError(payload: StreamErrorPayload): Uint8Array<ArrayBuffer> {
  return textEncoder.encode(
    payload.type === 'abort' ? stringifyValue(payload.abortValue, 'abort', payload) : stringify(payload),
  )
}

/** Throws the error a stream's error frame carries, as its call's caller gets it. */
function throwStreamError(bytes: Uint8Array<ArrayBuffer>, { telefunctionName, telefuncFilePath }: TelefuncId): never {
  const payload: unknown = parse(textDecoder.decode(bytes))
  assert(hasProp(payload, 'type'))
  if (payload.type === 'abort') {
    assert(hasProp(payload, 'abortValue'))
    throwAbortError(telefunctionName, telefuncFilePath, payload.abortValue)
  }
  throwBugError()
}
