export { callTooLarge, refuseByContentLength }
export type { CallTooLarge }

import { STATUS_BODY_TOO_LARGE } from '../../../shared/constants.js'

/** Refuses a call over `config.maxPayloadSize`. The page's error quotes `body`. */
type CallTooLarge = { kind: 'tooLarge'; body: string }

function callTooLarge(size: string, maxPayloadSize: number): CallTooLarge {
  return {
    kind: 'tooLarge',
    body: `${STATUS_BODY_TOO_LARGE}: ${size} bytes encoded, the server accepts ${maxPayloadSize} at most`,
  }
}

/** Refuses a text call before any of it is read. A binary call's `Content-Length` counts its files too. */
function refuseByContentLength(request: Request, maxPayloadSize: number): CallTooLarge | null {
  const bytes = Number(request.headers.get('content-length'))
  if (bytes > maxPayloadSize) return callTooLarge(`${bytes}`, maxPayloadSize)
  return null
}
