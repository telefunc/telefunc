export { postLeave }

import { encodeFramedJson } from '../../wire/envelope.js'
import type { LeavePayload } from '../../wire/payloads.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../../wire/requestKind.js'
import type { ClientConnectionOptions } from './ClientConnection.js'

/** Tells the server the page left for good. Its answer isn't read, as the page may be gone. */
function postLeave({ session, fetchImpl, headers }: ClientConnectionOptions, leave: LeavePayload): void {
  // `keepalive`, as the request outlives the page; not `sendBeacon`, which can't send the request-kind header.
  void fetchImpl(session.requestUrl(REQUEST_KIND.LEAVE), {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'application/octet-stream', [REQUEST_KIND_HEADER]: REQUEST_KIND.LEAVE },
    body: encodeFramedJson(leave),
    keepalive: true,
  }).catch(() => {})
}
