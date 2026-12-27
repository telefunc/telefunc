export { postLeave }

import { encodeLengthPrefixedText } from '../../wire/envelope.js'
import type { LeavePayload } from '../../wire/payloads.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../../wire/requestKind.js'

type PostLeaveOptions = {
  url: string
  fetchImpl: typeof fetch
  headers: Record<string, string> | undefined
  leave: LeavePayload
}

/** Tells the server the page left for good. Its answer isn't read, as the page may be gone. */
function postLeave({ url, fetchImpl, headers, leave }: PostLeaveOptions): void {
  // `keepalive`, as the request outlives the page; not `sendBeacon`, which can't send the request-kind header.
  void fetchImpl(url, {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'application/octet-stream', [REQUEST_KIND_HEADER]: REQUEST_KIND.LEAVE },
    // Not a Blob: the browser reads its bytes from the page after the request starts, when the page may be gone.
    body: encodeLengthPrefixedText(JSON.stringify(leave)),
    keepalive: true,
  }).catch(() => {})
}
