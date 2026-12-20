export { postLeave }

import { encodeLengthPrefixedBlob, encodeRequestEnvelope } from '../../wire/envelope.js'
import type { LeavePayload } from '../../wire/payloads.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../../wire/requestKind.js'

type PostLeaveOptions = {
  url: string
  fetchImpl: typeof fetch
  headers: Record<string, string> | undefined
  leave: LeavePayload
  /** What the page sent that the server may lack, which its channels get before they end. */
  frames: Uint8Array<ArrayBuffer>[]
}

/** Tells the server the page left for good. Its answer isn't read, as the page may be gone. */
function postLeave({ url, fetchImpl, headers, leave, frames }: PostLeaveOptions): void {
  // `keepalive`, as the request outlives the page; not `sendBeacon`, which can't send the request-kind header.
  void fetchImpl(url, {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'application/octet-stream', [REQUEST_KIND_HEADER]: REQUEST_KIND.LEAVE },
    body: encodeRequestEnvelope(JSON.stringify(leave), [encodeLengthPrefixedBlob(frames)]),
    keepalive: true,
  }).catch(() => {})
}
