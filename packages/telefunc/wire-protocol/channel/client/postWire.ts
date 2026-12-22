export { answerOf, openStreamUpload, postAndRead, postWire }
export type { StreamUpload, WireFetch, WireRequests }

import { createPushReadableStream, type PushReadableStream } from '../../../utils/pushReadableStream.js'
import { encodeSseRequestMetadata, type WireSseRequestMetadata } from '../../wire/envelope.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../../wire/requestKind.js'
import { readAnswer, type ExpectedAnswer, type HttpAnswer } from './readAnswer.js'

/** How a page sends its wire's requests: its fetch, with the user's headers. */
type WireFetch = { fetchImpl: typeof fetch; userHeaders: Record<string, string> | undefined }
/** `url` returns an SSE request's URL, as `Session.requestUrl()` and `pinnedUploadUrl()`
 *  make it. */
type WireRequests = WireFetch & { url: () => string }
type PostOptions = { accept?: string; duplex?: 'half' }
/** A streaming POST: its body, what aborts it alone, and its end: its answer, null where
 *  none came. */
type StreamUpload = {
  body: PushReadableStream<Uint8Array<ArrayBuffer>>
  abort: AbortController
  ended: Promise<HttpAnswer | null>
}
type StreamUploadOptions = {
  expects?: ExpectedAnswer
  abort?: AbortController
  /** Called as the request reads the body. */
  onRead?: () => void
}

function postWire(
  requests: WireRequests,
  body: BodyInit,
  signal?: AbortSignal,
  extra?: PostOptions,
): Promise<Response> {
  const headers: Record<string, string> = {
    ...requests.userHeaders,
    'Content-Type': 'application/octet-stream',
    [REQUEST_KIND_HEADER]: REQUEST_KIND.SSE,
  }
  if (extra?.accept) headers.Accept = extra.accept
  return requests.fetchImpl(requests.url(), {
    method: 'POST',
    headers,
    body,
    signal,
    // @ts-ignore duplex is not yet in TypeScript's RequestInit
    duplex: extra?.duplex,
  })
}

/** Chrome reports a POST whose response is left unread as canceled. */
async function postAndRead(
  requests: WireRequests,
  body: BodyInit,
  signal: AbortSignal,
  extra?: PostOptions,
): Promise<Response> {
  const response = await postWire(requests, body, signal, extra)
  await response.arrayBuffer()
  return response
}

/** The answer to `request`, read; null where none came. */
async function answerOf(request: Promise<Response>, expects: ExpectedAnswer = 'ok'): Promise<HttpAnswer | null> {
  try {
    return readAnswer(await request, expects)
  } catch {
    return null
  }
}

/** A streaming POST whose body starts with `metadata`, which the server classifies it by.
 *  `asking`: whether its body asks for more once the metadata is in. */
function openStreamUpload(
  requests: WireRequests,
  metadata: WireSseRequestMetadata,
  { expects = 'ok', abort = new AbortController(), onRead }: StreamUploadOptions,
) {
  const body = createPushReadableStream<Uint8Array<ArrayBuffer>>(undefined, onRead)
  const header = encodeSseRequestMetadata(metadata)
  const asking = body.push(header)
  const request = postAndRead(requests, body.readable, abort.signal, { duplex: 'half' })
  const upload: StreamUpload = { body, abort, ended: answerOf(request, expects) }
  return { upload, headerBytes: header.byteLength, asking }
}
