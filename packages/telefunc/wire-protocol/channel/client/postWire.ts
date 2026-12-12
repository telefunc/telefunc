export { answerOf, openStreamUpload, postAndRead, postWire, type StreamUpload, type WireFetch, type WireRequests }

import { createPushReadableStream } from '../../../utils/pushReadableStream.js'
import { encodeSseRequestMetadata, type WireSseRequestMetadata } from '../../wire/envelope.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../../wire/requestKind.js'
import { readAnswer } from './readAnswer.js'

/** How a page sends its wire's requests: its fetch, with the user's headers. */
type WireFetch = { fetchImpl: typeof fetch; userHeaders: Record<string, string> | undefined }
/** `url` returns an SSE request's URL, as `Session.requestUrl()` and `pinnedUploadUrl()` make it. */
type WireRequests = WireFetch & { url: () => string }
type PostOptions = { accept?: string; duplex?: 'half'; keepalive?: true }
type StreamUpload = ReturnType<typeof openStreamUpload>['upload']
type StreamUploadOptions = {
  expects?: Parameters<typeof readAnswer>[1]
  abort?: AbortController
  /** Called as the request reads the body. */
  onRead?: () => void
}

function postWire(requests: WireRequests, body: BodyInit, signal?: AbortSignal, extra?: PostOptions) {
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
    keepalive: extra?.keepalive,
    // @ts-ignore duplex is not yet in TypeScript's RequestInit
    duplex: extra?.duplex,
  })
}

/** Chrome reports a POST whose response is left unread as canceled. */
async function postAndRead(requests: WireRequests, body: BodyInit, signal: AbortSignal, extra?: PostOptions) {
  const response = await postWire(requests, body, signal, extra)
  await response.arrayBuffer()
  return response
}

async function answerOf(request: Promise<Response>, expects: Parameters<typeof readAnswer>[1] = 'ok') {
  try {
    return readAnswer(await request, expects)
  } catch {
    return null
  }
}

/** A streaming POST whose body starts with `metadata`, which the server classifies it by. `asking`: whether its body
 *  asks for more once the metadata is in. */
function openStreamUpload(
  requests: WireRequests,
  metadata: WireSseRequestMetadata,
  { expects = 'ok', abort = new AbortController(), onRead }: StreamUploadOptions = {},
) {
  const body = createPushReadableStream<Uint8Array<ArrayBuffer>>(undefined, onRead)
  const header = encodeSseRequestMetadata(metadata)
  const asking = body.push(header)
  const request = postAndRead(requests, body.readable, abort.signal, { duplex: 'half' })
  return { upload: { body, abort, ended: answerOf(request, expects) }, headerBytes: header.byteLength, asking }
}
