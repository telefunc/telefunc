// TODO: remove once Deno ships https://github.com/denoland/deno/pull/35733 (request.signal aborts after a successful response).
// TODO: remove once Deno ships a fix for https://github.com/denoland/deno/issues/36966 (held body).
export { holdUploadResponse }

import type { createHttpResponse, HttpResponse, runTelefunc } from '../node/server/runTelefunc.js'
import { assert } from '../utils/assert.js'
import { createDeferred } from '../utils/createDeferred.js'
import { hasProp } from '../utils/hasProp.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../wire-protocol/wire/requestKind.js'

type RequestInput = Parameters<typeof runTelefunc>[0]
type Bytes = Uint8Array<ArrayBuffer>

async function holdUploadResponse(
  input: RequestInput,
  run: typeof runTelefunc,
  buildResponse: typeof createHttpResponse,
): Promise<HttpResponse> {
  const { request } = input
  if (
    hasProp(globalThis, 'Deno', 'object') &&
    !input.readable &&
    request.headers.get(REQUEST_KIND_HEADER) === REQUEST_KIND.BINARY
  ) {
    const source = request.body
    if (source && !source.locked) return runWithUploadHold(input, source, run, buildResponse)
  }
  return buildResponse(await run(input))
}

async function runWithUploadHold(
  input: RequestInput,
  source: ReadableStream<Bytes>,
  run: typeof runTelefunc,
  buildResponse: typeof createHttpResponse,
): Promise<HttpResponse> {
  const { clientGone } = input
  const gone = new AbortController()
  const over = createDeferred<void>()
  let watching = !clientGone.aborted
  const unwatch = () => {
    if (!watching) return
    watching = false
    clientGone.removeEventListener('abort', abort)
  }
  const upload = observeUpload(source, () => {
    unwatch()
    over.resolve()
  })
  function abort() {
    gone.abort(clientGone.reason)
    upload.release()
  }
  if (watching) clientGone.addEventListener('abort', abort, { once: true })
  else abort()

  try {
    const init = { body: upload.body, duplex: 'half' as const }
    const request = new Request(input.request, init)
    const response = await run({ ...input, request, clientGone: gone.signal })
    // A refused upload can be left unread or released after its metadata length.
    const { body: requestBody } = request
    // Made with a stream body, which its getter returns from then on, read or not.
    assert(requestBody !== null)
    if (!requestBody.locked) upload.release()
    // Deno can stop reading the upload once a streamed response ends, and the browser then waits forever.
    const endAfterUpload = (body: ReadableStream<Bytes>) =>
      body.pipeThrough(new TransformStream<Bytes, Bytes>({ flush: () => over.promise }))
    if (response.body instanceof ReadableStream) {
      return buildResponse({ ...response, body: endAfterUpload(response.body) })
    }
    const httpResponse = buildResponse(response)
    const { getReadableWebStream } = httpResponse
    httpResponse.getReadableWebStream = () => endAfterUpload(getReadableWebStream())
    if (typeof response.body === 'string' && watching) return watchUntilTextBodyAccess(httpResponse, unwatch)
    unwatch()
    return httpResponse
  } catch (error) {
    upload.release()
    throw error
  }
}

function watchUntilTextBodyAccess(response: HttpResponse, unwatch: () => void): HttpResponse {
  // Deno can report a successful text response as an abort once the adapter sends it.
  // `createHttpResponse` defines its `body` as a getter.
  const descriptor = Object.getOwnPropertyDescriptor(response, 'body')
  assert(descriptor)
  const readBody = descriptor.get
  assert(readBody)
  Object.defineProperty(response, 'body', {
    get() {
      unwatch()
      return readBody.call(response)
    },
  })
  for (const key of ['pipe', 'getReadableWebStream', 'getReadableNodeStream', 'getBody'] as const) {
    const consume = response[key]
    response[key] = (...args: unknown[]) => {
      unwatch()
      return Reflect.apply(consume, response, args)
    }
  }
  return response
}

function observeUpload(source: ReadableStream<Bytes>, onEnd: () => void) {
  let reader: ReadableStreamDefaultReader<Bytes> | undefined
  const release = () => {
    reader?.releaseLock()
    reader = undefined
    onEnd()
  }
  const body = new ReadableStream<Bytes>(
    {
      async pull(controller) {
        try {
          const { done, value } = await (reader ??= source.getReader()).read()
          if (done) {
            release()
            controller.close()
          } else {
            controller.enqueue(value)
          }
        } catch (error) {
          release()
          throw error
        }
      },
      async cancel(reason) {
        try {
          await (reader ?? source).cancel(reason)
        } finally {
          release()
        }
      },
    },
    { highWaterMark: 0 },
  )
  return { body, release }
}
