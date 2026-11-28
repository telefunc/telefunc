// TODO: remove once Deno ships https://github.com/denoland/deno/pull/35733 and Telefunc drops legacy abort mode (signal unhook).
// TODO: remove once Deno ships a fix for https://github.com/denoland/deno/issues/36966 (held body).
export { holdUploadResponse }

import type { createHttpResponse, HttpResponse, runTelefunc } from '../node/server/runTelefunc.js'
import { createDeferred } from '../utils/createDeferred.js'
import { hasProp } from '../utils/hasProp.js'

type RequestInput = Parameters<typeof runTelefunc>[0]
type Bytes = Uint8Array<ArrayBuffer>

async function holdUploadResponse(
  input: RequestInput,
  run: typeof runTelefunc,
  buildResponse: typeof createHttpResponse,
): Promise<HttpResponse> {
  const { request, clientGone } = input
  if (
    hasProp(globalThis, 'Deno', 'object') &&
    !input.readable &&
    clientGone === request.signal &&
    request.headers.get('x-telefunc-request') === 'bin' &&
    (request.method === 'POST' || request.method === 'post')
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
    if (!request.body?.locked) upload.release()
    if (response.body instanceof ReadableStream) {
      // Closing the response before the upload ends can stall further reads on Deno.
      const body = response.body.pipeThrough(new TransformStream({ flush: () => over.promise }))
      return buildResponse({ ...response, body })
    }
    const httpResponse = buildResponse(response)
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
  return {
    statusCode: response.statusCode,
    headers: response.headers,
    get contentType() {
      return response.contentType
    },
    get etag() {
      return response.etag
    },
    get body() {
      unwatch()
      return response.body
    },
    pipe(writable) {
      unwatch()
      return response.pipe(writable)
    },
    getReadableWebStream() {
      unwatch()
      return response.getReadableWebStream()
    },
    getReadableNodeStream() {
      unwatch()
      return response.getReadableNodeStream()
    },
    getBody() {
      unwatch()
      return response.getBody()
    },
    err: response.err,
  }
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
          if (!done) {
            controller.enqueue(value)
            return
          }
          release()
          controller.close()
        } catch (error) {
          release()
          throw error
        }
      },
      async cancel(reason) {
        try {
          if (reader) await reader.cancel(reason)
          else await source.cancel(reason)
        } finally {
          release()
        }
      },
    },
    { highWaterMark: 0 },
  )
  return { body, release }
}
