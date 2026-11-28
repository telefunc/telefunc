// TODO: remove once Deno ships https://github.com/denoland/deno/pull/35733 and Telefunc drops legacy abort mode (signal unhook).
// TODO: remove once Deno ships a fix for https://github.com/denoland/deno/issues/36966 (held body).
export { holdUploadResponse }

import type { runTelefunc } from '../node/server/runTelefunc.js'
import { createDeferred } from '../utils/createDeferred.js'
import { hasProp } from '../utils/hasProp.js'

type RequestInput = Parameters<typeof runTelefunc>[0]
type ResponseParts = Awaited<ReturnType<typeof runTelefunc>>
type Bytes = Uint8Array<ArrayBuffer>

function holdUploadResponse(input: RequestInput, run: typeof runTelefunc): Promise<ResponseParts> {
  if (!hasProp(globalThis, 'Deno', 'object') || input.readable) return run(input)
  const { request, clientGone } = input
  if (clientGone !== request.signal || request.headers.get('x-telefunc-request') !== 'bin') return run(input)
  if (request.method !== 'POST' && request.method !== 'post') return run(input)
  const source = request.body
  if (!source || source.locked) return run(input)
  return runWithUploadHold(input, source, run)
}

async function runWithUploadHold(
  input: RequestInput,
  source: ReadableStream<Bytes>,
  run: typeof runTelefunc,
): Promise<ResponseParts> {
  const { clientGone } = input
  const gone = new AbortController()
  const over = createDeferred<void>()
  const unwatch = () => clientGone.removeEventListener('abort', abort)
  const upload = observeUpload(source, () => {
    unwatch()
    over.resolve()
  })
  function abort() {
    gone.abort(clientGone.reason)
    upload.release()
  }
  if (clientGone.aborted) abort()
  else clientGone.addEventListener('abort', abort, { once: true })

  try {
    const init = { body: upload.body, duplex: 'half' as const }
    const request = new Request(input.request, init)
    const response = await run({ ...input, request, clientGone: gone.signal })
    // A refused upload can be left unread or released after its metadata length.
    if (!request.body?.locked) upload.release()
    if (response.body instanceof ReadableStream) {
      // Closing the response before the upload ends can stall further reads on Deno.
      return { ...response, body: response.body.pipeThrough(new TransformStream({ flush: () => over.promise })) }
    }
    // A text reply lets clients attach channels while the upload is still open.
    unwatch()
    return response
  } catch (error) {
    upload.release()
    throw error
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
