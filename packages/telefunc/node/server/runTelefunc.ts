export { createHttpResponse, runTelefunc }
export type { HttpResponse }

import { assert, assertUsage, assertWarning } from '../../utils/assert.js'
import { refusalContentType, type RefusalContentType } from '../../wire-protocol/refusal.js'
import { isProduction } from '../../utils/isProduction.js'
import { objectAssign } from '../../utils/objectAssign.js'
import { hasProp } from '../../utils/hasProp.js'
import type { Context } from './context/context.js'
import { REQUEST_CONTEXT } from './context/requestContext.js'
import { applyViteBuildConfig } from './runTelefunc/loadTelefuncFilesUsingVite.js'
import { getViteDevServer } from './globalContext.js'
import { parseHttpRequest } from './runTelefunc/parseHttpRequest.js'
// import { getEtag } from './runTelefunc/getEtag.js'
import { executeTelefunction } from './runTelefunc/executeTelefunction.js'
import { serializeTelefunctionResult } from './runTelefunc/serializeTelefunctionResult.js'
import { handleTelefunctionBug } from './runTelefunc/validateTelefunctionError.js'
import { handleError } from './runTelefunc/handleError.js'
import { applyShield } from './runTelefunc/applyShield.js'
import { isPromise } from '../../utils/isPromise.js'
import { findTelefunction } from './runTelefunc/findTelefunction.js'
import { textEncoder } from '../../wire-protocol/wire/envelope.js'
import { resolveReturnShields } from './shield.js'
import { config, getServerConfig } from './serverConfig.js'
import { isShieldValidationError } from '../../shared/ShieldValidationError.js'
import type { Readable as StreamReadableNode, Writable as StreamWritableNode } from 'node:stream'
import { getStreamNodeModule, loadStreamNodeModuleOnce } from '../../utils/loadStreamNodeModule.js'
import {
  STATUS_CODE_THROW_ABORT,
  STATUS_CODE_SHIELD_VALIDATION_ERROR,
  STATUS_BODY_SHIELD_VALIDATION_ERROR,
  STATUS_CODE_INTERNAL_SERVER_ERROR,
  STATUS_BODY_INTERNAL_SERVER_ERROR,
  STATUS_CODE_MALFORMED_REQUEST,
  STATUS_CODE_TOO_LARGE,
  STATUS_BODY_MALFORMED_REQUEST,
  STATUS_CODE_SUCCESS,
} from '../../shared/constants.js'
import { STREAM_TRANSPORT } from '../../wire-protocol/constants.js'
import { createRequestContext, type RequestContext } from './context/requestContext.js'
import { getChannelMux } from '../../wire-protocol/channel/server/ChannelMux.js'
import type { GcRegistry } from '../../utils/GcRegistry.js'
import type { Telefunctions } from './runTelefunc/telefunctions.js'

type StreamWritableWeb = WritableStream
type StreamReadableWeb = ReadableStream

/** The HTTP Response of a telefunction remote call HTTP Request */
type HttpResponse = {
  /** HTTP Response Status Code */
  statusCode: 200 | 400 | 403 | 409 | 413 | 422 | 500
  /** HTTP Response Body (only for non-streaming responses, throws for streaming — use `pipe()` or `getReadableWebStream()` instead) */
  body: string
  /** HTTP Response Headers */
  headers: [string, string][]
  /** Pipe the response body to a Node.js or Web writable stream. The returned
   *  promise resolves once the body has been fully written (for streaming
   *  responses, that's when the underlying stream closes), so callers can
   *  hold their handler open until the response is genuinely finished. */
  pipe: (writable: StreamWritableWeb | StreamWritableNode) => Promise<void>
  /** Get the response body as a Web ReadableStream */
  getReadableWebStream: () => StreamReadableWeb
  /** Get the response body as a Node.js Readable stream */
  getReadableNodeStream: () => StreamReadableNode
  /** Get the full response body as a string (awaits streaming if needed) */
  getBody: () => Promise<string>
  /** @deprecated Use `headers` instead */
  contentType: ContentType
  /** @deprecated Unused, always null */
  etag: string | null
  /** Error thrown by your telefunction */
  err?: unknown
}

type ContentType = 'text/plain' | 'application/octet-stream' | 'text/event-stream' | RefusalContentType
/** A response body is either a literal string or a concrete stream of the
 *  matching runtime (Node `Readable` when the adapter passed a Node
 *  `IncomingMessage`, Web `ReadableStream` otherwise). Producers commit to one
 *  at construction — `useNodeStream` flows down from `runTelefunc_` to both SSE
 *  and binary-inline — so consumers can pipe natively without a webstreams
 *  middleman on the hot path. */
type ResponseBody = string | StreamReadableNode | ReadableStream<Uint8Array<ArrayBuffer>>

/** What a response is made of, as the call ends. */
type HttpResponseParts = {
  statusCode: HttpResponse['statusCode']
  contentType: ContentType
  headers: [string, string][]
  body: ResponseBody
  /** Settles once the rest of the upload is read off, where the request closed with the answer. */
  uploadOver?: Promise<void>
  err?: unknown
}

/** `endAfter`: the response's web stream ends once it settles. */
function createHttpResponse(
  { statusCode, contentType, headers, body: responseBody, err }: HttpResponseParts,
  endAfter?: Promise<void>,
): HttpResponse {
  return {
    statusCode,
    headers: [...headers, ['Content-Type', contentType]],
    get contentType() {
      // TO-DO/next-major-release: remove
      assertWarning(
        false,
        'httpResponse.contentType is deprecated, use httpResponse.headers instead — https://telefunc.com/serve',
        {
          onlyOnce: true,
        },
      )
      return contentType
    },
    get etag() {
      // TO-DO/next-major-release: remove
      assertWarning(false, 'httpResponse.etag is deprecated and unused.', { onlyOnce: true })
      return null
    },
    get body() {
      assertUsage(
        typeof responseBody === 'string',
        "httpResponse.body can't be used for streaming responses. Use httpResponse.pipe() or httpResponse.getReadableWebStream() instead.",
      )
      return responseBody
    },
    pipe(writable: StreamWritableWeb | StreamWritableNode): Promise<void> {
      if (isStreamWritableWeb(writable)) return pipeToStreamWritableWeb(responseBody, writable)
      if (isStreamWritableNode(writable)) return pipeToStreamWritableNode(responseBody, writable)
      assertUsage(
        false,
        "The argument `writable` passed to `httpResponse.pipe(writable)` doesn't seem to be a Web WritableStream nor a Node.js Writable.",
      )
    },
    getReadableWebStream() {
      const stream = getStreamReadableWeb(responseBody)
      if (!endAfter) return stream
      return stream.pipeThrough(new TransformStream({ flush: () => endAfter }))
    },
    getReadableNodeStream() {
      return getStreamReadableNode(responseBody)
    },
    async getBody() {
      const body = responseBody
      if (typeof body === 'string') return body
      const decoder = new TextDecoder()
      let text = ''
      if (!(body instanceof ReadableStream)) {
        for await (const chunk of body) text += decoder.decode(chunk, { stream: true })
        return text + decoder.decode()
      }
      const reader = body.getReader()
      try {
        while (true) {
          const { done, value } = await reader.read()
          if (done) return text + decoder.decode()
          text += decoder.decode(value, { stream: true })
        }
      } catch (err) {
        await reader.cancel(err).catch(() => {})
        throw err
      } finally {
        reader.releaseLock()
      }
    },
    err,
  }
}

function isStreamWritableWeb(writable: unknown): writable is StreamWritableWeb {
  return typeof WritableStream !== 'undefined' && writable instanceof WritableStream
}

function isStreamWritableNode(writable: unknown): writable is StreamWritableNode {
  return hasProp(writable, 'write', 'function')
}

async function pipeToStreamWritableWeb(responseBody: ResponseBody, writable: StreamWritableWeb): Promise<void> {
  try {
    if (typeof responseBody === 'string') {
      const writer = writable.getWriter()
      await writer.write(textEncoder.encode(responseBody))
      await writer.close()
      return
    }
    // Body is typically a Web `ReadableStream` here (Web-adapter producer);
    // fall back to `Readable.toWeb` for the cross-runtime case where a Node
    // `Readable` body is piped to a Web `WritableStream`.
    if (responseBody instanceof ReadableStream) return void (await responseBody.pipeTo(writable))
    const { Readable } = getStreamNodeModule()
    await Readable.toWeb(responseBody).pipeTo(writable)
  } catch (err) {
    handleError(err)
  }
}

async function pipeToStreamWritableNode(responseBody: ResponseBody, writable: StreamWritableNode): Promise<void> {
  try {
    const { Readable, pipeline, finished } = getStreamNodeModule()
    if (typeof responseBody === 'string') {
      // Unlike `end()`'s callback, settles when the client disconnects, and observes the destination's `error` event.
      const done = finished(writable, { readable: false, cleanup: true })
      writable.end(responseBody)
      await done
      return
    }
    // Body is typically a Node `Readable` here (Node-adapter producer); fall
    // back to `Readable.fromWeb` for the cross-runtime case where a Web body
    // is piped to a Node `Writable`.
    const readable =
      responseBody instanceof ReadableStream
        ? Readable.fromWeb(responseBody as import('stream/web').ReadableStream)
        : responseBody
    await pipeline(readable, writable)
  } catch (error) {
    handleError(error)
  }
}

function getStreamReadableWeb(responseBody: ResponseBody): StreamReadableWeb {
  if (typeof responseBody === 'string') {
    return new ReadableStream({
      start(controller) {
        controller.enqueue(textEncoder.encode(responseBody))
        controller.close()
      },
    })
  }
  if (responseBody instanceof ReadableStream) return responseBody
  const { Readable } = getStreamNodeModule()
  return Readable.toWeb(responseBody) as ReadableStream<Uint8Array<ArrayBuffer>>
}

function getStreamReadableNode(responseBody: ResponseBody): StreamReadableNode {
  const { Readable } = getStreamNodeModule()
  if (typeof responseBody === 'string') return Readable.from(responseBody)
  if (responseBody instanceof ReadableStream) {
    return Readable.fromWeb(responseBody as import('stream/web').ReadableStream)
  }
  return responseBody
}

const shieldValidationError = {
  statusCode: STATUS_CODE_SHIELD_VALIDATION_ERROR,
  body: STATUS_BODY_SHIELD_VALIDATION_ERROR,
  contentType: 'text/plain' as const,
  headers: [] as [string, string][],
} as const

// HTTP Response for:
// - User's telefunction threw an error that isn't `Abort()` (i.e. the telefunction has a bug).
// - The `.telefunc.js` file exports a non-function value.
// - The Telefunc code threw an error (i.e. Telefunc has a bug).
const serverError = {
  statusCode: STATUS_CODE_INTERNAL_SERVER_ERROR,
  body: STATUS_BODY_INTERNAL_SERVER_ERROR,
  contentType: 'text/plain' as const,
  headers: [] as [string, string][],
} as const

// HTTP Response for:
// - Some non-telefunc client makes a malformed HTTP request.
// - The telefunction couldn't be found.
const malformedRequest = {
  statusCode: STATUS_CODE_MALFORMED_REQUEST,
  body: STATUS_BODY_MALFORMED_REQUEST,
  contentType: 'text/plain' as const,
  headers: [] as [string, string][],
} as const

async function runTelefunc(httpRequestResolved: Parameters<typeof runTelefunc_>[0]): Promise<HttpResponseParts> {
  // Eagerly load `node:stream` so all downstream code (`createPushReadable`,
  // pipe/get helpers, `getStreamReadableNode`) can read it synchronously.
  // No-op on subsequent calls and a silent no-op on Workers (load fails,
  // sync access guarded by `useNodeStream`).
  await loadStreamNodeModuleOnce()
  const requestContext = createRequestContext(httpRequestResolved.request)
  let response: HttpResponseParts | undefined
  try {
    response = await runTelefunc_(httpRequestResolved, requestContext)
  } catch (err: unknown) {
    handleTelefunctionBug(err)
    response = { ...serverError, err }
  } finally {
    // A call that answers without a value ends the live values it was passed as arguments.
    if (response?.statusCode !== STATUS_CODE_SUCCESS) requestContext.markCallFailed()
    // However the call ended: what its response still sends, a stream or a channel, holds the request from here on.
    requestContext.markComplete()
  }
  return { ...response, uploadOver: requestContext.uploadOver }
}

async function runTelefunc_(
  {
    request,
    readable,
    context,
    clientGone,
    gcRegistry,
    telefunctions,
  }: {
    request: Request
    readable?: StreamReadableNode
    context: Context
    clientGone: AbortSignal
    gcRegistry?: GcRegistry
    telefunctions?: Telefunctions
  },
  requestContext: RequestContext,
): Promise<HttpResponseParts> {
  const runContext = { requestContext }

  // In runnable Vite dev, settings live in this process; with `config.telefuncFiles`, there is no Vite build.
  if (!getViteDevServer() && !config.telefuncFiles) {
    await applyViteBuildConfig()
  }

  {
    // TO-DO/eventually: remove? Since `serverConfig` is global I don't think we need to set it to `runContext`, see for example https://github.com/telefunc/telefunc/commit/5e3367d2d463b72e805e75ddfc68ef7f177a35c0
    const serverConfig = getServerConfig()
    objectAssign(runContext, {
      request,
      readable,
      clientGone,
      gcRegistry,
      telefunctions,
      serverConfig,
      appRootDir: serverConfig.root,
    })
  }

  {
    const logMalformedRequests = !isProduction() /* || process.env.DEBUG.includes('telefunc') */
    objectAssign(runContext, { logMalformedRequests })
  }

  objectAssign(runContext, { context: { ...context, [REQUEST_CONTEXT]: requestContext } })
  {
    const parsed = await parseHttpRequest(runContext)
    if (parsed.isMalformedRequest) {
      const { refusal } = parsed
      if (refusal?.kind === 'tooLarge') {
        return { statusCode: STATUS_CODE_TOO_LARGE, body: refusal.body, contentType: 'text/plain', headers: [] }
      }
      const contentType = refusal ? refusalContentType(refusal) : malformedRequest.contentType
      return { ...malformedRequest, contentType }
    }
    if (parsed.isChannelRequest) {
      return parsed.channelResponse
    }
    const { telefuncFilePath, telefunctionName } = parsed
    objectAssign(runContext, {
      telefuncFilePath,
      telefunctionName,
      resolveRequest: parsed.resolveRequest,
      wants: parsed.wants,
    })
  }

  {
    const telefunction = await findTelefunction(runContext)
    if (!telefunction) {
      return { ...malformedRequest }
    }
    objectAssign(runContext, { telefunction })
  }

  // Transform and revive the preserved envelope only after the target module has registered its
  // request types. Per-value contexts also carry the telefunction's shield validators.
  {
    const resolved = runContext.resolveRequest(runContext.telefunction)
    if (resolved.isMalformedRequest) {
      return { ...malformedRequest }
    }
    const { telefunctionArgs, streamTransport, requestExtensions } = resolved
    objectAssign(runContext, { telefunctionArgs, streamTransport, requestExtensions })
  }

  {
    const shieldedOrPromise = applyShield(runContext)
    const shielded = isPromise(shieldedOrPromise) ? await shieldedOrPromise : shieldedOrPromise
    objectAssign(runContext, { isValidRequest: shielded.isValidRequest })
    if (!shielded.isValidRequest) {
      objectAssign(runContext, {
        telefunctionAborted: true,
        telefunctionReturn: undefined,
      })
      return { ...shieldValidationError }
    }
    objectAssign(runContext, { telefunctionArgs: shielded.parsedArgs, handler: shielded.handler })
  }

  // Each subscription the page made before this call is in effect, or its broadcast ended, before the telefunction runs.
  if (runContext.wants) await getChannelMux().applyCallWants(request, runContext.wants)

  {
    assert(runContext.isValidRequest)
    const { telefunctionReturn, telefunctionAborted, telefunctionHasErrored, telefunctionTopLevelError } =
      await executeTelefunction(runContext)
    objectAssign(runContext, {
      telefunctionReturn,
      telefunctionHasErrored,
      telefunctionAborted,
      telefunctionTopLevelError,
    })
  }

  // Resolve return shields into per-value bindings; serialization picks them up via the replacer context.
  if (!runContext.telefunctionHasErrored) {
    objectAssign(runContext, {
      valueShields: resolveReturnShields(runContext.telefunctionReturn, runContext.telefunction),
    })
  }

  if (runContext.telefunctionHasErrored) {
    if (isShieldValidationError(runContext.telefunctionTopLevelError)) {
      return { ...shieldValidationError }
    }
    throw runContext.telefunctionTopLevelError
  }

  {
    objectAssign(runContext, { useNodeStream: readable !== undefined })
    const result = serializeTelefunctionResult(runContext)

    if (result.type === 'streaming') {
      const contentType =
        result.streamTransport === STREAM_TRANSPORT.SSE_INLINE ? 'text/event-stream' : 'application/octet-stream'
      return {
        statusCode: runContext.telefunctionAborted ? STATUS_CODE_THROW_ABORT : STATUS_CODE_SUCCESS,
        contentType,
        headers: [
          ['Cache-Control', 'no-cache, no-transform'],
          ['X-Accel-Buffering', 'no'],
        ],
        body: result.body,
      }
    }

    objectAssign(runContext, { httpResponseBody: result.body })
  }

  return {
    statusCode: runContext.telefunctionAborted ? STATUS_CODE_THROW_ABORT : STATUS_CODE_SUCCESS,
    contentType: 'text/plain',
    headers: [],
    body: runContext.httpResponseBody,
  }
}
