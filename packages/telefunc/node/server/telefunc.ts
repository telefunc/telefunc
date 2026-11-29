export { serve, serveNode, telefunc }

import { runTelefunc, HttpResponse } from './runTelefunc.js'
import { Telefunc } from './context/getContext.js'
import { assertUsage, assertWarning } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { isObject } from '../../utils/isObject.js'
import { nodeReadableToWebRequest, normalizeHeaders } from '../../utils/nodeReadableToWebRequest.js'
import type { Readable, Writable } from 'node:stream'

type HttpRequestResolved = {
  request: Request
  /** Node `Readable` source for the request body, when the entry adapter has one
   *  (currently: `serve/node.ts` passes its `IncomingMessage`). Downstream body
   *  consumers prefer this over `request.body` to skip Node's webstreams overhead.
   *  `undefined` on Web-runtime adapters (`{ request }` input from Bun / Deno / edge). */
  readable?: Readable
  context?: Telefunc.Context
}

type HttpRequest =
  | {
      /** The URL of the HTTP Request */
      url: string
      /** The method of the HTTP Request ('GET', 'POST', ...) */
      method: string
      /** The body of HTTP Request. */
      body: string
      /** The HTTP request headers */
      headers: Record<string, string | string[] | undefined> | [string, string][] | Headers
      /** The context object, see https://telefunc.com/getContext  */
      context?: Telefunc.Context
    }
  | {
      /** The request object. */
      request: Request
      /** The context object, see https://telefunc.com/getContext  */
      context?: Telefunc.Context
    }
  | {
      /** The URL of the HTTP Request */
      url: string
      /** The method of the HTTP Request ('GET', 'POST', ...) */
      method: string
      /** The Node.js `req` readable stream. */
      readable: Readable
      /** The HTTP request headers */
      headers: Record<string, string | string[] | undefined> | [string, string][] | Headers
      /** The context object, see https://telefunc.com/getContext  */
      context?: Telefunc.Context
    }

/** Get HTTP Response for a telefunction remote call HTTP Request.
 * @returns HTTP Response
 */
async function serve(httpRequest: HttpRequest): Promise<HttpResponse> {
  assertHttpRequest(httpRequest, arguments.length)
  assertRequestSignalFlag()
  const httpRequestResolved = await resolveHttpRequest(httpRequest)
  try {
    return await runTelefunc(httpRequestResolved)
  } finally {
    // Past this, `httpResponse.pipe(res)` ends a streaming response's body once the client is gone.
    httpRequestResolved.unwatch?.()
  }
}

/** Without the flag a Worker's `request.signal` never aborts, and nothing else tells a telefunction that hasn't answered. */
function assertRequestSignalFlag(): void {
  const { Cloudflare } = globalThis as { Cloudflare?: { compatibilityFlags?: Record<string, boolean> } }
  assertWarning(
    Cloudflare?.compatibilityFlags?.enable_request_signal !== false,
    'On this Cloudflare Worker, `context.signal` and `context.onClose()` miss client disconnects before the telefunction answers. In Wrangler, set `compatibility_date` to `2026-11-17` or later. To keep an earlier date, add `enable_request_signal` to `compatibility_flags`. Remove `disable_request_signal` if set. See https://developers.cloudflare.com/workers/configuration/compatibility-flags/#enable-requestsignal-for-incoming-requests',
    { onlyOnce: true },
  )
}

/** `serve()` for adapters holding the Node.js `res`, so that a client disconnect aborts `request.signal`. */
async function serveNode(
  httpRequest: Extract<HttpRequest, { readable: Readable }>,
  response: Writable,
): Promise<HttpResponse> {
  assertHttpRequest(httpRequest, 1)
  const httpRequestResolved = await resolveHttpRequest(httpRequest, response)
  const httpResponse = await runTelefunc(httpRequestResolved)
  return httpResponse
}

/** @deprecated `telefunc()` is deprecated, use `new Telefunc()` instead, see https://telefunc.com/Telefunc */
async function telefunc(httpRequest: HttpRequest): Promise<HttpResponse> {
  // TO-DO/next-major-release: remove
  assertWarning(false, '`telefunc()` is deprecated, use `new Telefunc()` instead, see https://telefunc.com/Telefunc', {
    onlyOnce: true,
  })
  return serve(httpRequest)
}

async function resolveHttpRequest(
  httpRequest: HttpRequest,
  response?: Writable,
): Promise<HttpRequestResolved & { unwatch?: () => void }> {
  if ('request' in httpRequest) {
    return { request: httpRequest.request, context: httpRequest.context }
  }
  // `url` is either the full URL (e.g. `request.url`) or only its pathname (e.g. `req.originalUrl`)
  const url = new URL(httpRequest.url, 'http://localhost').href
  if ('readable' in httpRequest) {
    const { request, unwatch } = await nodeReadableToWebRequest(
      httpRequest.readable,
      url,
      httpRequest.method,
      httpRequest.headers,
      response,
    )
    return { request, readable: httpRequest.readable, context: httpRequest.context, unwatch }
  }
  // Backward compat: construct a Request from primitives
  const request = new Request(url, {
    method: httpRequest.method,
    body: httpRequest.body,
    headers: normalizeHeaders(httpRequest.headers),
  })
  return { request, context: httpRequest.context }
}

function assertHttpRequest(httpRequest: unknown, numberOfArguments: number) {
  assertUsage(numberOfArguments === 1, '`serve()`: all arguments should be passed as a single argument object.')
  assertUsage(httpRequest, '`serve(httpRequest)`: argument `httpRequest` is missing.')
  assertUsage(isObject(httpRequest), '`serve(httpRequest)`: argument `httpRequest` should be an object.')
  const hasRequest = hasProp(httpRequest, 'request')
  const hasReadable = hasProp(httpRequest, 'readable')
  if (hasRequest) {
    assertUsage(
      httpRequest.request instanceof Request,
      '`serve({ request })`: argument `request` should be a Web Request object.',
    )
  } else if (hasReadable) {
    assertUsage(hasProp(httpRequest, 'url'), '`serve({ url })`: argument `url` is missing.')
    assertUsage(hasProp(httpRequest, 'url', 'string'), '`serve({ url })`: argument `url` should be a string.')
    assertUsage(hasProp(httpRequest, 'method'), '`serve({ method })`: argument `method` is missing.')
    assertUsage(hasProp(httpRequest, 'method', 'string'), '`serve({ method })`: argument `method` should be a string.')
    assertUsage(hasProp(httpRequest, 'headers'), '`serve({ headers })`: argument `headers` is missing.')
  } else {
    assertUsage(hasProp(httpRequest, 'url'), '`serve({ url })`: argument `url` is missing.')
    assertUsage(hasProp(httpRequest, 'url', 'string'), '`serve({ url })`: argument `url` should be a string.')
    assertUsage(hasProp(httpRequest, 'method'), '`serve({ method })`: argument `method` is missing.')
    assertUsage(hasProp(httpRequest, 'method', 'string'), '`serve({ method })`: argument `method` should be a string.')
    assertUsage(hasProp(httpRequest, 'body'), '`serve({ body })`: argument `body` is missing.')
    assertUsage(hasProp(httpRequest, 'headers'), '`serve({ headers })`: argument `headers` is missing.')
    assertUsage(
      hasProp(httpRequest, 'body', 'string'),
      '`serve({ body })`: argument `body` should be a string. Make sure `body` is the HTTP body string of the request. Note that with some server frameworks, such as Express.js, a server middleware is needed to parse the HTTP body of `Content-Type: text/plain` requests.',
    )
  }
  assertUsage(
    !('context' in httpRequest) || hasProp(httpRequest, 'context', 'object'),
    '`serve({ context })`: argument `context` should be an object.',
  )
  const allowedKeys = hasRequest
    ? ['request', 'context']
    : hasReadable
      ? ['url', 'method', 'readable', 'headers', 'context']
      : ['url', 'method', 'body', 'headers', 'context']
  Object.keys(httpRequest).forEach((key) => {
    assertUsage(allowedKeys.includes(key), '`serve({ ' + key + ' })`: Unknown argument `' + key + '`.')
  })
  // We further assert the `httpRequest` in `./runTelefunc/parseHttpRequest.ts`
}
