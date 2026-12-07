export { serve, serveDurableObject, serveNode, telefunc }

import { createHttpResponse, runTelefunc, type HttpResponse } from './runTelefunc.js'
import { Telefunc } from './context/getContext.js'
import { assertUsage, assertWarning } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { isObject } from '../../utils/isObject.js'
import { createNodeHttpRequest, normalizeHeaders } from '../../utils/createNodeHttpRequest.js'
import type { Readable, Writable } from 'node:stream'
import type { IncomingMessage, ServerResponse } from 'node:http'
import { assertTelefunctions, type Telefunctions } from './runTelefunc/telefunctions.js'
import { readRequestUrl } from '../../utils/getUrlPathname.js'
import { REQUEST_KIND_HEADER, isTelefuncHttpRequest } from '../../wire-protocol/wire/requestKind.js'
import { holdUploadResponse } from '../../workarounds/denoUploadResponseHold.js'
import type { GcRegistry } from '../../utils/GcRegistry.js'
import pc from '@brillout/picocolors'

type HttpRequestResolved = {
  request: Request
  /** Node `Readable` source for the request body, when the entry adapter has one
   *  (currently: `serve/node.ts` passes its `IncomingMessage`). Downstream body
   *  consumers read it directly: the request then has no Web body.
   *  `undefined` on Web-runtime adapters (`{ request }` input from Bun / Deno / edge). */
  readable?: Readable
  context?: Telefunc.Context
  /** Signals a disconnect even if a read of the request body stays pending. */
  clientGone: AbortSignal
  /** What cleans up the values the call is passed, where the host has its own: a Durable Object's. */
  gcRegistry?: GcRegistry
  telefunctions?: Telefunctions
}

type HttpRequest<T extends Telefunctions<T> = Telefunctions> =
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
      /** Telefunctions to serve without `.telefunc.js` files: the client calls them with `createClient()`, see https://telefunc.com/nestjs */
      telefunctions?: T
    }
  | {
      /** The request object. */
      request: Request
      /** The context object, see https://telefunc.com/getContext  */
      context?: Telefunc.Context
      /** Telefunctions to serve without `.telefunc.js` files: the client calls them with `createClient()`, see https://telefunc.com/nestjs */
      telefunctions?: T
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
      /** Telefunctions to serve without `.telefunc.js` files: the client calls them with `createClient()`, see https://telefunc.com/nestjs */
      telefunctions?: T
    }

/** Get HTTP Response for a telefunction remote call HTTP Request.
 * @returns HTTP Response
 */
async function serve<T extends Telefunctions<T>>(httpRequest: HttpRequest<T>): Promise<HttpResponse> {
  assertHttpRequest(httpRequest, arguments.length)
  assertRequestSignalFlag()
  return runRequest(httpRequest)
}

/** `serve()` in a Cloudflare Durable Object, whose own `gcRegistry` cleans up the values its calls are passed. */
async function serveDurableObject(httpRequest: HttpRequest, gcRegistry: GcRegistry): Promise<HttpResponse> {
  assertHttpRequest(httpRequest, 1)
  assertRequestSignalFlag()
  return runRequest(httpRequest, { gcRegistry })
}

async function runRequest(
  httpRequest: HttpRequest,
  { response, gcRegistry }: { response?: Writable; gcRegistry?: GcRegistry } = {},
): Promise<HttpResponse> {
  const httpRequestResolved = { ...resolveHttpRequest(httpRequest, response), gcRegistry }
  try {
    const httpResponse = await holdUploadResponse(httpRequestResolved, runTelefunc, createHttpResponse)
    // An HTTP/1.1 400 response that refused an unread body cannot reuse the keep-alive socket (RFC 9112 §9.6).
    const { readable } = httpRequestResolved
    if (httpResponse.statusCode === 400 && readable && isHttp1Request(readable) && !readable.readableEnded) {
      httpResponse.headers.push(['Connection', 'close'])
    }
    return httpResponse
  } finally {
    // Past this, `httpResponse.pipe(res)` ends a streaming response's body once the client is gone.
    httpRequestResolved.unwatch?.()
  }
}

function isHttp1Request(readable: Readable & { httpVersionMajor?: number }): boolean {
  const { httpVersionMajor } = readable
  return httpVersionMajor !== undefined && httpVersionMajor < 2
}

function assertRequestSignalFlag(): void {
  const { Cloudflare } = globalThis as { Cloudflare?: { compatibilityFlags?: Record<string, boolean> } }
  // Before the telefunction answers, context.signal and onClose() rely on request.signal to detect a client
  // disconnect. Cloudflare Workers only abort that signal when enable_request_signal is enabled.
  assertWarning(
    Cloudflare?.compatibilityFlags?.enable_request_signal !== false,
    `Set your Cloudflare Worker's ${pc.code('compatibility_date')} to ${pc.code('2026-11-17')} or later (or add ${pc.code('enable_request_signal')} to ${pc.code('compatibility_flags')})`,
    { onlyOnce: true },
  )
}

/** Handles matching requests for the Node adapter and Vite's middleware. */
async function serveNode(
  req: IncomingMessage & { originalUrl?: string },
  res: ServerResponse,
  { context, telefunctions }: { context?: Telefunc.Context; telefunctions?: Telefunctions } = {},
): Promise<boolean> {
  if (res.headersSent) return true
  const url = req.originalUrl || req.url
  if (!url || !isTelefuncHttpRequest(url, req.headers[REQUEST_KIND_HEADER]) || !readRequestUrl(url)) return false

  const input = { url, method: req.method || 'GET', readable: req, headers: req.headers, telefunctions }
  const httpRequest = context ? { ...input, context } : input
  assertHttpRequest(httpRequest, 1)
  const httpResponse = await runRequest(httpRequest, { response: res })
  // Another request listener may answer while the call runs.
  if (res.headersSent) {
    httpResponse.getReadableNodeStream().destroy()
    return true
  }
  httpResponse.headers.forEach(([name, value]) => res.setHeader(name, value))
  res.statusCode = httpResponse.statusCode
  res.socket?.setNoDelay(true)
  res.flushHeaders()
  await httpResponse.pipe(res)
  return true
}

/** @deprecated `telefunc()` is deprecated, use `new Telefunc()` instead, see https://telefunc.com/Telefunc */
async function telefunc(httpRequest: HttpRequest): Promise<HttpResponse> {
  // TO-DO/next-major-release: remove
  assertWarning(false, '`telefunc()` is deprecated, use `new Telefunc()` instead, see https://telefunc.com/Telefunc', {
    onlyOnce: true,
  })
  return serve(httpRequest)
}

function resolveHttpRequest(
  httpRequest: HttpRequest,
  response?: Writable,
): HttpRequestResolved & { unwatch?: () => void } {
  if ('request' in httpRequest) {
    // A `Request` handed over as it is: its signal says its client left, as the Fetch standard has it.
    return {
      request: httpRequest.request,
      context: httpRequest.context,
      clientGone: httpRequest.request.signal,
      telefunctions: httpRequest.telefunctions,
    }
  }
  // `url` is either the full URL (e.g. `request.url`) or only its pathname (e.g. `req.originalUrl`)
  const url = readRequestUrl(httpRequest.url)
  assertUsage(url, '`serve({ url })`: argument `url` should be a valid request URL or path.')
  if ('readable' in httpRequest) {
    const { request, unwatch, clientGone } = createNodeHttpRequest({
      readable: httpRequest.readable,
      url: url.href,
      method: httpRequest.method,
      headers: new Headers(normalizeHeaders(httpRequest.headers)),
      response,
    })
    return {
      request,
      readable: httpRequest.readable,
      context: httpRequest.context,
      clientGone,
      unwatch,
      telefunctions: httpRequest.telefunctions,
    }
  }
  // Backward compat: construct a Request from primitives
  const request = new Request(url, {
    method: httpRequest.method,
    body: httpRequest.body,
    headers: normalizeHeaders(httpRequest.headers),
  })
  return {
    request,
    context: httpRequest.context,
    clientGone: request.signal,
    telefunctions: httpRequest.telefunctions,
  }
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
  } else {
    assertUsage(hasProp(httpRequest, 'url'), '`serve({ url })`: argument `url` is missing.')
    assertUsage(hasProp(httpRequest, 'url', 'string'), '`serve({ url })`: argument `url` should be a string.')
    assertUsage(hasProp(httpRequest, 'method'), '`serve({ method })`: argument `method` is missing.')
    assertUsage(hasProp(httpRequest, 'method', 'string'), '`serve({ method })`: argument `method` should be a string.')
    assertUsage(hasReadable || hasProp(httpRequest, 'body'), '`serve({ body })`: argument `body` is missing.')
    assertUsage(hasProp(httpRequest, 'headers'), '`serve({ headers })`: argument `headers` is missing.')
    assertUsage(
      hasReadable || hasProp(httpRequest, 'body', 'string'),
      '`serve({ body })`: argument `body` should be a string. Make sure `body` is the HTTP body string of the request. Note that with some server frameworks, such as Express.js, a server middleware is needed to parse the HTTP body of `Content-Type: text/plain` requests.',
    )
  }
  assertUsage(
    !hasProp(httpRequest, 'context') || hasProp(httpRequest, 'context', 'object'),
    '`serve({ context })`: argument `context` should be an object.',
  )
  if (hasProp(httpRequest, 'telefunctions') && httpRequest.telefunctions !== undefined) {
    assertTelefunctions(httpRequest.telefunctions)
  }
  const allowedKeys = hasRequest
    ? ['request', 'context', 'telefunctions']
    : hasReadable
      ? ['url', 'method', 'readable', 'headers', 'context', 'telefunctions']
      : ['url', 'method', 'body', 'headers', 'context', 'telefunctions']
  Object.keys(httpRequest).forEach((key) => {
    assertUsage(allowedKeys.includes(key), '`serve({ ' + key + ' })`: Unknown argument `' + key + '`.')
  })
  // We further assert the `httpRequest` in `./runTelefunc/parseHttpRequest.ts`
}
