export { createNodeHttpRequest, normalizeHeaders }

import type { EventEmitter } from 'node:events'
import type { Readable, Writable } from 'node:stream'
import { assertIsNotBrowser } from './assertIsNotBrowser.js'
assertIsNotBrowser()

type HeadersInput = Record<string, string | string[] | undefined> | [string, string][] | Headers

/**
 * The Web `Request` of a Node request, and a signal that says its client left.
 *
 * The `Request` has the URL, method and headers but no body, so it needs no `duplex: 'half'`: Telefunc reads the body
 * from `readable` itself, which costs less per chunk than a Web stream over it.
 *
 * `request.signal` aborts once the client leaves before `response` ends, mid-body included (without `response`: once
 * the socket closes, until `unwatch()`). `clientGone` aborts with it, and also once the socket closes before the body's
 * end, even after the response ended: a call that answered can still read its upload.
 */
function createNodeHttpRequest({
  readable,
  url,
  method,
  headers,
  response,
}: {
  readable: Readable
  url: string
  method: string
  headers: Headers
  response?: Writable
}): { request: Request; unwatch: () => void; clientGone: AbortSignal } {
  // A body error before its reader listens would otherwise crash the process.
  readable.on('error', ignoreError)
  const abortController = new AbortController()
  const gone = new AbortController()
  // Register before Request so its abort listeners see that the client is gone.
  abortController.signal.addEventListener('abort', () => gone.abort(abortController.signal.reason), { once: true })
  // `readableAborted`: the body closed before its end.
  readable.once('close', () => {
    if (readable.readableAborted) abortController.abort(readable.errored ?? undefined)
  })
  const request = new Request(url, { method, headers, signal: abortController.signal })
  // A disconnect after the body was read shows on the response, else on `req.socket`, which HTTP/1 keep-alive reuses.
  let unwatch = () => {}
  const socket = (readable as { socket?: EventEmitter | null }).socket
  if (response) {
    response.once('close', () => {
      if (!response.writableEnded) abortController.abort()
    })
  } else if (socket) {
    const abort = () => abortController.abort()
    socket.once('close', abort)
    unwatch = () => socket.off('close', abort)
  }
  if (socket && !readable.readableEnded) {
    const left = () => gone.abort()
    socket.once('close', left)
    readable.once('end', () => socket.off('close', left))
  }
  return { request, unwatch, clientGone: gone.signal }
}

function ignoreError(): void {}

function normalizeHeaders(headers: HeadersInput): [string, string][] {
  // HTTP/2 puts `:method`, `:path`, `:authority`, `:scheme`, `:status` into `req.headers`.
  // The Web Headers constructor rejects any name starting with `:`, so drop them — the
  // request's method and URL are passed via separate params already.
  if (Array.isArray(headers)) return headers.filter(([k]) => k.charCodeAt(0) !== 58 /* ':' */)
  // A `Headers` object (e.g. `request.headers`) has no own properties for `Object.entries()` to list, so iterate it
  // instead — checking `Symbol.iterator` rather than `instanceof Headers` also covers `Headers` polyfills.
  if (Symbol.iterator in headers) return Array.from(headers)
  const pairs: [string, string][] = []
  for (const [key, value] of Object.entries(headers)) {
    if (value === undefined) continue
    if (key.charCodeAt(0) === 58 /* ':' */) continue
    if (Array.isArray(value)) {
      for (const v of value) pairs.push([key, v])
    } else {
      pairs.push([key, value])
    }
  }
  return pairs
}
