export { readAnswer, asksLater, endOfWire, telefuncEndOf }
export type { ExpectedAnswer, HttpAnswer, TransportEnd }

import { REFUSAL_MEDIA_TYPE, parseRefusal, parseWireEnd } from '../../refusal.js'

/** A MIME type's `type/subtype`, each an HTTP token, with the whitespace around it, up to its parameters. */
const MIME_ESSENCE = /^[\t\n\r ]*([-!#$%&'*+.^_`|~0-9A-Za-z]+\/[-!#$%&'*+.^_`|~0-9A-Za-z]+)[\t\n\r ]*(?:;|$)/

/** The spaces and tabs at either end of a header value, which Fetch strips (unlike `trim()`, no other whitespace). */
const OUTER_SPACES_AND_TABS = /^[\t ]+|[\t ]+$/g

/** A `Retry-After` in seconds rather than a date. */
const DELAY_SECONDS = /^\d+$/

/** What the answer to a request of the page's SSE transport means. */
type HttpAnswer =
  | { tag: 'expected' }
  /** The server runs another `WIRE_VERSION`, as Telefunc's own refusal of kind `reload` says. */
  | { tag: 'otherWireVersion' }
  /** Telefunc's own refusals (`refusal.ts`), read at the headers: the server no longer has the request's wire, a loss
   *  (an end it decided rides the wire's own end, and the page's reopen meets the end it kept); it doesn't serve the
   *  page's SSE requests so. */
  | { tag: 'retry'; reason: string }
  | { tag: 'route'; reason: string }
  /** A 413: something in front refused the request for its size (a proxy's limit on a request's body), so a smaller one
   *  may pass. `answer` and `retryAfterMs` as for `refused` (RFC 9110, section 15.5.14: a 413 may ask to wait). */
  | { tag: 'tooLarge'; answer: string; retryAfterMs: number }
  /** Anything else: `answer` names its status and type, `retryAfterMs` is the wait its `Retry-After` asks for. */
  | { tag: 'refused'; status: number; answer: string; retryAfterMs: number }

/** Why a transport's wire closed. */
type TransportEnd =
  /** The wire was lost; `reason` is Telefunc's own (`retry`). `unopened`: a WebSocket
   *  that ended before it opened. */
  | { kind: 'lost'; reason?: string; unopened?: boolean }
  /** The server answered the wire's opening with something that isn't a wire. */
  | { kind: 'open-refused'; reason: string; retryAfterMs: number }
  /** A request carrying what the page sent was refused with `answer` (see `onTransportRefused`). */
  | { kind: 'payload-refused'; answer: string; retryAfterMs: number }
  /** Telefunc ended `channel` for `cause`: that channel ends with the cause's error, and
   *  the wire is lost. */
  | { kind: 'frame-refused'; channel: number; cause: number }
  /** Telefunc ended the page's session for `cause`: every channel ends with the cause's error. */
  | { kind: 'session-ended'; cause: number }
  /** The server runs another `WIRE_VERSION`. */
  | { kind: 'wrong-wire-version' }
  /** Telefunc doesn't serve the page's SSE requests (`route`): the page leaves SSE for
   *  this connection. */
  | { kind: 'sse-routed-away'; reason: string }

/** What a request expects: a WebSocket's upload an HTTP 200 (`'200'`), an SSE POST any 2xx
 *  (`'ok'`), and the SSE downlink a 200 event stream (`'event-stream'`). */
type ExpectedAnswer = 'event-stream' | 'ok' | '200'

function readAnswer(response: Response, expects: ExpectedAnswer): HttpAnswer {
  const type = mimeTypeOf(response)
  if (isExpected(response, expects, type?.essence)) return { tag: 'expected' }
  if (type?.essence === REFUSAL_MEDIA_TYPE) return readRefusal(response.status, type.value)
  const { status } = response
  const answer = describeAnswer(response, status)
  const retryAfterMs = retryAfterMsOf(response)
  if (status === 413) return { tag: 'tooLarge', answer, retryAfterMs }
  return { tag: 'refused', status, answer, retryAfterMs }
}

function isExpected(response: Response, expects: ExpectedAnswer, essence: string | undefined): boolean {
  if (expects === 'ok') return response.ok
  if (response.status !== 200) return false
  if (expects === '200') return true
  return essence === 'text/event-stream' && response.body !== null
}

/** Why a wire ends whose request Telefunc refused with `answer`, one of its own refusals (`refusal.ts`); undefined for
 *  any other answer. */
function telefuncEndOf(answer: HttpAnswer | null | 'left'): TransportEnd | undefined {
  if (answer === null || answer === 'left') return undefined
  if (answer.tag === 'otherWireVersion') return { kind: 'wrong-wire-version' }
  if (answer.tag === 'retry') return { kind: 'lost', reason: answer.reason }
  if (answer.tag === 'route') return { kind: 'sse-routed-away', reason: answer.reason }
  return undefined
}

/** The end the server decided for a wire, as the wire's own end carries it (a WebSocket's close reason, the event
 *  stream's last event: `refusal.ts`'s `wireEnd`). Undefined for anything the server doesn't write so, such as a reason
 *  cut short, and the wire ends as a loss, which the server's kept end answers at the page's reopen. */
function endOfWire(value: string): TransportEnd | undefined {
  const end = parseWireEnd(value)
  if (end === null) return undefined
  if (end.channel === undefined) return { kind: 'session-ended', cause: end.cause }
  return { kind: 'frame-refused', channel: end.channel, cause: end.cause }
}

/** Whether a refusal asks the page to come back later rather than refusing what it sent (RFC 9110 sections 15.5.9 and
 *  15.6, RFC 8470 section 5.2, RFC 6585 section 4): a 408, 425, 429 or 5xx. Such an answer is a loss, judged by the time
 *  the data waits (`WireLifecycle.endStalled`) and never by its count. */
function asksLater(status: number): boolean {
  return status === 408 || status === 425 || status === 429 || (status >= 500 && status <= 599)
}

/** What Telefunc's own refusal says, by its `kind` (`refusal.ts`). A kind the page doesn't know, or none, ends SSE for
 *  this connection rather than loops, naming the status; so does `frames`, which only a wire's own end carries. */
function readRefusal(status: number, contentType: string): HttpAnswer {
  const { kind, reason = `The server refused the request with ${status}.` } = parseRefusal(contentType)
  if (kind === 'reload') return { tag: 'otherWireVersion' }
  if (kind === 'retry') return { tag: 'retry', reason }
  if (kind === 'route') return { tag: 'route', reason }
  return { tag: 'route', reason: `${reason} (refused with ${status}, in words this page can't read)` }
}

/** The `Content-Type` value a response's media type comes from, as Fetch extracts it
 *  (https://fetch.spec.whatwg.org/#concept-header-extract-mime-type): the last that parses and isn't `*\/*`, with its
 *  `essence`, `type/subtype` lowercased. Null where none does. */
function mimeTypeOf(response: Response): { essence: string; value: string } | null {
  let type: { essence: string; value: string } | null = null
  for (const value of splitHeaderValue(response.headers.get('content-type') ?? '')) {
    const essence = MIME_ESSENCE.exec(value)?.[1]
    if (essence !== undefined && essence !== '*/*') type = { essence: essence.toLowerCase(), value }
  }
  return type
}

/** A header's values: split at each comma outside a quoted string, each without the spaces and tabs around it
 *  (https://fetch.spec.whatwg.org/#header-value-get-decode-and-split). */
function splitHeaderValue(value: string): string[] {
  const values: string[] = []
  let current = ''
  let quoted = false
  for (let i = 0; i < value.length; i++) {
    const char = value.charAt(i)
    if (!quoted && char === ',') {
      values.push(current.replace(OUTER_SPACES_AND_TABS, ''))
      current = ''
      continue
    }
    current += char
    if (char === '"') quoted = !quoted
    // Inside a quoted string, a backslash takes the character after it as it is.
    else if (quoted && char === '\\' && i + 1 < value.length) current += value.charAt(++i)
  }
  values.push(current.replace(OUTER_SPACES_AND_TABS, ''))
  return values
}

/** A response's status and `Content-Type`, as an error message names them. */
function describeAnswer(response: Response, status: number): string {
  const contentType = response.headers.get('content-type')
  const type = contentType === null ? ' and no Content-Type' : ` ${contentType}`
  return `${status}${type}${response.body ? '' : ' and no body'}`
}

/** The wait a `Retry-After` asks for, in seconds or as a date (RFC 9110, section 10.2.3); 0 without one, or where a
 *  server of another origin doesn't expose it. */
function retryAfterMsOf(response: Response): number {
  const value = response.headers.get('retry-after')?.trim()
  if (!value) return 0
  const ms = DELAY_SECONDS.test(value) ? Number(value) * 1000 : Date.parse(value) - Date.now()
  return Number.isFinite(ms) ? Math.max(0, ms) : 0
}
