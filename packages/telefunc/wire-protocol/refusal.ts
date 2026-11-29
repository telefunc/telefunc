export { REFUSAL_MEDIA_TYPE, REQUEST_KIND_REFUSAL, WIRE_VERSION_REFUSAL, frameRefusal, refusalContentType, wireEnd }
export { parseRefusal, parseWireEnd }
export type { Refusal, RefusalContentType }

import { STATUS_BODY_MALFORMED_REQUEST } from '../shared/constants.js'
import { END_CAUSE, refusalCauseOf, type RefusalCause } from './channel/endCause.js'

/** The media type of Telefunc's own refusals of the page's SSE requests, so that the page tells them from an answer of
 *  anything in front of the server, at the headers, from any origin (`Content-Type` is a CORS-safelisted response
 *  header). Used unregistered until its owner registers it (RFC 6838 section 3.2, the vendor tree); a registration
 *  states UTF-8 text, the parameter `kind` and its four values, `channel`, `cause` and `reason`. */
const REFUSAL_MEDIA_TYPE = 'text/vnd.telefunc.refusal'

/** What the page does about a refusal:
 *  - `retry`: the server no longer has the request's wire, a loss; the frames go again on the next wire.
 *  - `frames`: the server ended a channel, named by `channel`, or the page's session, named by none. Only a wire's own
 *    end carries it (`wireEnd`), never a request's answer.
 *  - `route`: the server doesn't serve the page's SSE requests so; the page leaves SSE for this connection.
 *  - `reload`: the server runs another wire version. */
type RefusalKind = 'retry' | 'frames' | 'route' | 'reload'

/** `cause`: the code of the channel's end (`END_CAUSE`), where the refusal ends one. `reason`: a sentence for the
 *  page's error, in printable ASCII. */
type Refusal = { kind: RefusalKind; channel?: number; cause?: number; reason: string }

type RefusalContentType = `${typeof REFUSAL_MEDIA_TYPE}; kind=${RefusalKind}${string}`

/** A page on another wire version reloads: none of its frames could be read. Every adapter that answers it says this. */
const WIRE_VERSION_REFUSAL = {
  kind: 'reload',
  reason: 'The server runs another wire version: reload the page.',
} as const satisfies Refusal

/** A request whose `x-telefunc-request` header is missing, invalid or contradicts its `_telefunc` URL parameter, as
 *  behind a proxy that drops the header: the page leaves SSE rather than retry. Every adapter that answers it says this,
 *  with the body a telefunction call reads. */
const REQUEST_KIND_REFUSAL = { kind: 'route', reason: STATUS_BODY_MALFORMED_REQUEST } as const satisfies Refusal

/** The `frames` refusal of an end for `cause`: of one channel's frame, naming `channel`; of the page's session, naming
 *  none. Its reason is the cause's, and so is the error an `ERROR` of its code gives where no refusal tells the end. */
function frameRefusal(cause: RefusalCause, channel: number | undefined): Refusal {
  const { code, reason } = END_CAUSE[cause]
  return { kind: 'frames', channel, cause: code, reason }
}

/** `text/vnd.telefunc.refusal; kind=retry; reason="…"`: a request's answer, its kind, then the reason as a quoted
 *  string (RFC 9110 section 5.6.4). */
function refusalContentType(refusal: Refusal): RefusalContentType {
  return `${wireEnd(refusal)}; reason="${refusal.reason.replace(/["\\]/g, '\\$&')}"`
}

/** `text/vnd.telefunc.refusal; kind=frames; channel=3; cause=6`: the refusal without its reason, as the end the server
 *  decided rides its wire's own end, a WebSocket's close reason and the event stream's last event, which the page reads
 *  as it reads an answer's `Content-Type`. Within the 123 bytes a close reason holds: a channel is a u16 index and a
 *  cause a small code. */
function wireEnd({ kind, channel, cause }: Pick<Refusal, 'kind' | 'channel' | 'cause'>): RefusalContentType {
  const named = channel === undefined ? '' : `; channel=${channel}`
  const caused = cause === undefined ? '' : `; cause=${cause}`
  return `${REFUSAL_MEDIA_TYPE}; kind=${kind}${named}${caused}`
}

/** The kind and the reason of a `Content-Type` value `refusalContentType` wrote, with its parameters read as MIME
 *  Sniffing reads them (https://mimesniff.spec.whatwg.org/#parse-a-mime-type), whatever spacing and case an
 *  intermediary gave them: the first of each name, in any case, its value quoted or a token. */
function parseRefusal(value: string): { kind: string | undefined; reason: string | undefined } {
  const parameters = new Map<string, string>()
  const parameter = /;\s*([^;=\s]+)\s*=\s*(?:"((?:\\[\s\S]?|[^"\\])*)"?[^;]*|([^;]*?)\s*(?=;|$))/g
  for (const [, name = '', quoted, token = ''] of value.matchAll(parameter)) {
    const key = name.toLowerCase()
    if (parameters.has(key)) continue
    parameters.set(key, quoted === undefined ? token : quoted.replace(/\\([\s\S])/g, '$1'))
  }
  return { kind: parameters.get('kind'), reason: parameters.get('reason') }
}

/** The channel and the cause of an end `wireEnd` wrote, accepted only when it writes them back exactly as they came: a
 *  session cause names no channel and a channel cause names a u16 index. Null for anything else, such as a value cut
 *  short. */
function parseWireEnd(value: string): { channel: number | undefined; cause: number } | null {
  const prefix = `${REFUSAL_MEDIA_TYPE}; kind=frames`
  if (!value.startsWith(prefix)) return null
  const match = /^(?:; channel=(\d{1,5}))?; cause=(\d+)$/.exec(value.slice(prefix.length))
  if (match === null) return null
  const [, named, code] = match
  const cause = refusalCauseOf(Number(code))
  if (cause === undefined) return null
  const channel = named === undefined ? undefined : Number(named)
  if (cause.scope === 'session' ? channel !== undefined : channel === undefined || channel > 0xffff) return null
  return wireEnd({ kind: 'frames', channel, cause: cause.code }) === value ? { channel, cause: cause.code } : null
}
