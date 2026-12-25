export { okResponse, refuse }
export type { ChannelHttpResponse }

import type { Readable } from 'node:stream'
import { refusalContentType, type Refusal, type RefusalContentType } from '../../refusal.js'

/** The answer to a channel request over HTTP: an SSE wire's or the page's leave. */
type ChannelHttpResponse = {
  statusCode: 200 | 400 | 409
  contentType: 'text/plain' | 'text/event-stream' | RefusalContentType
  headers: [string, string][]
  body: string | Readable | ReadableStream<Uint8Array<ArrayBuffer>>
}

/** Telefunc's own refusal, which says so in its media type (`refusal.ts`); the body repeats its reason for a person. */
function refuse(refusal: Refusal, statusCode: 400 | 409 = 400): ChannelHttpResponse {
  return { statusCode, contentType: refusalContentType(refusal), headers: [], body: refusal.reason }
}

function okResponse(): ChannelHttpResponse {
  return { statusCode: 200, contentType: 'text/plain', headers: [], body: '' }
}
