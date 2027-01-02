export { readCallBody, CallTooLargeError }
export type { CallKind }

import type { Readable } from 'node:stream'
import { markErrorClass } from '../../../shared/markErrorClass.js'
import { STATUS_BODY_TOO_LARGE } from '../../../shared/constants.js'
import { assertUsage } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { UploadBodyReader } from '../../../wire-protocol/values/server/request/UploadBodyReader.js'
import type { ServerReviverContext } from '../../../wire-protocol/values/types.js'
import { textDecoder } from '../../../wire-protocol/wire/envelope.js'
import { OversizeFrameError, StreamTruncatedError } from '../../../wire-protocol/wire/FrameReader.js'
import { ProtocolViolationError, assertProtocol } from '../../../wire-protocol/wire/protocolViolation.js'
import { REQUEST_KIND } from '../../../wire-protocol/wire/requestKind.js'
import type { RequestContext } from '../context/requestContext.js'

type CallKind = typeof REQUEST_KIND.TEXT | typeof REQUEST_KIND.BINARY

type CallRequest = {
  request: Request
  readable?: Readable
  clientGone: AbortSignal
  requestContext: RequestContext
  serverConfig: { maxPayloadSize: number }
}

type CallBody = {
  /** Which telefunction the page calls, and its arguments: JSON */
  metadata: string
  registerFile: ServerReviverContext['registerFile']
}

/** The call's metadata is over `config.maxPayloadSize`. */
class CallTooLargeError extends Error {
  constructor(bytes: number, maxBytes: number) {
    super(`${STATUS_BODY_TOO_LARGE}: ${bytes} bytes encoded, the server accepts ${maxBytes} at most`)
  }
}

markErrorClass(CallTooLargeError, 'CallTooLargeError')

/** A text call is its metadata. A binary one has files too, after its metadata: they are read as the telefunction
 *  reads them, and don't count toward `config.maxPayloadSize`. */
async function readCallBody(kind: CallKind, call: CallRequest): Promise<CallBody> {
  assertUsage(
    !call.readable?.readableDidRead && !call.request.bodyUsed && !call.request.body?.locked,
    'The request body was already read or locked. Call telefunc.serve() before body parsers such as express.text().',
  )
  if (kind === REQUEST_KIND.BINARY) return await readBinaryCall(call)
  return await readTextCall(call)
}

async function readBinaryCall(call: CallRequest): Promise<CallBody> {
  const { requestContext, clientGone, serverConfig } = call
  const upload = new UploadBodyReader(bodyOf(call), clientGone)
  // A page can miss its answer while it still uploads: what the call didn't read is read off
  requestContext.discardUpload = () => {
    requestContext.uploadOver ??= upload.discardRest()
  }
  requestContext.onClose(requestContext.discardUpload)
  return {
    metadata: await readMetadata(upload, serverConfig.maxPayloadSize),
    registerFile: (index, size) => upload.registerFile(index, size),
  }
}

async function readMetadata(upload: UploadBodyReader, maxBytes: number): Promise<string> {
  try {
    return textDecoder.decode(await upload.readFrame(maxBytes))
  } catch (err) {
    if (err instanceof OversizeFrameError) throw new CallTooLargeError(err.bytes, maxBytes)
    if (err instanceof StreamTruncatedError && err.by === 'body') throw new ProtocolViolationError(err.message)
    throw err
  }
}

async function readTextCall(call: CallRequest): Promise<CallBody> {
  try {
    return { metadata: await readText(call), registerFile: refuseFile }
  } catch (err) {
    if (call.clientGone.aborted || isLostOnDeno(err)) throw new StreamTruncatedError('client', { cause: err })
    throw err
  }
}

/** Deno fails the read of a body whose client left, without having aborted the request's signal. */
function isLostOnDeno(err: unknown): boolean {
  return hasProp(err, 'name') && err.name === 'BadResource'
}

async function readText(call: CallRequest): Promise<string> {
  const { request, readable, serverConfig } = call
  const { maxPayloadSize } = serverConfig
  // Faster than counting
  if (!readable && isKnownToFit(request, maxPayloadSize)) return await request.text()
  return await readTextUpTo(maxPayloadSize, bodyOf(call))
}

/** The host ends a body at the length it states. */
function isKnownToFit({ headers }: Request, maxBytes: number): boolean {
  // Google Cloud Functions decompresses a body, and leaves its headers as they were
  if (headers.has('content-encoding')) return false
  const statedLength = Number.parseInt(headers.get('content-length') ?? '', 10)
  return statedLength <= maxBytes
}

/** Reads a too large body to its end too, without keeping it: a page can miss its answer while it still uploads. */
async function readTextUpTo(maxBytes: number, body: AsyncIterable<Uint8Array>): Promise<string> {
  const decoder = new TextDecoder()
  let text = ''
  let bytes = 0
  for await (const chunk of body) {
    bytes += chunk.byteLength
    if (bytes <= maxBytes) text += decoder.decode(chunk, { stream: true })
  }
  if (bytes > maxBytes) throw new CallTooLargeError(bytes, maxBytes)
  return text + decoder.decode()
}

/** `request` has no body where a Node adapter passes `readable`. */
function bodyOf({ request, readable }: CallRequest): Readable | ReadableStream<Uint8Array<ArrayBuffer>> {
  assertUsage(
    !readable?.readableEncoding,
    'Telefunc reads the request as bytes: remove the call to `req.setEncoding()`.',
  )
  const body = readable ?? request.body
  assertProtocol(body !== null, 'the request has no body')
  return body
}

function refuseFile(): never {
  throw new ProtocolViolationError('a text call names a file')
}
