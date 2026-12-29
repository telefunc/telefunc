export { parseHttpRequest }

import type { Readable } from 'node:stream'
import { parseTransform, type Reviver } from '@brillout/json-serializer/parse'
import { getProjectError, assert } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { isPosixPath } from '../../../utils/path.js'
import { isTelefuncFilePath } from '../../../utils/isTelefuncFilePath.js'
import { isProduction } from '../../../utils/isProduction.js'
import { createRequestReviver, resolveDeferredRevivals } from '../../../wire-protocol/values/server/request/registry.js'
import { decodeTextChunks, textDecoder } from '../../../wire-protocol/wire/envelope.js'
import { UploadBodyReader } from '../../../wire-protocol/values/server/request/UploadBodyReader.js'
import { OversizeFrameError, StreamTruncatedError } from '../../../wire-protocol/wire/FrameReader.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER, getRequestKind } from '../../../wire-protocol/wire/requestKind.js'
import type { RequestContext } from '../context/requestContext.js'
import { ServerChannel } from '../../../wire-protocol/channel/server/ServerChannel.js'
import { carryChannel } from './carryChannel.js'
import { type GcRegistry, getRequestGcRegistry } from '../../../utils/GcRegistry.js'
import { wrapProxy } from '../../../utils/wrapProxy.js'
import { isObjectOrFunction } from '../../../utils/isObjectOrFunction.js'
import type { ServerReviverContext } from '../../../wire-protocol/values/types.js'
import {
  MAX_CHANNELS_PER_CONNECTION,
  isStreamTransport,
  type StreamTransport,
} from '../../../wire-protocol/constants.js'
import { isCallWant, isChannelId, type CallWant } from '../../../wire-protocol/wire/payloads.js'
import { ProtocolViolationError, assertProtocol } from '../../../wire-protocol/wire/protocolViolation.js'
import { handleSseChannelRequest } from '../../../wire-protocol/channel/server/sse.js'
import { handleChannelLeaveRequest } from '../../../wire-protocol/channel/server/leave.js'
import type { ChannelHttpResponse } from '../../../wire-protocol/channel/server/channelHttpResponse.js'
import { REQUEST_KIND_REFUSAL, type Refusal } from '../../../wire-protocol/refusal.js'
import { buildShieldValidators, getArgumentShields, type ShieldLogConfig } from '../shield.js'
import { toPathKey } from '../../../utils/pathKey.js'
import type { Telefunction } from '../types.js'
import { getServerExtensionTypes } from '../serverConfig.js'
import { STATUS_BODY_TOO_LARGE } from '../../../shared/constants.js'

type RunContext = {
  request: Request
  /** Node `IncomingMessage` (or any `Readable`) when the entry adapter has one. Body
   *  consumers read it, as `request` has no body then. Other runtimes only ever pass `request`. */
  readable?: Readable
  clientGone: AbortSignal
  /** What cleans up the values the call is passed, where the host has its own: a Durable Object's. */
  gcRegistry?: GcRegistry
  requestContext: RequestContext
  logMalformedRequests: boolean
  serverConfig: {
    maxPayloadSize: number
    stream: { transport: StreamTransport }
    log: { shieldErrors: ShieldLogConfig }
  }
}

type ResolvedRequest =
  | {
      isMalformedRequest: false
      telefunctionArgs: unknown[]
      streamTransport: StreamTransport
      requestExtensions: Record<string, Record<string, unknown>>
    }
  | { isMalformedRequest: true }

type ParseResult =
  | {
      telefuncFilePath?: string
      telefunctionName: string
      /** The wants of the page's broadcasts the server hasn't confirmed to it, where there are any. */
      wants: CallWant[] | undefined
      resolveRequest: (telefunction: Telefunction) => ResolvedRequest
      isChannelRequest: false
      isMalformedRequest: false
    }
  | { isMalformedRequest: false; isChannelRequest: true; channelResponse: ChannelHttpResponse }
  /** `refusal`: Telefunc's own, which the answer says. */
  | { isMalformedRequest: true; refusal?: Refusal | CallTooLarge }

async function parseHttpRequest(runContext: RunContext): Promise<ParseResult> {
  if (isWrongMethod(runContext)) return { isMalformedRequest: true }

  const { request, readable, requestContext } = runContext
  const requestKind = getRequestKind(request)

  if (requestKind === REQUEST_KIND.INVALID) {
    logParseError(
      `The \`${REQUEST_KIND_HEADER}\` header of the HTTP request is missing, invalid, or contradicts the \`_telefunc\` URL parameter.`,
      runContext,
    )
    return { isMalformedRequest: true, refusal: REQUEST_KIND_REFUSAL }
  }
  if (requestKind === REQUEST_KIND.SSE) {
    const channelResponse = await handleSseChannelRequest(request, readable)
    return { isMalformedRequest: false, isChannelRequest: true, channelResponse }
  }
  if (requestKind === REQUEST_KIND.LEAVE) {
    const channelResponse = await handleChannelLeaveRequest(request, readable)
    return { isMalformedRequest: false, isChannelRequest: true, channelResponse }
  }

  // Body + base reviver context (file handling differs between binary and text; channels are the same).
  // A call carries no more channels than its page's connection holds.
  let channels = 0
  const createChannel = <ClientToServer, ServerToClient>(opts: { id: string; ack?: boolean }) => {
    assertProtocol(isChannelId(opts.id) && opts.id !== '', 'channel id')
    assertProtocol(++channels <= MAX_CHANNELS_PER_CONNECTION, 'call over the channel cap')
    const channel = new ServerChannel<ClientToServer, ServerToClient>(opts)
    carryChannel(channel, requestContext)
    return channel
  }
  const body = await readBody(request, readable, requestKind, runContext)
  if (body.isMalformedRequest) return body
  const { text, registerFile } = body
  const baseContext: Omit<ServerReviverContext, 'validators'> = {
    registerFile,
    createChannel,
    receiveStream: ({ channelId }) => createChannel({ id: channelId })._receiveStream(),
  }

  // Routing must be known before the target telefunc module can load. Parse JSON structure only;
  // leave serializer-encoded values untouched until that module has registered its wire types.
  const envelope = parseEnvelope(text, runContext)
  if (envelope.isMalformedRequest) return envelope
  const parsedWants = parseWants(envelope.raw, runContext)
  if (parsedWants.isMalformedRequest) return parsedWants
  // A Worker request's timers end with it, and its I/O belongs to it: without a Durable Object's, it needs its own.
  const gcRegistry = runContext.gcRegistry ?? getRequestGcRegistry()

  return {
    telefuncFilePath: envelope.telefuncFilePath,
    telefunctionName: envelope.telefunctionName,
    wants: parsedWants.wants,
    isChannelRequest: false,
    isMalformedRequest: false,
    resolveRequest(telefunction) {
      const { requestTypes } = getServerExtensionTypes()
      const { reviver, deferreds } = createRequestReviver(requestTypes)
      const resolvedEnvelope = transformEnvelope(envelope.raw, reviver, runContext)
      if (resolvedEnvelope.isMalformedRequest) return resolvedEnvelope
      // Shield metadata is attached by the generated code at module load. It's absent only when
      // the telefunction has no declared shields — in that case we revive without validators.
      const shields = getArgumentShields(telefunction) ?? {}
      const shieldCtx = {
        telefunctionName: resolvedEnvelope.telefunctionName,
        telefuncFilePath: resolvedEnvelope.telefuncFilePath,
        shieldErrors: runContext.serverConfig.log.shieldErrors,
      }
      try {
        resolveDeferredRevivals(
          resolvedEnvelope.args,
          deferreds,
          (segments) => {
            const shieldKey = toPathKey(segments)
            return {
              ...baseContext,
              validators: buildShieldValidators(
                Object.hasOwn(shields, shieldKey) ? shields[shieldKey]! : {},
                shieldCtx,
              ),
            }
          },
          ({ value, close, abort }) => {
            assert(isObjectOrFunction(value))
            // Holder side: the telefunction gets a GC-anchor wrapper; once it drops it, the
            // underlying channel/stream closes and the client releases the original.
            const wrapper = wrapProxy(value)
            // Holder-side GC tracking of revived request stubs (callback channels, streams). Its scan timer runs
            // only while stubs are tracked (see GcRegistry), so it doesn't block hibernation when idle. No closure
            // made here may be hung on the (rooted) request context: it would pin `envelope.args` via the V8 scope
            // chain, so the stub would never be collected.
            const forget = gcRegistry.register(wrapper, close)
            requestContext.onClose(forget)
            requestContext.onCallFailed(close)
            requestContext.responseAbort.onAbort(abort)
            return wrapper
          },
        )
      } catch (err) {
        // The call's failure closes the values revived before this one.
        if (!(err instanceof ProtocolViolationError)) throw err
        logParseException(err, runContext)
        return { isMalformedRequest: true }
      }
      return {
        isMalformedRequest: false,
        telefunctionArgs: resolvedEnvelope.args,
        streamTransport: resolvedEnvelope.streamTransport,
        requestExtensions: resolvedEnvelope.requestExtensions,
      }
    },
  }
}

/** Reads a call's metadata. Binary calls put it before their files, so only that first frame counts toward
 *  `config.maxPayloadSize`. */
async function readBody(
  request: Request,
  readable: Readable | undefined,
  requestKind: typeof REQUEST_KIND.BINARY | typeof REQUEST_KIND.TEXT,
  runContext: RunContext,
): Promise<
  | {
      isMalformedRequest: false
      text: string
      registerFile: ServerReviverContext['registerFile']
    }
  | { isMalformedRequest: true; refusal?: CallTooLarge }
> {
  const { maxPayloadSize } = runContext.serverConfig
  if (requestKind === REQUEST_KIND.BINARY) {
    const source = readable ?? request.body
    // No Telefunc client sends a binary request without a body.
    if (!source) {
      logParseError('The binary request ends before its envelope is complete.', runContext)
      return { isMalformedRequest: true }
    }
    const reader = readUpload(source, runContext)
    try {
      const envelope = await reader.readFrame(maxPayloadSize)
      if (envelope !== null) {
        return {
          isMalformedRequest: false,
          text: textDecoder.decode(envelope),
          registerFile: (i, s) => reader.registerFile(i, s),
        }
      }
    } catch (err) {
      if (err instanceof OversizeFrameError) {
        return { isMalformedRequest: true, refusal: callTooLarge(`${err.bytes}`, maxPayloadSize) }
      }
      if (!(err instanceof StreamTruncatedError)) throw err
    }
    // The envelope stopped short, before it started or mid-way: the reader says who stopped it.
    const truncated = reader.truncation()
    if (truncated.by !== 'body') throw truncated
    logParseError('The binary request ends before its envelope is complete.', runContext)
    return { isMalformedRequest: true }
  }
  let text: string | CallTooLarge
  try {
    text = await readText(request, readable, runContext)
  } catch (err) {
    if (runContext.clientGone.aborted) throw new StreamTruncatedError('client', { cause: err })
    throw err
  }
  if (typeof text !== 'string') return { isMalformedRequest: true, refusal: text }
  return {
    isMalformedRequest: false,
    text,
    registerFile: (index) => {
      throw new ProtocolViolationError(`a text call names file ${index}`)
    },
  }
}

/** What the call leaves of its upload is read off once the request closes: a page still uploading can miss its answer. */
function readUpload(
  source: Readable | ReadableStream<Uint8Array<ArrayBuffer>>,
  { requestContext, clientGone }: RunContext,
): UploadBodyReader {
  const reader = new UploadBodyReader(source, clientGone)
  requestContext.onClose(() => {
    requestContext.uploadOver = reader.discardRest()
  })
  return reader
}

async function readText(
  request: Request,
  readable: Readable | undefined,
  runContext: RunContext,
): Promise<string | CallTooLarge> {
  const { maxPayloadSize } = runContext.serverConfig
  // Use the Node body where the adapter has one.
  const source = readable ?? request.body
  if (!source) return ''
  const refuse = (size: string) => {
    readUpload(source, runContext)
    return callTooLarge(size, maxPayloadSize)
  }
  // Not a number where it is missing or was sent twice.
  const contentLength = Number(request.headers.get('content-length') || Number.NaN)
  if (contentLength > maxPayloadSize) return refuse(`${contentLength}`)
  // `text()` is faster than counting. The server holds the body to its length, if no host decompressed it since.
  const isWithinLimit = contentLength <= maxPayloadSize && !request.headers.has('content-encoding')
  if (!readable && isWithinLimit) return await request.text()
  // Past the limit the rest is still read off, so neither body may end with the loop that counts it.
  let chunks: AsyncIterable<unknown>
  if (source instanceof ReadableStream) chunks = source.values({ preventCancel: true })
  else chunks = source.iterator({ destroyOnReturn: false })
  const text = await decodeTextChunks(chunks, maxPayloadSize)
  if (text === null) return refuse(`over ${maxPayloadSize}`)
  return text
}

/** Refuses a call over `config.maxPayloadSize`. The page's error quotes `body`. */
type CallTooLarge = { kind: 'tooLarge'; body: string }

function callTooLarge(size: string, maxPayloadSize: number): CallTooLarge {
  return {
    kind: 'tooLarge',
    body: `${STATUS_BODY_TOO_LARGE}: ${size} bytes encoded, the server accepts ${maxPayloadSize} at most`,
  }
}

type Envelope =
  | {
      isMalformedRequest: false
      telefuncFilePath?: string
      telefunctionName: string
      raw: object
      args: unknown[]
      streamTransport: StreamTransport
      requestExtensions: Record<string, Record<string, unknown>>
    }
  | { isMalformedRequest: true }

/** Parse only enough of the request envelope to route it. Serializer transformation happens after
 *  the target module loads, using the extension types registered by that module. */
function parseEnvelope(text: string, runContext: RunContext): Envelope {
  let parsed: unknown
  try {
    parsed = JSON.parse(text)
  } catch (err: unknown) {
    logParseException(err, runContext)
    return { isMalformedRequest: true }
  }

  return envelopeFrom(parsed, runContext)
}

function transformEnvelope(raw: object, reviver: Reviver, runContext: RunContext): Envelope {
  let parsed: unknown
  try {
    parsed = parseTransform(raw, { reviver })
  } catch (err: unknown) {
    logParseException(err, runContext)
    return { isMalformedRequest: true }
  }

  return envelopeFrom(parsed, runContext)
}

function envelopeFrom(parsed: unknown, runContext: RunContext): Envelope {
  // A call of a telefunction passed in `telefunctions` names no file.
  const file = hasProp(parsed, 'file') ? parsed.file : undefined
  if (
    !(file === undefined || (typeof file === 'string' && isPosixPath(file) && isTelefuncFilePath(file))) ||
    !hasProp(parsed, 'name', 'string') ||
    !hasProp(parsed, 'args', 'array')
  ) {
    logParseError('Telefunc request body has unexpected content', runContext)
    return { isMalformedRequest: true }
  }

  return {
    isMalformedRequest: false,
    telefuncFilePath: file,
    telefunctionName: parsed.name,
    raw: parsed,
    args: parsed.args,
    streamTransport: resolveStreamTransport(parsed, runContext.serverConfig.stream.transport),
    requestExtensions:
      hasProp(parsed, 'extensions', 'object') && parsed.extensions !== null
        ? (parsed.extensions as Record<string, Record<string, unknown>>)
        : {},
  }
}

/** The call's `wants` describe the page's broadcasts on all its connections. */
function parseWants(
  raw: object,
  runContext: RunContext,
): { isMalformedRequest: false; wants: CallWant[] | undefined } | { isMalformedRequest: true } {
  if (!hasProp(raw, 'wants')) return { isMalformedRequest: false, wants: undefined }
  const { wants } = raw
  if (!Array.isArray(wants) || !wants.every(isCallWant)) {
    logParseError('Telefunc request body has unexpected `wants`', runContext)
    return { isMalformedRequest: true }
  }
  return { isMalformedRequest: false, wants }
}

function logParseException(err: unknown, runContext: RunContext) {
  logParseError(
    ["Telefunc request body couldn't be parsed.", !hasProp(err, 'message') ? null : `Parse error: ${err.message}.`]
      .filter(Boolean)
      .join(' '),
    runContext,
  )
}

function resolveStreamTransport(parsed: object, fallback: StreamTransport): StreamTransport {
  if (!hasProp(parsed, 'stream', 'object') || !hasProp(parsed.stream, 'transport')) return fallback
  const { transport } = parsed.stream
  return isStreamTransport(transport) ? transport : fallback
}

function isWrongMethod(runContext: { request: Request; logMalformedRequests: boolean }) {
  const { method } = runContext.request
  if (method === 'POST' || method === 'post') return false
  assert(typeof method === 'string')
  logParseError(`The HTTP request method should be \`POST\` (or \`post\`) but \`method === '${method}'\`.`, runContext)
  return true
}

function logParseError(errMsg: string, runContext: { logMalformedRequests: boolean }) {
  if (!runContext.logMalformedRequests) return
  if (!isProduction()) {
    errMsg = `Malformed request in development. ${errMsg} This is unexpected since, in development, all requests are expected to originate from the Telefunc Client and should therefore be properly structured.`
  }
  console.error(getProjectError(errMsg))
}
