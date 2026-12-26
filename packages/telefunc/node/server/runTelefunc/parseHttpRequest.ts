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

/** Largest metadata of a binary call the server will read: the most a V8 server can decode into one string, which holds
 *  at most 536,870,888 UTF-16 code units, each at most 3 bytes of UTF-8. A V8 client (Chrome, Node, Deno) can't encode
 *  more either; a JSC one (Safari, Bun), whose strings hold 2,147,483,647, can, but no real call carries that much
 *  metadata: its files go in the body's binary frames. */
const CALL_METADATA_MAX_BYTES = 536_870_888 * 3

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
    maxPayloadSize: number | null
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
  /** `refusal`: Telefunc's own, which the answer marks. `isTooLarge`: past `config.maxPayloadSize`. */
  | { isMalformedRequest: true; refusal?: Refusal; isTooLarge?: true }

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

/** Reads the HTTP body and returns the metadata text plus the file handlers appropriate for the
 *  request kind. Binary requests frame files after the JSON envelope; text requests carry no files. A request whose
 *  metadata is over `config.maxPayloadSize` is too large, and a binary one whose body ends before its envelope is
 *  complete is malformed. When the request closes, the rest of the binary body is drained so the connection can be
 *  reused. */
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
  | { isMalformedRequest: true; isTooLarge?: true }
> {
  const maxBytes = runContext.serverConfig.maxPayloadSize ?? CALL_METADATA_MAX_BYTES
  if (requestKind === REQUEST_KIND.BINARY) {
    const source = readable ?? request.body
    // No Telefunc client sends a binary request without a body.
    if (!source) {
      logParseError('The binary request ends before its envelope is complete.', runContext)
      return { isMalformedRequest: true }
    }
    const reader = new UploadBodyReader(source, runContext.clientGone)
    runContext.requestContext.onClose(() => reader.discardRest())
    try {
      const envelope = await reader.readFrame(maxBytes)
      if (envelope !== null) {
        return {
          isMalformedRequest: false,
          text: textDecoder.decode(envelope),
          registerFile: (i, s) => reader.registerFile(i, s),
        }
      }
    } catch (err) {
      if (err instanceof OversizeFrameError) {
        reader.letGo()
        return { isMalformedRequest: true, isTooLarge: true }
      }
      if (!(err instanceof StreamTruncatedError)) throw err
    }
    // The envelope stopped short, before it started or mid-way: the reader says who stopped it.
    const truncated = reader.truncation()
    if (truncated.by !== 'body') throw truncated
    logParseError('The binary request ends before its envelope is complete.', runContext)
    return { isMalformedRequest: true }
  }
  let text: string | null
  try {
    text = await readText(request, readable, maxBytes)
  } catch (err) {
    if (runContext.clientGone.aborted) throw new StreamTruncatedError('client', { cause: err })
    throw err
  }
  if (text === null) return { isMalformedRequest: true, isTooLarge: true }
  return {
    isMalformedRequest: false,
    text,
    registerFile: (index) => {
      throw new ProtocolViolationError(`a text call names file ${index}`)
    },
  }
}

/** Null past `maxBytes`, where possible before any of the body is read. */
async function readText(request: Request, readable: Readable | undefined, maxBytes: number): Promise<string | null> {
  if (Number(request.headers.get('content-length')) > maxBytes) return null
  // Use the Node body where the adapter has one.
  const chunks = readable ?? request.body
  if (!chunks) return ''
  return await decodeTextChunks(chunks, maxBytes)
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
