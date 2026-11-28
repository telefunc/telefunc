export { parseHttpRequest }

import type { Readable } from 'node:stream'
import { parseTransform } from '@brillout/json-serializer/parse'
import { assertUsage, getProjectError, assert } from '../../../utils/assert.js'
import { getTelefunctionKey } from '../../../utils/getTelefunctionKey.js'
import { getRequestPathname } from '../../../utils/getUrlPathname.js'
import { hasProp } from '../../../utils/hasProp.js'
import { isProduction } from '../../../utils/isProduction.js'
import { createRequestReviver, resolveDeferredRevivals } from '../../../wire-protocol/values/server/request/registry.js'
import { concatAll, textDecoder } from '../../../wire-protocol/wire/envelope.js'
import { UploadBodyReader } from '../../../wire-protocol/values/server/request/UploadBodyReader.js'
import { OversizeFrameError, StreamTruncatedError } from '../../../wire-protocol/wire/FrameReader.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER, getRequestKind } from '../../../wire-protocol/wire/requestKind.js'
import type { RequestContext } from '../context/requestContext.js'
import { ServerChannel } from '../../../wire-protocol/channel/server/ServerChannel.js'
import { carryChannel } from './carryChannel.js'
import { getGcRegistry } from '../../../utils/GcRegistry.js'
import { wrapProxy } from '../../../utils/wrapProxy.js'
import { isObjectOrFunction } from '../../../utils/isObjectOrFunction.js'
import type { ServerReviverContext } from '../../../wire-protocol/values/types.js'
import { CALL_METADATA_MAX_BYTES, isStreamTransport, type StreamTransport } from '../../../wire-protocol/constants.js'
import { isCallWant, type CallWant } from '../../../wire-protocol/wire/payloads.js'
import { handleSseChannelRequest, type SseChannelHttpResponse } from '../../../wire-protocol/channel/server/sse.js'
import { REQUEST_KIND_REFUSAL, type Refusal } from '../../../wire-protocol/refusal.js'
import { buildShieldValidators, getArgumentShields, type ShieldLogConfig } from '../shield.js'
import { toPathKey } from '../../../utils/pathKey.js'
import type { Telefunction } from '../types.js'
import { getServerExtensionTypes } from '../serverConfig.js'

type RunContext = {
  request: Request
  /** Node `IncomingMessage` (or any `Readable`) when the entry adapter has one. Body
   *  consumers read it, as `request` has no body then. Other runtimes only ever pass `request`. */
  readable?: Readable
  clientGone: AbortSignal
  requestContext: RequestContext
  logMalformedRequests: boolean
  serverConfig: {
    telefuncUrl: string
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
      telefuncFilePath: string
      telefunctionName: string
      telefunctionKey: string
      /** The wants of the page's broadcasts the server hasn't confirmed to it, where there are any. */
      wants: CallWant[] | undefined
      resolveRequest: (telefunction: Telefunction) => ResolvedRequest
      isSseRequest: false
      isMalformedRequest: false
    }
  | { isMalformedRequest: false; isSseRequest: true; sseResponse: SseChannelHttpResponse }
  /** `refusal`: Telefunc's own, which the answer marks. */
  | { isMalformedRequest: true; refusal?: Refusal }

async function parseHttpRequest(runContext: RunContext): Promise<ParseResult> {
  assertUrl(runContext)
  if (isWrongMethod(runContext)) return { isMalformedRequest: true }

  const { request, readable, requestContext, serverConfig } = runContext
  const requestKind = getRequestKind(request, serverConfig.telefuncUrl)

  if (requestKind === REQUEST_KIND.INVALID) {
    logParseError(
      `The \`${REQUEST_KIND_HEADER}\` header of the HTTP request is missing, invalid, or contradicts the \`_telefunc\` URL parameter.`,
      runContext,
    )
    return { isMalformedRequest: true, refusal: REQUEST_KIND_REFUSAL }
  }
  if (requestKind === REQUEST_KIND.SSE) {
    const sseResponse = await handleSseChannelRequest(request, readable)
    return { isMalformedRequest: false, isSseRequest: true, sseResponse }
  }

  // Body + base reviver context (file handling differs between binary and text; channels are the same).
  const createChannel = <ClientToServer, ServerToClient>(opts: { id: string; ack?: boolean }) => {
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
  let envelope: unknown
  try {
    envelope = JSON.parse(text)
  } catch (err) {
    logParseException(err, runContext)
    return { isMalformedRequest: true }
  }
  if (!isRequestEnvelope(envelope, runContext)) return { isMalformedRequest: true }

  const parsedWants = wantsOf(envelope)
  if (!parsedWants.ok) {
    logParseError('Telefunc request body has unexpected `wants`', runContext)
    return { isMalformedRequest: true }
  }
  const { wants } = parsedWants

  return {
    telefuncFilePath: envelope.file,
    telefunctionName: envelope.name,
    telefunctionKey: getTelefunctionKey(envelope.file, envelope.name),
    wants,
    isSseRequest: false,
    isMalformedRequest: false,
    resolveRequest(telefunction) {
      const { requestTypes } = getServerExtensionTypes()
      const { reviver, deferreds } = createRequestReviver(requestTypes)
      let resolvedEnvelope: unknown
      try {
        resolvedEnvelope = parseTransform(envelope, { reviver })
      } catch (err) {
        logParseException(err, runContext)
        return { isMalformedRequest: true }
      }
      if (!isRequestEnvelope(resolvedEnvelope, runContext)) return { isMalformedRequest: true }
      const streamTransport = resolveStreamTransport(resolvedEnvelope, runContext.serverConfig.stream.transport)
      const requestExtensions =
        hasProp(resolvedEnvelope, 'extensions', 'object') && resolvedEnvelope.extensions !== null
          ? (resolvedEnvelope.extensions as Record<string, Record<string, unknown>>)
          : {}
      // Shield metadata is attached by the generated code at module load. It's absent only when
      // the telefunction has no declared shields — in that case we revive without validators.
      const shields = getArgumentShields(telefunction) ?? {}
      const shieldCtx = {
        telefunctionName: resolvedEnvelope.name,
        telefuncFilePath: resolvedEnvelope.file,
        shieldErrors: runContext.serverConfig.log.shieldErrors,
      }
      resolveDeferredRevivals(
        resolvedEnvelope.args,
        deferreds,
        (segments) => ({
          ...baseContext,
          validators: buildShieldValidators(shields[toPathKey(segments)] ?? {}, shieldCtx),
        }),
        ({ value, close, abort }) => {
          assert(isObjectOrFunction(value))
          // Holder side: the telefunction gets a GC-anchor wrapper; once it drops it, the
          // underlying channel/stream closes and the client releases the original.
          const wrapper = wrapProxy(value)
          // Holder-side GC tracking of revived request stubs (callback channels, streams). One shared
          // instance: it's a passive FinalizationRegistry, and its scan timer runs only while stubs are
          // tracked (see GcRegistry) — so it keeps nothing alive and doesn't block hibernation when idle.
          // It must NOT be created per-request: a per-request closure hung on the (rooted) request context
          // pins that request's `envelope.args` via the V8 scope chain, so the stub is never collected.
          const forget = getGcRegistry().register(wrapper, close)
          requestContext.onClose(forget)
          requestContext.onCallFailed(close)
          requestContext.responseAbort.onAbort(abort)
          return wrapper
        },
      )
      return {
        isMalformedRequest: false,
        telefunctionArgs: resolvedEnvelope.args,
        streamTransport,
        requestExtensions,
      }
    },
  }
}

/** Reads the HTTP body and returns the metadata text plus the file handlers appropriate for the
 *  request kind. Binary requests frame files after the JSON envelope; text requests carry no files. A binary request
 *  whose metadata declares more than the server reads (`CALL_METADATA_MAX_BYTES`) is malformed, refused before any of its metadata is read,
 *  and so is one whose body ends before its envelope is complete. When the request closes, the rest of the binary
 *  body is drained so the connection can be reused. */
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
  | { isMalformedRequest: true }
> {
  if (requestKind === REQUEST_KIND.BINARY) {
    const source = readable ?? request.body
    // No Telefunc client sends a binary request without a body.
    if (!source) {
      logParseError('The binary request ends before its envelope is complete.', runContext)
      return { isMalformedRequest: true }
    }
    const reader = new UploadBodyReader(source)
    const { clientGone } = runContext
    const leftByClient = () => reader.leftByClient(clientGone.reason)
    if (clientGone.aborted) leftByClient()
    else clientGone.addEventListener('abort', leftByClient, { once: true })
    const unwatch = () => clientGone.removeEventListener('abort', leftByClient)
    reader.onEnd = unwatch
    runContext.requestContext.onClose(async () => {
      try {
        await reader.discardRest(clientGone.aborted ? 'client' : 'server')
      } finally {
        unwatch()
      }
    })
    let truncated: StreamTruncatedError
    try {
      const envelope = await reader.readFrame(CALL_METADATA_MAX_BYTES)
      if (envelope !== null) {
        return {
          isMalformedRequest: false,
          text: textDecoder.decode(envelope),
          registerFile: (i, s) => reader.registerFile(i, s),
        }
      }
      truncated = reader.truncation()
    } catch (err) {
      if (err instanceof OversizeFrameError) {
        logParseError(
          `The binary request declares more metadata than the server reads (over ${CALL_METADATA_MAX_BYTES} bytes).`,
          runContext,
        )
        reader.letGo()
        return { isMalformedRequest: true }
      }
      if (!(err instanceof StreamTruncatedError)) throw err
      truncated = err
    }
    if (truncated.by !== 'body') throw truncated
    logParseError('The binary request ends before its envelope is complete.', runContext)
    return { isMalformedRequest: true }
  }
  return {
    isMalformedRequest: false,
    text: await textOf(request, readable),
    registerFile: () => noBinaryFrameStream,
  }
}

/** A text request's body, read from the Node body where the adapter has one. */
async function textOf(request: Request, readable: Readable | undefined): Promise<string> {
  if (!readable) return request.text()
  const chunks: Uint8Array<ArrayBuffer>[] = []
  for await (const chunk of readable) chunks.push(chunk)
  return textDecoder.decode(concatAll(chunks))
}

/** A text request carries no files: a value that names one gets a stream that fails. */
function noBinaryFrameStream(): ReadableStream<Uint8Array<ArrayBuffer>> {
  return new ReadableStream({
    start(controller) {
      controller.error(new Error('No binary frame'))
    },
  })
}

type RequestEnvelope = { file: string; name: string; args: unknown[] }

function isRequestEnvelope(parsed: unknown, runContext: RunContext): parsed is RequestEnvelope {
  if (hasProp(parsed, 'file', 'string') && hasProp(parsed, 'name', 'string') && hasProp(parsed, 'args', 'array')) {
    return true
  }
  logParseError('Telefunc request body has unexpected content', runContext)
  return false
}

/** The call's `wants`, of the page's broadcasts on all its connections; `ok: false` where they're malformed. */
function wantsOf(raw: object): { ok: true; wants: CallWant[] | undefined } | { ok: false } {
  if (!hasProp(raw, 'wants')) return { ok: true, wants: undefined }
  const { wants } = raw
  if (!Array.isArray(wants) || !wants.every(isCallWant)) return { ok: false }
  return { ok: true, wants }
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

function assertUrl(runContext: { request: Request; serverConfig: { telefuncUrl: string } }) {
  const urlPathname = getRequestPathname(runContext.request.url)
  assertUsage(
    urlPathname === runContext.serverConfig.telefuncUrl,
    `serve({ url }): The pathname of \`url\` is \`${urlPathname}\` but it's expected to be \`${runContext.serverConfig.telefuncUrl}\`. Either make sure that \`url\` is the HTTP request URL, or set \`config.telefuncUrl\` to \`${urlPathname}\`.`,
  )
}

function logParseError(errMsg: string, runContext: { logMalformedRequests: boolean }) {
  if (!runContext.logMalformedRequests) return
  if (!isProduction()) {
    errMsg = `Malformed request in development. ${errMsg} This is unexpected since, in development, all requests are expected to originate from the Telefunc Client and should therefore be properly structured.`
  }
  console.error(getProjectError(errMsg))
}
