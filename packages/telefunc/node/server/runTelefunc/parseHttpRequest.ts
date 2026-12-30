export { parseHttpRequest }

import type { Readable } from 'node:stream'
import { parseTransform } from '@brillout/json-serializer/parse'
import { getProjectError, assert } from '../../../utils/assert.js'
import type { GcRegistry } from '../../../utils/GcRegistry.js'
import { hasProp } from '../../../utils/hasProp.js'
import { isPosixPath } from '../../../utils/path.js'
import { isTelefuncFilePath } from '../../../utils/isTelefuncFilePath.js'
import { isProduction } from '../../../utils/isProduction.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER, getRequestKind } from '../../../wire-protocol/wire/requestKind.js'
import type { RequestContext } from '../context/requestContext.js'
import { isStreamTransport, type StreamTransport } from '../../../wire-protocol/constants.js'
import { assertNoPrototypeKey, mayHoldPrototypeKey } from '../../../wire-protocol/wire/peerText.js'
import { isCallWant, type CallWant } from '../../../wire-protocol/wire/payloads.js'
import { ProtocolViolationError, assertProtocol } from '../../../wire-protocol/wire/protocolViolation.js'
import { handleSseChannelRequest } from '../../../wire-protocol/channel/server/sse.js'
import { handleChannelLeaveRequest } from '../../../wire-protocol/channel/server/leave.js'
import type { ChannelHttpResponse } from '../../../wire-protocol/channel/server/channelHttpResponse.js'
import { REQUEST_KIND_REFUSAL, type Refusal } from '../../../wire-protocol/refusal.js'
import { parseArguments, type ParsedArguments } from './parseArguments.js'
import { readCallBody, type CallKind } from './readCallBody.js'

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
  }
}

type RequestExtensions = Record<string, Record<string, unknown>>

type ParsedCall =
  | (ParsedArguments & { isMalformedRequest: false; requestExtensions: RequestExtensions })
  | { isMalformedRequest: true }

type ParseResult =
  | {
      telefuncFilePath?: string
      telefunctionName: string
      /** The wants of the page's broadcasts the server hasn't confirmed to it, where there are any. */
      wants: CallWant[] | undefined
      streamTransport: StreamTransport
      parseArguments: () => ParsedCall
      isChannelRequest: false
      isMalformedRequest: false
    }
  | { isMalformedRequest: false; isChannelRequest: true; channelResponse: ChannelHttpResponse }
  /** `refusal`: Telefunc's own, which the answer marks. */
  | { isMalformedRequest: true; refusal?: Refusal }

async function parseHttpRequest(runContext: RunContext): Promise<ParseResult> {
  if (isWrongMethod(runContext)) return { isMalformedRequest: true }

  const { request, readable } = runContext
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

  try {
    return await parseCall(requestKind, runContext)
  } catch (err) {
    return refuseMalformed(err, runContext)
  }
}

/** Finds out which telefunction the page calls: its arguments wait until its file is loaded. */
async function parseCall(kind: CallKind, runContext: RunContext): Promise<ParseResult> {
  const { metadata, registerFile } = await readCallBody(kind, runContext)
  const envelope = parseJson(metadata)
  assertProtocol(hasProp(envelope, 'name', 'string'), '`name` is not a string')
  assertProtocol(hasProp(envelope, 'args', 'array'), '`args` is not an array')
  const telefuncId = { telefunctionName: envelope.name, telefuncFilePath: parseFilePath(envelope) }
  const { args } = envelope
  const { requestContext, gcRegistry, serverConfig } = runContext
  // Not in `parseArguments()`, which would keep the text in memory until the call ends.
  const isSuspicious = mayHoldPrototypeKey(metadata)

  return {
    ...telefuncId,
    wants: parseWants(envelope),
    streamTransport: parseStreamTransport(envelope) ?? serverConfig.stream.transport,
    isChannelRequest: false,
    isMalformedRequest: false,
    parseArguments() {
      try {
        const parsed = parseArguments({ args, telefuncId, registerFile, requestContext, gcRegistry })
        const requestExtensions = parseExtensions(envelope)
        if (isSuspicious) assertNoPrototypeKey([parsed.telefunctionArgs, requestExtensions])
        return { isMalformedRequest: false, ...parsed, requestExtensions }
      } catch (err) {
        return refuseMalformed(err, runContext)
      }
    },
  }
}

/** What the page sent makes no sense. Any other error is the server's own. */
function refuseMalformed(err: unknown, runContext: RunContext): { isMalformedRequest: true } {
  if (!(err instanceof ProtocolViolationError)) throw err
  logParseError(`Telefunc request body couldn't be parsed. Parse error: ${err.message}.`, runContext)
  return { isMalformedRequest: true }
}

function parseJson(text: string): unknown {
  try {
    return JSON.parse(text)
  } catch (err) {
    throw new ProtocolViolationError(String(err))
  }
}

/** A call of a telefunction passed in `telefunctions` names no file. */
function parseFilePath(envelope: object): string | undefined {
  if (!hasProp(envelope, 'file')) return undefined
  const { file } = envelope
  assertProtocol(typeof file === 'string' && isPosixPath(file) && isTelefuncFilePath(file), '`file` is not a path')
  return file
}

/** The call's `wants` describe the page's broadcasts on all its connections. */
function parseWants(envelope: object): CallWant[] | undefined {
  if (!hasProp(envelope, 'wants')) return undefined
  const { wants } = envelope
  assertProtocol(Array.isArray(wants) && wants.every(isCallWant), 'unexpected `wants`')
  return wants
}

function parseStreamTransport(envelope: object): StreamTransport | undefined {
  if (!hasProp(envelope, 'stream', 'object') || !hasProp(envelope.stream, 'transport')) return undefined
  const { transport } = envelope.stream
  if (!isStreamTransport(transport)) return undefined
  return transport
}

function parseExtensions(envelope: object): RequestExtensions {
  if (!hasProp(envelope, 'extensions', 'object') || envelope.extensions === null) return {}
  try {
    return parseTransform(envelope.extensions) as RequestExtensions
  } catch (err) {
    throw new ProtocolViolationError(String(err))
  }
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
