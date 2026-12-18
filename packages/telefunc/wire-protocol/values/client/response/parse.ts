export { parseResponse }

import { parseTransform } from '@brillout/json-serializer/parse'
import { assert } from '../../../../utils/assert.js'
import { isObject } from '../../../../utils/isObject.js'
import { hasProp } from '../../../../utils/hasProp.js'
import { isObjectOrFunction } from '../../../../utils/isObjectOrFunction.js'
import { createStreamingReviver } from './registry.js'
import type { ClientReviverContext, ReviverType, TypeContract } from '../../types.js'
import { setAbortController } from '../../../../client/abort.js'
import { setCloseHandlers, addExtraCloseHandlers, type CloseHandler } from '../../../../client/close.js'
import type { CallAbort } from '../../../../client/remoteTelefunctionCall/CallAbort.js'
import {
  loadClientCode,
  loadStreams,
  loadChannels,
  type ClientCode,
} from '../../../../client/remoteTelefunctionCall/loadClientCode.js'
import { ownValue } from '../../ownValue.js'
import type { InlineStreamReader } from './InlineStreamReader.js'
import type { FrameDemuxer } from './FrameDemuxer.js'
import { isPendingValue, resolvePendingValues, type PendingValue } from './PendingValue.js'
import type { ConnectionOptions } from '../../../channel/client/ClientChannel.js'
import { tetherResolved, wrapProxy } from '../../../../utils/wrapProxy.js'
import { isPendingCall } from '../../../../utils/isAsyncGenerator.js'
import { textDecoder } from '../../../wire/envelope.js'

// ===== Types =====

type CallContext = {
  telefunctionName: string
  telefuncFilePath?: string
  abort: CallAbort
  requestCloseHandlers: CloseHandler[]
  extensionResponseTypes: ReviverType<TypeContract, ClientReviverContext>[]
}

/** What a response's value carries beside plain data, which the server names before it. */
type Carries = { streams?: true; channels?: true }

// ===== Public entry point =====

/** Single entry point for all response transports.
 *
 *  Detects the transport from response headers / body and delegates to
 *  the right reviver — the caller never needs to know which transport
 *  was used.
 *
 *  - `application/octet-stream` → HTTP binary stream
 *  - `text/event-stream`        → SSE stream
 *  - text                       → plain or channel-pump streaming */
async function parseResponse(
  response: Response,
  callContext: CallContext,
  connection: ConnectionOptions,
): Promise<unknown> {
  const { raw, code, bodyStreamReader } = await readResponse(response, callContext)
  return reviveResponse(raw, { callContext, connection, bodyStreamReader, code })
}

/** The response's value, not yet revived, with the code that revives what it carries. */
async function readResponse(response: Response, callContext: CallContext) {
  const contentType = response.headers.get('content-type') ?? ''
  const isSse = contentType.includes('text/event-stream')
  const isStreaming = isSse || contentType.includes('application/octet-stream')
  const body = isStreaming ? response.body : null
  let bodyStreamReader: InlineStreamReader | null = null
  try {
    if (!isStreaming) {
      // Text response: plain or channel-pump streaming (each streaming value owns its own channel).
      const [carries, raw] = splitCarries(JSON.parse(await response.text()))
      const code = await loadClientCode(callContext.abort, carries)
      return { raw, code, bodyStreamReader }
    }
    // HTTP streaming (binary / SSE)
    assert(body)
    const streams = await loadStreams(callContext.abort)
    const reader = body.getReader() as ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>>
    bodyStreamReader = new streams.InlineStreamReader(reader, callContext, isSse)
    const [carries, raw] = splitCarries(JSON.parse(textDecoder.decode(await bodyStreamReader.readMetadata())))
    const channels = carries.channels ? await loadChannels(callContext.abort) : undefined
    return { raw, code: { streams, channels }, bodyStreamReader }
  } catch (err) {
    // The call fails before it hands out anything: what it sent and got ends.
    if (bodyStreamReader) bodyStreamReader.cancel()
    else body?.cancel().catch(() => {})
    closeValues(callContext.requestCloseHandlers)
    throw err
  }
}

/** Closes the values of a failing call: one that fails to close mustn't keep the next open or replace the call's error. */
function closeValues(closeHandlers: CloseHandler[]): void {
  for (const close of closeHandlers) void closeBestEffort(close)
}

async function closeBestEffort(close: CloseHandler): Promise<void> {
  try {
    await close()
  } catch {}
}

/** Only responses with staged channels come as `[carries, value]`; inline streams are identified by content type. */
function splitCarries(raw: unknown): [Carries, unknown] {
  return isRichEnvelope(raw) ? raw : [{}, raw]
}

function isRichEnvelope(raw: unknown): raw is [Carries, unknown] {
  if (!Array.isArray(raw) || raw.length !== 2) return false
  const [carries, value] = raw
  return isObject(carries) && isObject(value) && (hasProp(carries, 'streams') || hasProp(carries, 'channels'))
}

// ===== Response revival =====

async function reviveResponse(
  raw: unknown,
  {
    callContext,
    connection,
    bodyStreamReader,
    code,
  }: {
    callContext: CallContext
    connection: ConnectionOptions
    bodyStreamReader: InlineStreamReader | null
    code: ClientCode
  },
): Promise<unknown> {
  const { streams, channels } = code
  const closeHandlers = new WeakMap<object, () => void>()

  const pendingValues: PendingValue<unknown>[] = []
  let demuxer: FrameDemuxer | undefined
  const context: ClientReviverContext = {
    createChannel(opts) {
      assert(channels)
      return new channels.ClientChannel({
        channelId: opts.channelId,
        ack: opts.ack,
        maxFrameBytes: opts.maxFrameBytes,
        connection,
      })
    },
    createBroadcast(opts) {
      assert(channels)
      return new channels.ClientBroadcast({
        channelId: opts.channelId,
        key: opts.key,
        lossy: opts.lossy,
        maxFrameBytes: opts.maxFrameBytes,
        connection,
      })
    },
    receiveStream(metadata) {
      if (hasProp(metadata, 'channelId')) {
        assert(hasProp(metadata, 'channelId', 'string'))
        assert(channels)
        const channel = new channels.ClientChannel({ channelId: metadata.channelId, connection })
        return new channels.ChannelStreamSource(channel, {
          throwError: (payload) => channels.throwStreamError(payload, callContext),
        })
      }
      assert(hasProp(metadata, '__index', 'number'))
      assert(bodyStreamReader, 'Unexpected receiveStream call in non-streaming response')
      assert(streams)
      demuxer ??= new streams.FrameDemuxer(bodyStreamReader, callContext.telefunctionName)
      return demuxer.create(metadata.__index)
    },
  }

  const allCloseHandlers = [...callContext.requestCloseHandlers]

  const reviver = createStreamingReviver(
    context,
    function handOut(revived) {
      const { value, abort, close, closeCall, onEnd } = revived
      allCloseHandlers.push(close)

      if (isPendingValue(value)) {
        const forgetAbort = callContext.abort.onAbort(abort)
        // Settled, it has nothing left to abort. (Handling its rejection also suppresses unhandled-rejection noise if
        //  `parse()` throws before the pending values are awaited.)
        value.promise.then(forgetAbort, forgetAbort)
        pendingValues.push(value)
        return value
      }

      assert(isObjectOrFunction(value))
      const wrapper = wrapProxy(value)
      // A call's promise may resolve to a generator, which `close()` ends once the wrapper is collected
      if (isPendingCall(value)) tetherResolved(value, wrapper)
      ownValue(
        wrapper,
        { close, abort, onEnd },
        { abort: callContext.abort, gcRegistry: connection.session.gcRegistry },
      )
      closeHandlers.set(wrapper, closeCall ?? close)
      // This is what the user gets
      return wrapper
    },
    [...(streams?.responseTypes ?? []), ...(channels?.responseTypes ?? []), ...callContext.extensionResponseTypes],
  )

  let parsed: unknown
  try {
    parsed = parseTransform(raw, { reviver })
    if (pendingValues.length > 0) {
      parsed = await resolvePendingValues(parsed, pendingValues, (value) => closeHandlers.has(value))
    }
    demuxer?.valuesHandedOut()
  } catch (err) {
    closeValues(allCloseHandlers)
    throw err
  }
  if (!isObject(parsed)) return parsed

  const { ret } = parsed
  if (isObjectOrFunction(ret)) {
    setAbortController(ret, callContext.abort.controller)
    setCloseHandlers(ret, closeHandlers)
    addExtraCloseHandlers(ret, callContext.requestCloseHandlers)
  }

  return { ret }
}
