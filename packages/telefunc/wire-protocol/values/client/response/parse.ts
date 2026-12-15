export { parseResponse }

import { parse } from '@brillout/json-serializer/parse'
import { assert } from '../../../../utils/assert.js'
import { isObject } from '../../../../utils/isObject.js'
import { hasProp } from '../../../../utils/hasProp.js'
import { isObjectOrFunction } from '../../../../utils/isObjectOrFunction.js'
import { createStreamingReviver } from './registry.js'
import type { ClientReviverContext, ReviverType, TypeContract } from '../../types.js'
import { setAbortController } from '../../../../client/abort.js'
import { setCloseHandlers, addExtraCloseHandlers, type CloseHandler } from '../../../../client/close.js'
import type { CallAbort } from '../../../../client/remoteTelefunctionCall/CallAbort.js'
import { ownValue } from '../../ownValue.js'
import { InlineStreamReader } from './InlineStreamReader.js'
import { FrameDemuxer } from './FrameDemuxer.js'
import { PendingValue, resolvePendingValues } from './PendingValue.js'
import { ClientChannel, type ConnectionOptions } from '../../../channel/client/ClientChannel.js'
import { ClientBroadcast } from '../../../channel/client/ClientBroadcast.js'
import { tetherResolved, wrapProxy } from '../../../../utils/wrapProxy.js'
import { isPendingCall } from '../../../../utils/isAsyncGenerator.js'
import { ChannelStreamSource } from '../../ChannelStreamSource.js'
import { throwStreamError } from '../throwStreamError.js'
import { textDecoder } from '../../../wire/envelope.js'

// ===== Types =====

type CallContext = {
  telefunctionName: string
  telefuncFilePath?: string
  abort: CallAbort
  requestCloseHandlers: CloseHandler[]
  extensionResponseTypes: ReviverType<TypeContract, ClientReviverContext>[]
}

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
  const contentType = response.headers.get('content-type') ?? ''
  const isStreaming = contentType.includes('application/octet-stream') || contentType.includes('text/event-stream')

  // HTTP streaming (binary / SSE)
  if (isStreaming) {
    assert(response.body)
    const reader = response.body.getReader() as ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>>
    const streamReader = new InlineStreamReader(reader, callContext, contentType.includes('text/event-stream'))
    const metaText = textDecoder.decode(await streamReader.readMetadata())
    return reviveResponse(metaText, callContext, connection, streamReader)
  }

  // Text response: plain or channel-pump streaming (each streaming value owns its own channel).
  const body = await response.text()
  return reviveResponse(body, callContext, connection, null)
}

// ===== Response revival =====

async function reviveResponse(
  body: string,
  callContext: CallContext,
  connection: ConnectionOptions,
  bodyStreamReader: InlineStreamReader | null,
): Promise<unknown> {
  const { extensionResponseTypes } = callContext
  const closeHandlers = new WeakMap<object, () => void>()

  const pendingValues: PendingValue<unknown>[] = []
  let demuxer: FrameDemuxer | undefined
  const context: ClientReviverContext = {
    createChannel(opts) {
      return new ClientChannel({
        channelId: opts.channelId,
        ack: opts.ack,
        maxFrameBytes: opts.maxFrameBytes,
        connection,
      })
    },
    createBroadcast(opts) {
      return new ClientBroadcast({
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
        const channel = new ClientChannel({ channelId: metadata.channelId, connection })
        return new ChannelStreamSource(channel, { throwError: (payload) => throwStreamError(payload, callContext) })
      }
      assert(hasProp(metadata, '__index', 'number'))
      assert(bodyStreamReader, 'Unexpected receiveStream call in non-streaming response')
      demuxer ??= new FrameDemuxer(bodyStreamReader, callContext.telefunctionName)
      return demuxer.create(metadata.__index)
    },
  }

  const allCloseHandlers = [...callContext.requestCloseHandlers]

  const reviver = createStreamingReviver(
    context,
    function handOut(revived) {
      const { value, abort, close, closeCall, onEnd } = revived
      allCloseHandlers.push(close)

      if (value instanceof PendingValue) {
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
    extensionResponseTypes,
  )

  let parsed: unknown
  try {
    parsed = parse(body, { reviver })
    if (pendingValues.length > 0) {
      parsed = await resolvePendingValues(parsed, pendingValues, (value) => closeHandlers.has(value))
    }
    demuxer?.valuesHandedOut()
  } catch (err) {
    for (const close of allCloseHandlers) close()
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
