export { serializeTelefunctionResult }

import { stringify } from '@brillout/json-serializer/stringify'
import { assert, assertUsage } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { lowercaseFirstLetter } from '../../../utils/lowercaseFirstLetter.js'
import {
  createStreamingDetector,
  createStreamingReplacer,
} from '../../../wire-protocol/values/server/response/registry.js'
import { getMaxMessageFrameBytes, getServerExtensionTypes } from '../serverConfig.js'
import { isObjectOrFunction } from '../../../utils/isObjectOrFunction.js'
import { ServerChannel } from '../../../wire-protocol/channel/server/ServerChannel.js'
import { ServerBroadcast } from '../../../wire-protocol/channel/server/ServerBroadcast.js'
import { ServerBroadcastEnd } from '../../../wire-protocol/channel/server/ServerBroadcastEnd.js'
import { getSessionToken } from '../../../wire-protocol/wire/requestKind.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { ValueShield } from '../shield/ValueShield.js'
import { findShielded } from '../shield/types/findShielded.js'
import type { Type } from '../shield/types/Type.js'
import { buildInlineResponseBody } from '../../../wire-protocol/values/server/response/StreamingResponseBody.js'
import { pumpProducerToChannel } from '../../../wire-protocol/values/server/response/ChannelResponseBody.js'
import { STREAM_TRANSPORT, type StreamTransport } from '../../../wire-protocol/constants.js'
import { encodeSseEvent } from '../../../wire-protocol/wire/SseEvents.js'
import type {
  ServerReplacerContext,
  StreamingProducer,
  StreamingValueServer,
} from '../../../wire-protocol/values/types.js'
import { stringifyValue } from '../../../wire-protocol/channel/channel.js'
import type { RequestContext } from '../context/requestContext.js'
import { carryChannel } from './carryChannel.js'
import type { ValueLifetime } from '../../../wire-protocol/values/ownValue.js'
import { isAsyncGenerator, isPendingCall } from '../../../utils/isAsyncGenerator.js'
import type { AbortError } from '../Abort.js'
import { restoreContext, type Context } from '../context/context.js'
import type { Readable } from 'node:stream'
import { formatTelefuncId, type TelefuncId } from '../../../shared/TelefuncId.js'

function serializeTelefunctionResult(
  runContext: ResponseValuesRun & { telefunctionAborted: boolean },
): SerializeResult {
  const bodyValue = runContext.telefunctionAborted
    ? { ret: runContext.telefunctionReturn, abort: true }
    : { ret: runContext.telefunctionReturn }
  const values = new ResponseValues(runContext, getMaxMessageFrameBytes())
  const replacer = createStreamingReplacer(values, getServerExtensionTypes().responseTypes)
  let text: string
  try {
    values.addTypes()
    text = stringify(bodyValue, { forbidReactElements: true, replacer })
  } catch (err: unknown) {
    runContext.requestContext.responseAbort.abort()
    assert(hasProp(err, 'message', 'string'))
    assertUsage(
      false,
      [
        `Cannot serialize value returned by telefunction ${formatTelefuncId(runContext)}.`,
        'Make sure that telefunctions always return a serializable value.',
        `Serialization error: ${lowercaseFirstLetter(err.message)}`,
      ].join(' '),
    )
  }
  return values.finish(text)
}

type SerializeResult =
  | { type: 'text'; body: string }
  | {
      type: 'streaming'
      body: Readable | ReadableStream<Uint8Array<ArrayBuffer>>
      streamTransport: StreamTransport
    }

type ResponseValuesRun = TelefuncId & {
  telefunctionReturn: unknown
  context: Context
  requestContext: RequestContext
  streamTransport: StreamTransport
  useNodeStream: boolean
  /** The type of `telefunctionReturn`: it says where the functions and channels in it are. */
  resultType?: Type
  /** Whether functions in it take any arguments, as those of the telefunction */
  isUnchecked?: boolean
}

/** A channel the response carries, or one a returned stream is pumped through. */
type Staged =
  | { channel: ServerChannel<any, any>; producer?: undefined }
  | { channel: ServerChannel; producer: StreamingProducer }

/** All that a telefunction returns was made on the server. */
const OWN = { has: () => true }

/** What one response carries beside its text: the channels and streams its values were replaced with. They're staged
 *  as the response is serialized and started by `finish` once it is sure to go; a response that fails, or whose page
 *  left, ends what only it would carry, and a channel an earlier response carried stays with its page. */
class ResponseValues {
  private readonly run: ResponseValuesRun
  private staged: Staged[] | null = null
  private inline: StreamingValueServer[] | null = null
  private started = false
  /** The response holds a channel an earlier response carried. */
  private carriesAnEarlierChannel = false
  private readonly states = new Map<symbol, unknown>()
  private page: string | undefined
  private readonly shields = new WeakMap<object, ValueShield>()

  constructor(
    run: ResponseValuesRun,
    private readonly maxFrameBytes: number,
  ) {
    this.run = run
  }

  /** Each function and channel gets the types of the places that it's at. */
  addTypes(): void {
    const { resultType, telefunctionReturn } = this.run
    if (!resultType) return
    for (const [value, type] of findShielded(resultType, telefunctionReturn, OWN)) this.shieldOf(value).addType(type)
  }

  /** The context the replacer of `value` stages what it carries through. */
  contextFor(value: unknown): ServerReplacerContext {
    const values = this
    return {
      createChannel: (opts) => this.createChannel(opts),
      registerChannel: (channel) => this.stage({ channel }),
      serializeAnswer,
      createBroadcastChannel: () => this.createBroadcastChannel(),
      responseState: (key, init) => this.responseState(key, init),
      get page() {
        return (values.page ??= getSessionToken(values.run.requestContext.request) ?? crypto.randomUUID())
      },
      sendStream: (createProducer, options) => this.sendStream(value, createProducer, options),
      shield: this.shieldOf(value),
      maxFrameBytes: this.maxFrameBytes,
      isRoot: value === this.run.telefunctionReturn,
    }
  }

  /** A replaced value's `abort` ends it with the response, but for a channel an earlier response carried: this
   *  response fails, and the channel stays with its page. */
  onReplaced(lifetime: ValueLifetime, value: unknown): void {
    const channel = getResponseChannel(value)
    if (channel?._wasRegistered) this.carriesAnEarlierChannel = true
    else this.run.requestContext.responseAbort.track(lifetime)
  }

  /** The response, serialized as `text`: what it carries starts, unless it can't go. */
  finish(text: string): SerializeResult {
    const { run } = this
    const { requestContext } = run
    if (this.carriesAnEarlierChannel) {
      requestContext.responseAbort.abort()
      assertUsage(
        false,
        [
          `The value returned by telefunction ${formatTelefuncId(run)} holds a channel that an earlier telefunction call returned.`,
          'A channel connects the server to one client: return a `new Channel()` from each call, and for many clients a `new BroadcastChannel({ key })` from each call, with the same `key`.',
        ].join(' '),
      )
    }
    // The page left or the call already answered with an Abort.
    if (requestContext.abortSignal.aborted || requestContext.responseAbort.aborted) {
      requestContext.responseAbort.abort()
      return { type: 'text', body: text }
    }
    this.started = true
    for (const staged of this.staged ?? []) this.start(staged)
    if (this.inline === null) return { type: 'text', body: text }
    return {
      type: 'streaming',
      body: buildInlineResponseBody({
        metadataSerialized: text,
        producers: this.inline,
        telefuncId: run,
        abortSignal: requestContext.abortSignal,
        responseAbort: requestContext.responseAbort,
        onComplete: requestContext.trackPending(),
        encodeFrame: run.streamTransport === STREAM_TRANSPORT.SSE_INLINE ? encodeSseEvent : (frame) => frame,
        useNodeStream: run.useNodeStream,
      }),
      streamTransport: run.streamTransport,
    }
  }

  private start({ channel, producer }: Staged): void {
    const { requestContext } = this.run
    if (producer) {
      void pumpProducerToChannel(channel, producer, this.run, requestContext.trackPending())
      return
    }
    channel._shield = this.shieldOf(channel)
    carryChannel(channel, requestContext)
  }

  private stage(staged: Staged): void {
    this.staged ??= []
    this.staged.push(staged)
  }

  private createChannel<ClientToServer, ServerToClient>(opts?: { ack?: boolean }) {
    const channel = new ServerChannel<ClientToServer, ServerToClient>(opts)
    this.stage({ channel })
    return channel
  }

  private createBroadcastChannel(): ServerBroadcastEnd {
    const channel = new ServerBroadcastEnd()
    this.stage({ channel })
    return channel
  }

  private responseState<T>(key: symbol, init: () => T): T {
    return getOrCreate(this.states, key, init) as T
  }

  private sendStream(value: unknown, createProducer: () => StreamingProducer, options?: { eager: true }) {
    // Taken as it's serialized: a stream that can't be read fails the serialization, which ends what the response carries.
    const producer = producerInContext(createProducer(), this.run.context)
    const stream = {
      close() {
        if (value instanceof ReadableStream || isAsyncGenerator(value) || isPendingCall(value)) producer.cancel()
      },
      abort: (abortError: AbortError) => {
        if (!this.started) producer.cancel(abortError)
      },
    }
    if (this.run.streamTransport === STREAM_TRANSPORT.CHANNEL) {
      const channel = new ServerChannel()
      this.stage({ channel, producer })
      return { metadata: { channelId: channel.id }, ...stream }
    }
    this.inline ??= []
    const index = this.inline.length
    this.inline.push({ producer, index, eager: options?.eager === true })
    return { metadata: { __index: index }, ...stream }
  }

  private shieldOf(value: unknown): ValueShield {
    const { telefunctionName, telefuncFilePath, isUnchecked } = this.run
    const create = () => new ValueShield({ telefunctionName, telefuncFilePath }, isUnchecked)
    if (!isObjectOrFunction(value)) return create()
    return getOrCreate(this.shields, value, create)
  }
}

/** What a returned function answers. It holds nothing that lives longer than the call, such as a channel. */
function serializeAnswer(answer: unknown): string {
  const isStreaming = createStreamingDetector(getServerExtensionTypes().responseTypes)
  return stringifyValue(answer, 'returned', answer, isStreaming)
}

function getResponseChannel(value: unknown): ServerChannel | undefined {
  if (ServerChannel.isServerChannel(value)) return value
  if (ServerBroadcast.isServerBroadcast(value)) return value._end
}

/** The pumps pull and cancel a generator or stream the telefunction returned in its request's context: each pull may
 *  resume the app's code, which otherwise runs in the context of whoever pulls. */
function producerInContext(producer: StreamingProducer, context: Context): StreamingProducer {
  return {
    next: () => restoreContext(context, () => producer.next()),
    cancel: (reason) => restoreContext(context, () => producer.cancel(reason)),
  }
}
