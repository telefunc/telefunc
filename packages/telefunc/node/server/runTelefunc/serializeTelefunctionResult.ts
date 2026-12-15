export { serializeTelefunctionResult }

import { stringify } from '@brillout/json-serializer/stringify'
import { assert, assertUsage } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { lowercaseFirstLetter } from '../../../utils/lowercaseFirstLetter.js'
import { createStreamingReplacer } from '../../../wire-protocol/values/server/response/registry.js'
import { getAdapterMaxFrameBytes, getServerExtensionTypes } from '../serverConfig.js'
import { isObjectOrFunction } from '../../../utils/isObjectOrFunction.js'
import { ServerChannel } from '../../../wire-protocol/channel/server/ServerChannel.js'
import { buildShieldValidators, type ShieldValidators, type ValueShields, type ShieldLogConfig } from '../shield.js'
import { buildInlineResponseBody } from '../../../wire-protocol/values/server/response/StreamingResponseBody.js'
import { pumpProducerToChannel } from '../../../wire-protocol/values/server/response/ChannelResponseBody.js'
import { STREAM_TRANSPORT, type StreamTransport } from '../../../wire-protocol/constants.js'
import { encodeSseEvent } from '../../../wire-protocol/wire/SseEvents.js'
import type {
  ServerReplacerContext,
  StreamingProducer,
  StreamingValueServer,
} from '../../../wire-protocol/values/types.js'
import type { RequestContext } from '../context/requestContext.js'
import { carryChannel } from './carryChannel.js'
import type { AbortError } from '../Abort.js'
import { restoreContext, type Context } from '../context/context.js'
import type { Readable } from 'node:stream'
import { formatTelefuncId, type TelefuncId } from '../../../shared/TelefuncId.js'

function serializeTelefunctionResult(runContext: ResponseValuesRun & { telefunctionReturn: unknown }): SerializeResult {
  const bodyValue = runContext.telefunctionAborted
    ? { ret: runContext.telefunctionReturn, abort: true }
    : { ret: runContext.telefunctionReturn }
  const values = new ResponseValues(runContext, getAdapterMaxFrameBytes())
  const replacer = createStreamingReplacer(
    (value) => values.contextFor(value),
    (replaced) => values.onReplaced(replaced),
    getServerExtensionTypes().responseTypes,
  )
  let text: string
  try {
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
  context: Context
  requestContext: RequestContext
  streamTransport: StreamTransport
  useNodeStream: boolean
  telefunctionAborted: boolean
  serverConfig: { log: { shieldErrors: ShieldLogConfig } }
  valueShields?: ValueShields
}

/** A channel the response carries, or one a returned stream is pumped through. */
type Staged =
  | { channel: ServerChannel<any, any>; producer?: undefined }
  | { channel: ServerChannel; producer: StreamingProducer }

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

  constructor(
    run: ResponseValuesRun,
    private readonly maxFrameBytes: number | undefined,
  ) {
    this.run = run
  }

  /** The context the replacer of `value` stages what it carries through. */
  contextFor(value: unknown): ServerReplacerContext {
    return {
      createChannel: this.createChannel,
      registerChannel: this.registerChannel,
      sendStream: this.sendStream,
      validators: this.validatorsOf(value),
      maxFrameBytes: this.maxFrameBytes,
    }
  }

  /** A replaced value's `abort` ends it with the response, but for a channel an earlier response carried: this
   *  response fails, and the channel stays with its page. */
  onReplaced({ value, abort }: { value: unknown; abort: (abortError: AbortError) => void }): void {
    if (ServerChannel.isServerChannel(value) && value._wasRegistered) this.carriesAnEarlierChannel = true
    else this.run.requestContext.responseAbort.onAbort(abort)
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
    // Its page left while the telefunction ran: nobody gets this response.
    if (requestContext.abortSignal.aborted) {
      requestContext.responseAbort.abort()
      return { type: 'text', body: text }
    }
    this.started = true
    for (const staged of this.staged ?? []) this.start(staged)
    const streams = this.inline !== null || Boolean(this.staged?.some((staged) => staged.producer))
    const channels = this.staged !== null
    // Aborted calls stay unwrapped; the client reads 403 text directly with `parse()`.
    const namesCarried = !run.telefunctionAborted
    if (this.inline === null) {
      return {
        type: 'text',
        body: namesCarried && (streams || channels) ? withCarried(text, { streams, channels }) : text,
      }
    }
    return {
      type: 'streaming',
      body: buildInlineResponseBody({
        // A streamed response always carries streams.
        metadataSerialized: namesCarried && channels ? withCarried(text, { streams, channels }) : text,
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
    channel._validators = this.validatorsOf(channel)
    carryChannel(channel, requestContext)
  }

  private stage(staged: Staged): void {
    this.staged ??= []
    this.staged.push(staged)
  }

  private readonly createChannel = <ClientToServer, ServerToClient>(opts?: { ack?: boolean }) => {
    const channel = new ServerChannel<ClientToServer, ServerToClient>(opts)
    this.stage({ channel })
    return channel
  }

  private readonly registerChannel = (channel: ServerChannel<any, any>): void => {
    this.stage({ channel })
  }

  private readonly sendStream: ServerReplacerContext['sendStream'] = (createProducer, options) => {
    // Taken as it's serialized: a stream that can't be read fails the serialization, which ends what the response carries.
    const producer = producerInContext(createProducer(), this.run.context)
    const stream = {
      close() {},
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

  /** The shields of `value`, as validators that log what they refuse; none where it has none. */
  private validatorsOf(value: unknown): ShieldValidators {
    const { valueShields } = this.run
    const shields = valueShields && isObjectOrFunction(value) ? valueShields.get(value) : undefined
    if (!shields) return new Map()
    const { telefunctionName, telefuncFilePath, serverConfig } = this.run
    return buildShieldValidators(shields, {
      telefunctionName,
      telefuncFilePath,
      shieldErrors: serverConfig.log.shieldErrors,
    })
  }
}

/** The response's text behind what it carries: the client loads the code of streams and channels only for a response
 *  that names them. */
function withCarried(text: string, { streams, channels }: { streams: boolean; channels: boolean }): string {
  return `[${JSON.stringify({ streams: streams || undefined, channels: channels || undefined })},${text}]`
}

/** The pumps pull and cancel a generator or stream the telefunction returned in its request's context: each pull may
 *  resume the app's code, which otherwise runs in the context of whoever pulls. */
function producerInContext(producer: StreamingProducer, context: Context): StreamingProducer {
  return {
    next: () => restoreContext(context, () => producer.next()),
    cancel: (reason) => restoreContext(context, () => producer.cancel(reason)),
  }
}
