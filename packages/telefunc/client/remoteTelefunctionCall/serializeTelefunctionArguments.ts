export { serializeTelefunctionArguments }

import { stringify } from '@brillout/json-serializer/stringify'
import { assert, assertUsage } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { lowercaseFirstLetter } from '../../utils/lowercaseFirstLetter.js'
import { createRequestReplacer } from '../../wire-protocol/values/client/request/registry.js'
import { encodeRequestEnvelope } from '../../wire-protocol/wire/envelope.js'
import { pumpClientProducerToChannel } from '../../wire-protocol/values/client/request/pumpToChannel.js'
import { ClientChannel } from '../../wire-protocol/channel/client/ClientChannel.js'
import { ClientConnection } from '../../wire-protocol/channel/client/ClientConnection.js'
import { getConnectionOptions } from './getConnectionOptions.js'
import { isObjectOrFunction } from '../../utils/isObjectOrFunction.js'
import { abortOnSignal, makeAbortError } from './errors.js'
import type { ChannelTransports, StreamTransport } from '../../wire-protocol/constants.js'
import type { ReplacerType, TypeContract, ClientReplacerContext } from '../../wire-protocol/values/types.js'
import { CloseHandler } from '../close.js'
import { getGcRegistry } from '../../utils/GcRegistry.js'
import { randomUuid } from '../../utils/randomUuid.js'
import type { AbortError } from '../../shared/Abort.js'

type CallContext = {
  telefuncFilePath: string
  telefunctionName: string
  stream?: { transport?: StreamTransport }
  channel: { transports: ChannelTransports }
  abortController: AbortController
  extensions?: Record<string, unknown>
  extensionRequestTypes: ReplacerType<TypeContract, ClientReplacerContext>[]
  connectionKey?: string
  channelIdleTimeout?: number
  headers?: Record<string, string> | null
  telefuncUrl: string
}

type Replaced = { value: unknown; close: () => Promise<void> | void; abort: (abortError: AbortError) => void }

type SerializeResult = {
  httpRequestBody: string | Blob
  requestCloseHandlers: CloseHandler[]
}

/** `telefunctionArgs` stay out of `callContext`, which what the call returns may keep long after the call. */
function serializeTelefunctionArguments(callContext: CallContext, telefunctionArgs: unknown[]): SerializeResult {
  const dataMain: Record<string, unknown> = {
    file: callContext.telefuncFilePath,
    name: callContext.telefunctionName,
    args: telefunctionArgs,
  }

  if (callContext.stream?.transport) {
    const { transport } = callContext.stream
    dataMain.stream = { transport }
  }

  if (callContext.extensions) {
    dataMain.extensions = callContext.extensions
  }

  const wants = ClientConnection.unconfirmedWants(callContext.telefuncUrl)
  if (wants) dataMain.wants = wants

  const connection = getConnectionOptions(callContext)
  const abortSignal = callContext.abortController.signal
  const files: Blob[] = []
  const requestCloseHandlers: CloseHandler[] = []
  const replacedValues: Replaced[] = []
  const streams = new Set<ReadableStream>()
  const startPumps: (() => void)[] = []

  const replacer = createRequestReplacer(
    {
      registerFile(body) {
        const index = files.length
        files.push(body)
        return index
      },
      createChannel(opts) {
        return new ClientChannel({ channelId: randomUuid(), ack: opts?.ack, connection })
      },
      sendStream(createProducer) {
        const { start, ...stream } = pumpClientProducerToChannel(createProducer, connection)
        startPumps.push(start)
        return stream
      },
    },
    function onReplaced(replaced) {
      replacedValues.push(replaced)
      const { value } = replaced
      if (!(value instanceof ReadableStream)) return
      assertUsage(
        !streams.has(value),
        'A ReadableStream is given twice to one telefunction call, which can read it only once: give it once.',
      )
      streams.add(value)
    },
    callContext.extensionRequestTypes,
  )
  let dataMainSerialized: string
  try {
    dataMainSerialized = serialize(dataMain, callContext, replacer, startPumps)
  } catch (err) {
    // The call won't be made: the channels of the values serialized before the failure end, cancelling what they read.
    for (const { abort } of replacedValues) abort(makeAbortError(undefined, callContext))
    throw err
  }
  for (const { value, close, abort } of replacedValues) {
    // Track the user's actual value — when they drop all references to it, close.
    // (Unlike the response side, we don't create a value here; the user already
    //  holds the original, so it serves as its own GC anchor.)
    assert(isObjectOrFunction(value))
    getGcRegistry().register(value, close)
    abortOnSignal(abortSignal, abort, callContext)
    requestCloseHandlers.push(close)
  }
  const httpRequestBody = files.length > 0 ? encodeRequestEnvelope(dataMainSerialized, files) : dataMainSerialized
  return { httpRequestBody, requestCloseHandlers }
}

type Replacer = Parameters<typeof stringify>[1] extends infer O ? (O extends { replacer?: infer R } ? R : never) : never
function serialize(
  dataMain: Record<string, unknown>,
  callContext: CallContext,
  replacer: Replacer,
  startPumps: (() => void)[],
): string {
  let serialized: string
  try {
    serialized = stringify(dataMain, { forbidReactElements: true, replacer })
    // Only once nothing else can refuse the call does it read the app's streams: a producer failing to start fails it.
    for (const start of startPumps) start()
  } catch (err) {
    assert(hasProp(err, 'message', 'string'))
    assertUsage(
      false,
      [
        `Cannot serialize arguments for telefunction ${callContext.telefunctionName}() (${callContext.telefuncFilePath}).`,
        'Make sure that the arguments passed to telefunction calls are always serializable.',
        `Serialization error: ${lowercaseFirstLetter(err.message)}`,
      ].join(' '),
    )
  }
  assert(serialized)
  return serialized
}
