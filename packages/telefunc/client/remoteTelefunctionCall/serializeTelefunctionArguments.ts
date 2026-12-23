export { serializeTelefunctionArguments }

import { stringify } from '@brillout/json-serializer/stringify'
import { formatTelefuncId } from '../../shared/TelefuncId.js'
import { assert, assertUsage } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { lowercaseFirstLetter } from '../../utils/lowercaseFirstLetter.js'
import { createRequestReplacer } from '../../wire-protocol/values/client/request/registry.js'
import { encodeRequestEnvelope } from '../../wire-protocol/wire/envelope.js'
import { channelLifetime } from '../../wire-protocol/values/client/request/channelLifetime.js'
import { getRichCode, loadRichCode, type RichClientCode } from '../../wire-protocol/values/client/code.js'
import { getConnectionOptions } from './getConnectionOptions.js'
import { isObjectOrFunction } from '../../utils/isObjectOrFunction.js'
import { makeAbortError } from './errors.js'
import type { CallAbort } from './CallAbort.js'
import { ownValue } from '../../wire-protocol/values/ownValue.js'
import type { ChannelTransports, StreamTransport } from '../../wire-protocol/constants.js'
import type {
  ReplacerType,
  TypeContract,
  ClientReplacerContext,
  ChannelHandles,
} from '../../wire-protocol/values/types.js'
import { CloseHandler } from '../close.js'
import type { ClientChannel } from '../../wire-protocol/channel/client/ClientChannel.js'
import type { Session } from '../../wire-protocol/channel/client/Session.js'
import { randomUuid } from '../../utils/randomUuid.js'
import type { AbortError } from '../../shared/Abort.js'

type CallContext = {
  telefuncFilePath?: string
  telefunctionName: string
  stream?: { transport?: StreamTransport }
  channel: { transports: ChannelTransports }
  abort: CallAbort
  extensions?: Record<string, unknown>
  extensionRequestTypes: ReplacerType<TypeContract, ClientReplacerContext>[]
  connectionKey?: string
  channelIdleTimeout?: number
  headers: Record<string, string> | undefined
  fetch: typeof globalThis.fetch | undefined
  session: Session
}

type Replaced = { value: unknown } & ChannelHandles

/** A channel that opens once its code loaded. */
type PendingChannel = {
  open: (rich: RichClientCode) => void
  cancel: (abortError: AbortError) => void
}

type SerializeResult = {
  httpRequestBody: string | Blob
  requestCloseHandlers: CloseHandler[]
  /** Opens the arguments' channels, to await before the request goes. Null where none is left to open. */
  openPending: (() => Promise<void>) | null
}

/** `telefunctionArgs` stay out of `callContext`, which what the call returns may keep long after the call. */
function serializeTelefunctionArguments(callContext: CallContext, telefunctionArgs: unknown[]): SerializeResult {
  const dataMain: Record<string, unknown> = {
    name: callContext.telefunctionName,
    args: telefunctionArgs,
  }

  // A `createClient()` call names no file.
  if (callContext.telefuncFilePath !== undefined) {
    dataMain.file = callContext.telefuncFilePath
  }

  if (callContext.stream?.transport) {
    const { transport } = callContext.stream
    dataMain.stream = { transport }
  }

  if (callContext.extensions) {
    dataMain.extensions = callContext.extensions
  }

  const wants = callContext.session.unconfirmedWants()
  if (wants) dataMain.wants = wants

  const connection = getConnectionOptions(callContext)
  const files: Blob[] = []
  const requestCloseHandlers: CloseHandler[] = []
  const replacedValues: Replaced[] = []
  const pending: PendingChannel[] = []
  const loaded = getRichCode()

  const replacer = createRequestReplacer(
    {
      registerFile(body) {
        const index = files.length
        files.push(body)
        return index
      },
      createChannel<ClientToServer, ServerToClient>(
        opts: { ack?: boolean } | undefined,
        setup: (channel: ClientChannel<ClientToServer, ServerToClient>) => ChannelHandles | void,
      ) {
        const channelId = randomUuid()
        const lifecycle = createChannelLifecycle(channelId)
        const open = (rich: RichClientCode) => {
          const channel = new rich.ClientChannel<ClientToServer, ServerToClient>({
            channelId,
            ack: opts?.ack,
            connection,
          })
          lifecycle.bind(channelLifetime(channel))
          const handles = setup(channel)
          if (handles) lifecycle.bind(handles)
        }
        if (loaded) open(loaded)
        else pending.push({ open, cancel() {} })
        return lifecycle.result
      },
      sendStream(createProducer) {
        if (loaded) return loaded.pumpClientProducerToChannel(createProducer, connection)
        // Locks the stream at once: the app can't read it while the code loads.
        const producer = createProducer()
        const channelId = randomUuid()
        const lifecycle = createChannelLifecycle(channelId)
        pending.push({
          open: (rich) => lifecycle.bind(rich.pumpClientProducerToChannel(() => producer, connection, channelId)),
          cancel: (abortError) => producer.cancel(abortError),
        })
        const { close, abort } = lifecycle.result
        return { metadata: { channelId }, close, abort }
      },
    },
    (replaced) => replacedValues.push(replaced),
    callContext.extensionRequestTypes,
  )

  /** The call won't be made: ends what its arguments opened, or were to open. */
  const abandon = () => {
    for (const { cancel } of pending.splice(0)) cancel(makeAbortError(undefined, callContext))
    for (const { abort } of replacedValues.splice(0)) abort(makeAbortError(undefined, callContext))
  }

  const ownValues = () => {
    // Emptied, as `openPending` holds it: a value left in it can't be collected before `openPending` is.
    for (const { value, close, abort } of replacedValues.splice(0)) {
      // Track the user's actual value — when they drop all references to it, close.
      // (Unlike the response side, we don't create a value here; the user already
      //  holds the original, so it serves as its own GC anchor.)
      assert(isObjectOrFunction(value))
      ownValue(value, { close, abort }, { abort: callContext.abort, gcRegistry: callContext.session.gcRegistry })
      requestCloseHandlers.push(close)
    }
  }

  const openPending = async () => {
    try {
      const rich = await callContext.abort.race(loadRichCode())
      if (callContext.abort.signal.aborted) throw makeAbortError(undefined, callContext)
      for (const { open } of pending) open(rich)
    } catch (err) {
      abandon()
      if (callContext.abort.signal.aborted) return callContext.abort.rejectCall()
      throw err
    }
    pending.length = 0
    ownValues()
  }

  let dataMainSerialized: string
  try {
    dataMainSerialized = serialize(dataMain, callContext, replacer)
  } catch (err) {
    abandon()
    throw err
  }
  const httpRequestBody = files.length > 0 ? encodeRequestEnvelope(dataMainSerialized, files) : dataMainSerialized
  // Emptied like `replacedValues`, as `openPending` holds both.
  files.length = 0
  if (pending.length > 0) return { httpRequestBody, requestCloseHandlers, openPending }
  ownValues()
  return { httpRequestBody, requestCloseHandlers, openPending: null }
}

/** The `close()` and `abort()` of a channel that may open later. Out of the value's scope: the GC registry holds
 *  `close()` until the value is collected, so a `close()` that kept the value would keep it for good. */
function createChannelLifecycle(channelId: string) {
  let handles: ChannelHandles | null = null
  return {
    bind(opened: ChannelHandles) {
      handles = opened
    },
    result: {
      channelId,
      close: () => handles?.close(),
      abort: (abortError: AbortError) => handles?.abort(abortError),
    },
  }
}

type Replacer = Parameters<typeof stringify>[1] extends infer O ? (O extends { replacer?: infer R } ? R : never) : never
function serialize(dataMain: Record<string, unknown>, callContext: CallContext, replacer: Replacer): string {
  let serialized: string
  try {
    serialized = stringify(dataMain, { forbidReactElements: true, replacer })
  } catch (err) {
    assert(hasProp(err, 'message', 'string'))
    assertUsage(
      false,
      [
        `Cannot serialize arguments for telefunction ${formatTelefuncId(callContext)}.`,
        'Make sure that the arguments passed to telefunction calls are always serializable.',
        `Serialization error: ${lowercaseFirstLetter(err.message)}`,
      ].join(' '),
    )
  }
  assert(serialized)
  return serialized
}
