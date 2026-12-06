export { serializeTelefunctionArguments }

import { formatTelefuncId } from '../../shared/TelefuncId.js'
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
import type { Session } from '../../wire-protocol/channel/client/Session.js'
import { noop } from '../../utils/noop.js'
import { randomUuid } from '../../utils/randomUuid.js'
import type { AbortError } from '../../shared/Abort.js'

type CallContext = {
  telefuncFilePath: string
  telefunctionName: string
  stream?: { transport?: StreamTransport }
  channel: { transports: ChannelTransports }
  abortController: AbortController
  retain?: () => () => void
  extensions?: Record<string, unknown>
  extensionRequestTypes: ReplacerType<TypeContract, ClientReplacerContext>[]
  connectionKey?: string
  channelIdleTimeout?: number
  headers?: Record<string, string> | null
  telefuncUrl: string
  session: Session
  fetch: typeof globalThis.fetch
}

type Replaced = Parameters<Parameters<typeof createRequestReplacer>[1]>[0]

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

  const wants = ClientConnection.unconfirmedWants(callContext.session)
  if (wants) dataMain.wants = wants

  const connection = getConnectionOptions(callContext)
  const files: Blob[] = []
  const requestCloseHandlers: CloseHandler[] = []
  const replacedValues: Replaced[] = []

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
        return pumpClientProducerToChannel(createProducer, connection)
      },
    },
    (replaced) => replacedValues.push(replaced),
    callContext.extensionRequestTypes,
  )
  let dataMainSerialized: string
  try {
    dataMainSerialized = serialize(dataMain, callContext, replacer)
  } catch (err) {
    // The call won't be made: abort channels created for arguments serialized before the failure.
    for (const { abort } of replacedValues) abort(makeAbortError(undefined, callContext))
    throw err
  }
  for (const { value, close, abort, onEnd } of replacedValues) {
    if (close === noop) continue
    // Track the user's actual value — when they drop all references to it, close.
    // (Unlike the response side, we don't create a value here; the user already
    //  holds the original, so it serves as its own GC anchor.)
    assert(isObjectOrFunction(value))
    requestCloseHandlers.push(registerRequestCleanup(value, { close, abort, onEnd }, callContext))
  }
  const httpRequestBody = files.length > 0 ? encodeRequestEnvelope(dataMainSerialized, files) : dataMainSerialized
  return { httpRequestBody, requestCloseHandlers }
}

// Outside serializeTelefunctionArguments() and never capturing `value`: the GC registry keeps these closures, so they must not retain the value it tracks.
function registerRequestCleanup(
  value: object,
  { close, abort, onEnd }: Omit<Replaced, 'value'>,
  callContext: CallContext,
): CloseHandler {
  const releaseSignal = callContext.retain?.()
  let released = false
  let forgetAbort = noop
  const release = () => {
    if (released) return
    released = true
    forget()
    forgetAbort()
    forgetIdle?.()
    releaseSignal?.()
  }
  const closeValue = () => {
    release()
    return close()
  }
  const forget = callContext.session.gcRegistry.register(value, closeValue)
  const forgetIdle = callContext.session.isolated ? callContext.session.onIdle(release) : undefined
  forgetAbort = abortOnSignal(
    callContext.abortController.signal,
    (error) => {
      release()
      abort(error)
    },
    callContext,
  )
  onEnd?.(release)
  return closeValue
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
