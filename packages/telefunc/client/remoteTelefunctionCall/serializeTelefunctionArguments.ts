export { serializeTelefunctionArguments }

import { stringify } from '@brillout/json-serializer/stringify'
import { formatTelefuncId } from '../../shared/TelefuncId.js'
import { assert, assertUsage } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { lowercaseFirstLetter } from '../../utils/lowercaseFirstLetter.js'
import { createRequestReplacer } from '../../wire-protocol/values/client/request/registry.js'
import { encodeRequestEnvelope } from '../../wire-protocol/wire/envelope.js'
import { pumpClientProducerToChannel } from '../../wire-protocol/values/client/request/pumpToChannel.js'
import { ClientChannel } from '../../wire-protocol/channel/client/ClientChannel.js'
import { getConnectionOptions } from './getConnectionOptions.js'
import { isObjectOrFunction } from '../../utils/isObjectOrFunction.js'
import { makeAbortError } from './errors.js'
import type { CallAbort } from './CallAbort.js'
import { ownValue } from '../../wire-protocol/values/ownValue.js'
import type { ChannelTransports, StreamTransport } from '../../wire-protocol/constants.js'
import type { ReplacerType, TypeContract, ClientReplacerContext } from '../../wire-protocol/values/types.js'
import type { CloseHandler } from '../close.js'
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

type Replaced = { value: unknown; close: () => Promise<void> | void; abort: (abortError: AbortError) => void }

type SerializeResult = {
  httpRequestBody: string | Blob
  requestCloseHandlers: CloseHandler[]
  /** The call's text, when its arguments are only values that serialize: given as `telefunctionArgs`, it's sent again. */
  serializedCall: string | undefined
  /** An argument, such as a callback or a stream, sends or receives through a channel. */
  usesChannels: boolean
}

/** `telefunctionArgs` stay out of `callContext`, which what the call returns may keep long after the call. */
function serializeTelefunctionArguments(
  callContext: CallContext,
  telefunctionArgs: unknown[] | string,
): SerializeResult {
  if (typeof telefunctionArgs === 'string') {
    const httpRequestBody = withRequestFields(telefunctionArgs, callContext)
    return { httpRequestBody, requestCloseHandlers: [], usesChannels: false, serializedCall: telefunctionArgs }
  }

  const dataMain: Record<string, unknown> = {
    name: callContext.telefunctionName,
    args: telefunctionArgs,
  }

  // A `createClient()` call names no file.
  if (callContext.telefuncFilePath !== undefined) {
    dataMain.file = callContext.telefuncFilePath
  }

  if (callContext.extensions) {
    dataMain.extensions = callContext.extensions
  }

  const connection = getConnectionOptions(callContext)
  const files: Blob[] = []
  const requestCloseHandlers: CloseHandler[] = []
  const replacedValues: Replaced[] = []
  let usesChannels = false

  const replacer = createRequestReplacer(
    {
      registerFile(body) {
        const index = files.length
        files.push(body)
        return index
      },
      createChannel(opts) {
        usesChannels = true
        return new ClientChannel({ channelId: randomUuid(), ack: opts?.ack, connection })
      },
      sendStream(createProducer) {
        usesChannels = true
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
  for (const { value, close, abort } of replacedValues) {
    // Track the user's actual value — when they drop all references to it, close.
    // (Unlike the response side, we don't create a value here; the user already
    //  holds the original, so it serves as its own GC anchor.)
    assert(isObjectOrFunction(value))
    ownValue(value, { close, abort }, { abort: callContext.abort, gcRegistry: callContext.session.gcRegistry })
    requestCloseHandlers.push(close)
  }
  const text = withRequestFields(dataMainSerialized, callContext)
  const httpRequestBody = files.length > 0 ? encodeRequestEnvelope(text, files) : text
  const serializedCall = replacedValues.length === 0 ? dataMainSerialized : undefined
  return { httpRequestBody, requestCloseHandlers, usesChannels, serializedCall }
}

/** `serializedCall`, an object's JSON, with what each request says anew: its stream transport, and the wants the page has
 *  then. */
function withRequestFields(serializedCall: string, { stream, session }: CallContext): string {
  const fields: Record<string, unknown> = {}
  if (stream?.transport) fields.stream = { transport: stream.transport }
  const wants = session.unconfirmedWants()
  if (wants) fields.wants = wants
  if (Object.keys(fields).length === 0) return serializedCall
  return `${serializedCall.slice(0, -1)},${stringify(fields).slice(1)}`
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
