export { serializeTelefunctionArguments }

import { stringify } from '@brillout/json-serializer/stringify'
import { formatTelefuncId } from '../../shared/TelefuncId.js'
import { assert, assertUsage } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { lowercaseFirstLetter } from '../../utils/lowercaseFirstLetter.js'
import {
  createRequestReplacer,
  abortRequestValues,
  type RequestValues,
} from '../../wire-protocol/values/client/request/registry.js'
import { encodeRequestEnvelope } from '../../wire-protocol/wire/envelope.js'
import { getConnectionOptions } from './getConnectionOptions.js'
import { makeAbortError } from './errors.js'
import { linkedChannels } from './loadClientCode.js'
import type { CallAbort } from './CallAbort.js'
import type { ChannelTransports, StreamTransport } from '../../wire-protocol/constants.js'
import type { ReplacerType, TypeContract, ClientReplacerContext } from '../../wire-protocol/values/types.js'
import type { Session } from '../../wire-protocol/channel/client/Session.js'
import { randomUuid } from '../../utils/randomUuid.js'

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

type SerializeResult = {
  httpRequestBody: string | Blob
  /** The values the request carries, which the call opens and owns before it sends the request. */
  requestValues: RequestValues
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
  const requestValues: RequestValues = { opened: [], pending: [] }

  const replacer = createRequestReplacer(
    {
      registerFile(body) {
        const index = files.length
        files.push(body)
        return index
      },
      createChannel(opts) {
        const { ClientChannel } = getLinkedChannels()
        return new ClientChannel({ channelId: randomUuid(), ack: opts?.ack, connection })
      },
      sendStream(createProducer) {
        const { pumpClientProducerToChannel } = getLinkedChannels()
        return pumpClientProducerToChannel(createProducer, { channelId: randomUuid(), connection })
      },
    },
    requestValues,
    callContext.extensionRequestTypes,
  )
  let dataMainSerialized: string
  try {
    dataMainSerialized = serialize(dataMain, callContext, replacer)
  } catch (err) {
    // The call won't be made: abort channels created for arguments serialized before the failure.
    abortRequestValues(requestValues.opened, makeAbortError(undefined, callContext))
    throw err
  }
  const httpRequestBody = files.length > 0 ? encodeRequestEnvelope(dataMainSerialized, files) : dataMainSerialized
  return { httpRequestBody, requestValues }
}

/** The channels code an extension opens a channel with as its value is serialized, before any call may have loaded it. */
function getLinkedChannels() {
  const channels = linkedChannels
  assertUsage(
    channels,
    "A client request extension tried to open a channel before Telefunc's channel code was loaded: import 'telefunc/__internal/channels' where the extension is registered.",
  )
  return channels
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
