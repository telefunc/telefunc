export { serializeTelefunctionArguments }

import { stringify } from '@brillout/json-serializer/stringify'
import { formatTelefuncId } from '../../shared/TelefuncId.js'
import { assert, assertUsage } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { lowercaseFirstLetter } from '../../utils/lowercaseFirstLetter.js'
import { createRequestReplacer, type Claim, type Replaced } from '../../wire-protocol/values/client/request/registry.js'
import { encodeRequestEnvelope } from '../../wire-protocol/wire/envelope.js'
import {
  loadFeatures,
  loadedFeatures,
  loadedFeature,
  type Features,
} from '../../wire-protocol/values/client/loadFeatures.js'
import { getConnectionOptions } from './getConnectionOptions.js'
import type { ConnectionOptions } from '../../wire-protocol/channel/client/ClientChannel.js'
import { isObjectOrFunction } from '../../utils/isObjectOrFunction.js'
import { makeAbortError } from './errors.js'
import type { CallAbort } from './CallAbort.js'
import { ownValue } from '../../wire-protocol/values/ownValue.js'
import type { ChannelTransports, StreamTransport } from '../../wire-protocol/constants.js'
import type { ReplacerType, TypeContract, ClientReplacerContext } from '../../wire-protocol/values/types.js'
import { CloseHandler } from '../close.js'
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

/** The call's request, serialized at its invocation. `channelsOpened`: what its POST waits for while the page loads
 *  channels' code for the values it carries over channels of their own. */
type CallRequest = {
  httpRequestBody: string | Blob
  requestCloseHandlers: CloseHandler[]
  channelsOpened?: Promise<void>
}
type Claimed = { value: unknown; claim: Claim }

/** Serializes the call's arguments, once, at its invocation, into the body its request sends. `telefunctionArgs` stay
 *  out of `callContext`, which what the call returns may keep long after the call. */
function serializeTelefunctionArguments(callContext: CallContext, telefunctionArgs: unknown[]): CallRequest {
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
  const replacedValues: Replaced[] = []
  const claimed: Claimed[] = []

  const replacer = createRequestReplacer({
    context: {
      registerFile: (body) => files.push(body) - 1,
      createChannel(opts) {
        const { ClientChannel } = loadedFeature('channels')
        return new ClientChannel({ channelId: randomUuid(), ack: opts?.ack, connection })
      },
      sendStream(createProducer) {
        const { ClientChannel, pumpClientProducerToChannel } = loadedFeature('channels')
        // Open the channel first so a full connection rejects before locking the stream.
        return pumpClientProducerToChannel(createProducer, new ClientChannel({ channelId: randomUuid(), connection }))
      },
    },
    onReplaced: (replaced) => replacedValues.push(replaced),
    onClaimed: (value, claim) => claimed.push({ value, claim }),
    extensionTypes: callContext.extensionRequestTypes,
  })
  let dataMainSerialized: string
  try {
    dataMainSerialized = serialize(dataMain, callContext, replacer)
  } catch (err) {
    // The call won't be made: abort channels created for arguments serialized before the failure.
    for (const { abort } of replacedValues) abort(makeAbortError(undefined, callContext))
    throw err
  }
  const request: CallRequest = {
    httpRequestBody: files.length > 0 ? encodeRequestEnvelope(dataMainSerialized, files) : dataMainSerialized,
    requestCloseHandlers: [],
  }
  for (const replaced of replacedValues) attach(request, callContext, replaced)
  const { channels } = loadedFeatures()
  if (channels) openClaimed(claimed, channels, request, connection, callContext)
  else if (claimed.length > 0) request.channelsOpened = openClaimedOnceLoaded(claimed, request, connection, callContext)
  return request
}

/** Opens the channels of the values the call claimed. */
function openClaimed(
  claimed: Claimed[],
  channels: NonNullable<Features['channels']>,
  request: CallRequest,
  connection: ConnectionOptions,
  callContext: CallContext,
): void {
  try {
    for (const { value, claim } of claimed) attach(request, callContext, { value, ...claim.open(channels, connection) })
  } catch (err) {
    // The call won't be sent: its abort ends what it opened.
    callContext.abort.controller.abort()
    throw err
  }
}

async function openClaimedOnceLoaded(
  claimed: Claimed[],
  request: CallRequest,
  connection: ConnectionOptions,
  callContext: CallContext,
): Promise<void> {
  const { channels } = await loadFeatures(['channels'], callContext.abort)
  assert(channels)
  openClaimed(claimed, channels, request, connection, callContext)
}

/** Ties a value whose resources are live to its call: the call's abort aborts them, its end closes them, and so does
 *  the app dropping the value. */
function attach(request: CallRequest, callContext: CallContext, { value, close, abort }: Replaced): void {
  request.requestCloseHandlers.push(close)

  // The app's original value is the GC anchor.
  assert(isObjectOrFunction(value))
  ownValue(value, { close, abort }, { abort: callContext.abort, gcRegistry: callContext.session.gcRegistry })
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
