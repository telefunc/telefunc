export { serializeTelefunctionArguments }

import { stringify } from '@brillout/json-serializer/stringify'
import { formatTelefuncId } from '../../shared/TelefuncId.js'
import { assert, assertUsage } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { lowercaseFirstLetter } from '../../utils/lowercaseFirstLetter.js'
import { createRequestReplacer, type Claim, type Replaced } from '../../wire-protocol/values/client/request/registry.js'
import { encodeRequestEnvelope } from '../../wire-protocol/wire/envelope.js'
import { loadFeatures, loadedFeatures, loadedFeature } from '../../wire-protocol/values/client/loadFeatures.js'
import { getConnectionOptions } from './getConnectionOptions.js'
import type { ConnectionOptions } from '../../wire-protocol/channel/client/ClientChannel.js'
import { isObjectOrFunction } from '../../utils/isObjectOrFunction.js'
import { makeAbortError, throwIfAborted } from './errors.js'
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

/** The call's request, serialized at its invocation. `prepareChannels`: what it awaits before its POST where it claimed
 *  values carried over a channel of their own before the page loaded channels' code, to open their channels; it
 *  resolves to the headers its POST sends. */
type CallRequest = {
  httpRequestBody: string | Blob
  requestCloseHandlers: CloseHandler[]
  prepareChannels?: () => Promise<CallContext['headers']>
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
  let claimed: Claimed[] | undefined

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
    onClaimed(value, claim) {
      const { channels } = loadedFeatures()
      if (!channels) {
        claim.take?.()
        claimed ??= []
        claimed.push({ value, claim })
        return
      }
      replacedValues.push({ value, ...claim.open(channels, connection) })
    },
    extensionTypes: callContext.extensionRequestTypes,
  })
  let dataMainSerialized: string
  try {
    dataMainSerialized = serialize(dataMain, callContext, replacer)
  } catch (err) {
    // The call won't be made: abort channels created for arguments serialized before the failure, and let go of what
    // it claimed.
    for (const { abort } of replacedValues) abort(makeAbortError(undefined, callContext))
    claimed?.forEach(({ claim }) => claim.release?.(err))
    throw err
  }
  const request: CallRequest = {
    httpRequestBody: files.length > 0 ? encodeRequestEnvelope(dataMainSerialized, files) : dataMainSerialized,
    requestCloseHandlers: [],
  }
  for (const replaced of replacedValues) attach(request, callContext, replaced)
  if (claimed) request.prepareChannels = channelsPreparation(claimed, request, connection, callContext)
  return request
}

/** Loads channels' code for the values a call claimed before the page had it, then opens their channels. */
function channelsPreparation(
  claimed: Claimed[],
  request: CallRequest,
  connection: ConnectionOptions,
  callContext: CallContext,
): () => Promise<CallContext['headers']> {
  return async () => {
    try {
      // Read at the call's invocation; a throwing header getter fails the call as a failed load does.
      const headers = callContext.headers && { ...callContext.headers }
      await loadFeatures(['channels'], callContext)
      throwIfAborted(callContext)
      const { channels } = loadedFeatures()
      assert(channels)
      for (const { value, claim } of claimed) {
        attach(request, callContext, { value, ...claim.open(channels, connection) })
      }
      return headers
    } catch (err) {
      // The call won't be sent: its abort ends what it opened, and it lets go of what it claimed.
      callContext.abort.controller.abort()
      for (const { claim } of claimed) claim.release?.(err)
      throw err
    }
  }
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
