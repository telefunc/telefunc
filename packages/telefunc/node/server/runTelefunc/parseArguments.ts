export { parseArguments }

import { parseTransform, type Reviver } from '@brillout/json-serializer/parse'
import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { assert } from '../../../utils/assert.js'
import { type GcRegistry, getRequestGcRegistry } from '../../../utils/GcRegistry.js'
import { hasProp } from '../../../utils/hasProp.js'
import { isObjectOrFunction } from '../../../utils/isObjectOrFunction.js'
import { toPathKey } from '../../../utils/pathKey.js'
import { wrapProxy } from '../../../utils/wrapProxy.js'
import { ServerChannel } from '../../../wire-protocol/channel/server/ServerChannel.js'
import { MAX_CHANNELS_PER_CONNECTION } from '../../../wire-protocol/constants.js'
import { createRequestReviver, resolveDeferredRevivals } from '../../../wire-protocol/values/server/request/registry.js'
import type { ReviverType, ServerReviverContext } from '../../../wire-protocol/values/types.js'
import { isChannelId } from '../../../wire-protocol/wire/payloads.js'
import { ProtocolViolationError, assertProtocol } from '../../../wire-protocol/wire/protocolViolation.js'
import type { RequestContext } from '../context/requestContext.js'
import { getServerExtensionTypes } from '../serverConfig.js'
import { buildShieldValidators, getArgumentShields, type ShieldLogConfig } from '../shield.js'
import type { Telefunction } from '../types.js'
import { carryChannel } from './carryChannel.js'

type Call = {
  /** The call's metadata, as JSON has it */
  envelope: object
  telefunction: Telefunction
  telefuncId: TelefuncId
  registerFile: ServerReviverContext['registerFile']
  requestContext: RequestContext
  gcRegistry?: GcRegistry
  serverConfig: { log: { shieldErrors: ShieldLogConfig } }
}

type ParsedArguments = {
  telefunctionArgs: unknown[]
  requestExtensions: Record<string, Record<string, unknown>>
}

/** Makes the arguments of what the page sent, its files, functions, streams, ... among them. To call once the telefunc
 *  file is loaded, as it may add types of values. */
function parseArguments(call: Call): ParsedArguments {
  const { telefunction, telefuncId, registerFile, requestContext, serverConfig } = call
  const { reviver, deferreds } = createRequestReviver(getServerExtensionTypes().requestTypes)
  const envelope = parseValues(call.envelope, reviver)
  assertProtocol(hasProp(envelope, 'args', 'array'), '`args` is not an array')

  const baseContext = createBaseContext(registerFile, requestContext)
  const shieldCtx = { ...telefuncId, shieldErrors: serverConfig.log.shieldErrors }
  const getContext = (path: string[]): ServerReviverContext => {
    const validators = buildShieldValidators(shieldsAt(path, telefunction), shieldCtx)
    return { ...baseContext, validators }
  }

  // A Worker request's timers end with it, and its I/O belongs to it: without a Durable Object's, it needs its own.
  const gcRegistry = call.gcRegistry ?? getRequestGcRegistry()
  resolveDeferredRevivals(envelope.args, deferreds, getContext, (revived) =>
    handOut(revived, gcRegistry, requestContext),
  )
  return { telefunctionArgs: envelope.args, requestExtensions: parseExtensions(envelope) }
}

function parseValues(envelope: object, reviver: Reviver): unknown {
  try {
    return parseTransform(envelope, { reviver })
  } catch (err) {
    throw new ProtocolViolationError(String(err))
  }
}

function parseExtensions(envelope: object): ParsedArguments['requestExtensions'] {
  if (!hasProp(envelope, 'extensions', 'object') || envelope.extensions === null) return {}
  return envelope.extensions as ParsedArguments['requestExtensions']
}

function createBaseContext(
  registerFile: ServerReviverContext['registerFile'],
  requestContext: RequestContext,
): Omit<ServerReviverContext, 'validators'> {
  // A call carries no more channels than its page's connection holds.
  let channels = 0
  const createChannel = <ClientToServer, ServerToClient>(opts: { id: string; ack?: boolean }) => {
    assertProtocol(isChannelId(opts.id) && opts.id !== '', 'channel id')
    assertProtocol(++channels <= MAX_CHANNELS_PER_CONNECTION, 'call over the channel cap')
    const channel = new ServerChannel<ClientToServer, ServerToClient>(opts)
    carryChannel(channel, requestContext)
    return channel
  }
  return {
    registerFile,
    createChannel,
    receiveStream: ({ channelId }) => createChannel({ id: channelId })._receiveStream(),
  }
}

/** The generated code of the telefunc file adds the shields as it loads. */
function shieldsAt(path: string[], telefunction: Telefunction): Record<string, unknown[]> {
  const shields = getArgumentShields(telefunction)
  const key = toPathKey(path)
  if (!shields || !Object.hasOwn(shields, key)) return {}
  return shields[key] ?? {}
}

/** Once the telefunction drops the value, it closes on the page too. */
function handOut(
  { value, unwrapped, close, abort }: ReturnType<ReviverType['revive']>,
  gcRegistry: GcRegistry,
  requestContext: RequestContext,
): object {
  assert(isObjectOrFunction(value))
  let handedOut = value
  if (!unwrapped) handedOut = wrapProxy(value)
  // The request context outlives the call: a closure made here and kept there would hold the value for good.
  const forget = gcRegistry.register(handedOut, close)
  requestContext.onClose(forget)
  requestContext.onCallFailed(close)
  requestContext.responseAbort.onAbort(abort)
  return handedOut
}
