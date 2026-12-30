export { parseArguments }
export type { ParsedArguments }

import { parseTransform, type Reviver } from '@brillout/json-serializer/parse'
import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { assert } from '../../../utils/assert.js'
import { getRequestGcRegistry, type GcRegistry } from '../../../utils/GcRegistry.js'
import { isObjectOrFunction } from '../../../utils/isObjectOrFunction.js'
import { wrapProxy } from '../../../utils/wrapProxy.js'
import { ServerChannel } from '../../../wire-protocol/channel/server/ServerChannel.js'
import { MAX_CHANNELS_PER_CONNECTION } from '../../../wire-protocol/constants.js'
import { createRequestReviver, type RequestType } from '../../../wire-protocol/values/server/request/registry.js'
import type { ServerReviverContext } from '../../../wire-protocol/values/types.js'
import { isChannelId } from '../../../wire-protocol/wire/payloads.js'
import { ProtocolViolationError, assertProtocol } from '../../../wire-protocol/wire/protocolViolation.js'
import type { RequestContext } from '../context/requestContext.js'
import { getServerExtensionTypes } from '../serverConfig.js'
import { ValueShield } from '../shield/ValueShield.js'
import { carryChannel } from './carryChannel.js'
import { handleTelefunctionBug } from './validateTelefunctionError.js'

type Call = {
  /** As JSON has them */
  args: unknown[]
  telefuncId: TelefuncId
  registerFile: ServerReviverContext['registerFile']
  requestContext: RequestContext
  gcRegistry?: GcRegistry
}

type ParsedArguments = {
  telefunctionArgs: unknown[]
  /** The shields of the files, functions, streams, ... in the arguments */
  shields: ReadonlyMap<unknown, ValueShield>
}

/** Makes the arguments of what the page sent. To call once the telefunc file is loaded, as it may add types of values.
 *  Throws if the page sent something else than arguments: what was made before is closed as the call fails. */
function parseArguments(call: Call): ParsedArguments {
  const { args, telefuncId, registerFile, requestContext } = call
  // A Worker request's timers end with it, and its I/O belongs to it: without a Durable Object's, it needs its own.
  const gcRegistry = call.gcRegistry ?? getRequestGcRegistry()
  const reviverContext = createReviverContext(registerFile, requestContext)
  const shields = new Map<unknown, ValueShield>()

  /** Once the telefunction drops the value, it closes on the page too. */
  function reviveArgument(type: RequestType, metadata: Record<string, unknown>) {
    const shield = new ValueShield(telefuncId)
    const { value, unwrapped, close, abort } = revive(type, metadata, { ...reviverContext, shield })
    assert(isObjectOrFunction(value))
    let handedOut = value
    if (!unwrapped) handedOut = wrapProxy(value)
    // The request context outlives the call: a closure made here and kept there would hold `shields`, and so each value.
    const forget = gcRegistry.register(handedOut, close)
    requestContext.onClose(forget)
    requestContext.onCallFailed(close)
    requestContext.responseAbort.track({ close, abort })
    shields.set(handedOut, shield)
    return handedOut
  }

  const reviver = createRequestReviver(getServerExtensionTypes().requestTypes, reviveArgument)
  const telefunctionArgs = parseValues(args, reviver)
  assert(Array.isArray(telefunctionArgs))
  return { telefunctionArgs, shields }
}

function parseValues(args: unknown[], reviver: Reviver): unknown {
  try {
    return parseTransform(args, { reviver })
  } catch (err) {
    throw new ProtocolViolationError(String(err))
  }
}

function createReviverContext(
  registerFile: ServerReviverContext['registerFile'],
  requestContext: RequestContext,
): Omit<ServerReviverContext, 'shield'> {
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

// Report errors thrown by extension code before the parser treats the request as malformed.
function revive(type: RequestType, metadata: Record<string, unknown>, context: ServerReviverContext) {
  try {
    return type.revive(metadata, context)
  } catch (err) {
    handleTelefunctionBug(err)
    throw err
  }
}
