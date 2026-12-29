export { parseArguments }
export type { ParsedArguments }

import { parseTransform } from '@brillout/json-serializer/parse'
import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { assert } from '../../../utils/assert.js'
import type { GcRegistry } from '../../../utils/GcRegistry.js'
import { isObjectOrFunction } from '../../../utils/isObjectOrFunction.js'
import { wrapProxy } from '../../../utils/wrapProxy.js'
import { createRequestReviver, type Revive } from '../../../wire-protocol/values/server/request/registry.js'
import type { ServerReviverContext } from '../../../wire-protocol/values/types.js'
import { ProtocolViolationError } from '../../../wire-protocol/wire/protocolViolation.js'
import type { RequestContext } from '../context/requestContext.js'
import { getServerExtensionTypes } from '../serverConfig.js'
import { LaterCheck } from '../shield/LaterCheck.js'
import { handleTelefunctionBug } from './validateTelefunctionError.js'

type Call = {
  /** As JSON has them */
  args: unknown[]
  telefuncId: TelefuncId
  requestContext: RequestContext
  gcRegistry: GcRegistry
  reviverContext: Omit<ServerReviverContext, 'later'>
}

type ParsedArguments = {
  telefunctionArgs: unknown[]
  /** The files, functions, streams, ... in the arguments, with what checks what the page sends for them later on */
  sent: ReadonlyMap<unknown, LaterCheck>
}

/** Throws if the page sent something else than arguments. What was made before is closed as the call fails. */
function parseArguments({ args, telefuncId, requestContext, gcRegistry, reviverContext }: Call): ParsedArguments {
  const sent = new Map<unknown, LaterCheck>()

  /** The telefunction gets the value in a wrapper: once it drops that, the value closes, and the page lets go of its own. */
  const handOut = (revive: Revive) => {
    const later = new LaterCheck(telefuncId)
    const { value, close, abort } = reportBug(() => revive({ ...reviverContext, later }))
    assert(isObjectOrFunction(value))
    const wrapper = wrapProxy(value)
    // The request context outlives the call: a closure made here and kept there would hold `sent`, and so each wrapper.
    const forget = gcRegistry.register(wrapper, close)
    requestContext.onClose(forget)
    requestContext.onCallFailed(close)
    requestContext.responseAbort.onAbort(abort)
    sent.set(wrapper, later)
    return wrapper
  }

  const reviver = createRequestReviver(getServerExtensionTypes().requestTypes, handOut)
  const telefunctionArgs = parseTransform(args, { reviver })
  assert(Array.isArray(telefunctionArgs))
  return { telefunctionArgs, sent }
}

/** Parsing fails for what a page sent, but not for the bug of a `revive()`. */
function reportBug<T>(revive: () => T): T {
  try {
    return revive()
  } catch (err) {
    if (!(err instanceof ProtocolViolationError)) handleTelefunctionBug(err)
    throw err
  }
}
