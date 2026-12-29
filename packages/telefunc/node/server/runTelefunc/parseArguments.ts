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
import type { RequestContext } from '../context/requestContext.js'
import { getServerExtensionTypes } from '../serverConfig.js'
import { ValueShield } from '../shield/ValueShield.js'
import { handleTelefunctionBug } from './validateTelefunctionError.js'

type Call = {
  /** As JSON has them */
  args: unknown[]
  telefuncId: TelefuncId
  requestContext: RequestContext
  gcRegistry: GcRegistry
  reviverContext: Omit<ServerReviverContext, 'shield'>
}

type ParsedArguments = {
  telefunctionArgs: unknown[]
  /** The shields of the files, functions, streams, ... in the arguments */
  shields: ReadonlyMap<unknown, ValueShield>
}

/** Throws if the page sent something else than arguments. What was made before is closed as the call fails. */
function parseArguments({ args, telefuncId, requestContext, gcRegistry, reviverContext }: Call): ParsedArguments {
  const shields = new Map<unknown, ValueShield>()

  /** The telefunction gets the value in a wrapper: once it drops that, the value closes, also on the page. */
  const handOut = (revive: Revive) => {
    const shield = new ValueShield(telefuncId)
    const { value, close, abort } = reportBug(() => revive({ ...reviverContext, shield }))
    assert(isObjectOrFunction(value))
    const wrapper = wrapProxy(value)
    // The request context outlives the call: a closure made here and kept there would hold `shields`, and so each wrapper.
    const forget = gcRegistry.register(wrapper, close)
    requestContext.onClose(forget)
    requestContext.onCallFailed(close)
    requestContext.responseAbort.onAbort(abort)
    shields.set(wrapper, shield)
    return wrapper
  }

  const reviver = createRequestReviver(getServerExtensionTypes().requestTypes, handOut)
  const telefunctionArgs = parseTransform(args, { reviver })
  assert(Array.isArray(telefunctionArgs))
  return { telefunctionArgs, shields }
}

/** Parsing fails for what a page sent, but not for the bug of a `revive()`. */
function reportBug<T>(revive: () => T): T {
  try {
    return revive()
  } catch (err) {
    handleTelefunctionBug(err)
    throw err
  }
}
