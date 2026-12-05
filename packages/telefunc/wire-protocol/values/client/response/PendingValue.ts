export { PendingValue, isPendingValue }

import { isObject } from '../../../../utils/isObject.js'

const PENDING_VALUE = Symbol.for('telefuncPendingValue')

/** Revived value known only once `promise` resolves: the call waits for it and hands out the resolved value in its slot. */
class PendingValue<T> {
  readonly [PENDING_VALUE] = true
  constructor(readonly promise: Promise<T>) {}
}

function isPendingValue(value: unknown): value is PendingValue<unknown> {
  return isObject(value) && value[PENDING_VALUE] === true
}
