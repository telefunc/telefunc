export { parsePeerText, mayHoldPrototypeKey, assertNoPrototypeKey }

import { parse } from '@brillout/json-serializer/parse'
import { getOwn } from '../../utils/getOwn.js'
import { isObject } from '../../utils/isObject.js'
import { isPlainObject } from '../../utils/isPlainObject.js'
import { ProtocolViolationError, assertProtocol } from './protocolViolation.js'

/** Peer-authored JSON: a parse failure is the peer's, so it surfaces as a protocol violation. */
function parsePeerText(text: string): unknown {
  let value: unknown
  try {
    value = parse(text)
  } catch {
    throw new ProtocolViolationError('peer payload is not parsable')
  }
  if (mayHoldPrototypeKey(text)) assertNoPrototypeKey(value)
  return value
}

/** Whether `assertNoPrototypeKey()` can refuse what `text` holds. JSON can also write a letter as `\u0070`. */
function mayHoldPrototypeKey(text: string): boolean {
  return text.includes('__proto__') || text.includes('prototype') || text.includes('\\u')
}

/** Refuses `{ __proto__: … }` and `{ constructor: { prototype: … } }`, wherever they are in `value`: an app that merges
 *  one into an object of its own can change all its objects. */
function assertNoPrototypeKey(value: unknown): void {
  assertProtocol(!holdsPrototypeKey(value), 'a value with `__proto__` or `constructor.prototype`')
}

function holdsPrototypeKey(value: unknown): boolean {
  if (Array.isArray(value)) return value.some(holdsPrototypeKey)
  if (value instanceof Map || value instanceof Set) return holdsPrototypeKey([...value])
  if (!isPlainObject(value)) return false
  if (Object.hasOwn(value, '__proto__')) return true
  const constructor = getOwn(value, 'constructor')
  if (isObject(constructor) && Object.hasOwn(constructor, 'prototype')) return true
  return Object.values(value).some(holdsPrototypeKey)
}
