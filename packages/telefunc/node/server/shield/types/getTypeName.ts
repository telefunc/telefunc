export { getTypeName }

import { isPlainObject } from '../../../../utils/isPlainObject.js'
import { scalars } from './scalars.js'

/** What `typeof` calls `object`. A `File` is also a `Blob`. */
const OBJECTS = ['null', 'date', 'regExp', 'uint8Array', 'file', 'blob', 'readableStream'] as const

/** What a refusal calls a value: of an instance of a class, `User` */
function getTypeName(value: unknown): string {
  if (Array.isArray(value)) return 'array'
  if (value instanceof Map) return 'map'
  if (value instanceof Set) return 'set'
  // `NaN`, `Infinity` and `Invalid Date`
  if (typeof value === 'number' && !scalars.number.fits(value)) return String(value)
  if (value instanceof Date && !scalars.date.fits(value)) return String(value)
  const name = OBJECTS.find((name) => scalars[name].fits(value)) ?? typeof value
  if (name !== 'object' || isPlainObject(value)) return name
  return Object.getPrototypeOf(value).constructor?.name ?? name
}
