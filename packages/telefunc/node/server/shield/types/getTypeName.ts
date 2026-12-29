export { getTypeName }

import { scalars } from './scalars.js'

/** The types that `typeof` calls `object`. A `File` is also a `Blob`. */
const OBJECTS = [
  scalars.null,
  scalars.date,
  scalars.regExp,
  scalars.uint8Array,
  scalars.file,
  scalars.blob,
  scalars.readableStream,
]

/** What a refusal calls a value */
function getTypeName(value: unknown): string {
  if (Array.isArray(value)) return 'array'
  if (value instanceof Map) return 'map'
  if (value instanceof Set) return 'set'
  const found = OBJECTS.find((type) => type.fits(value))
  return found?.name ?? typeof value
}
