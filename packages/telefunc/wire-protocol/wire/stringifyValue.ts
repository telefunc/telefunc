export { stringifyValue }

import { stringify } from '@brillout/json-serializer/stringify'
import { isObject } from '../../utils/isObject.js'
import { assertUsage } from '../../utils/assert.js'

/** What `stringifyValue()` serializes: `send()` and `publish()`'s data, a listener's answer, an abort reason. */
type ValueBy = 'send' | 'publish' | 'answer' | 'abort'
const REFUSED: Record<ValueBy, (which: string) => string> = {
  send: (which) =>
    `\`send()\` serializes its data as JSON, which turns ${which} into a plain object. Bytes go through \`sendBinary()\`, which takes a \`Uint8Array\`.`,
  publish: (which) =>
    `\`publish()\` serializes its data as JSON, which turns ${which} into a plain object. Bytes go through \`publishBinary()\`, which takes a \`Uint8Array\`.`,
  answer: (which) =>
    `A listener's answer is serialized as JSON, which turns ${which} into a plain object. Answer with a value JSON holds, or send the bytes with \`sendBinary()\` and answer with a reference to them.`,
  abort: (which) =>
    `An abort reason is serialized as JSON, which turns ${which} into a plain object. Abort with a plain value, such as a string or a code.`,
}

/** Serializes channel data as JSON, inside `frame` when given, and rejects nested binary values during the same pass. */
function stringifyValue(value: unknown, by: ValueBy, frame: unknown = value): string {
  return stringify(frame, {
    replacer(key, slot) {
      if (!isObject(slot)) return undefined
      if (!ArrayBuffer.isView(slot) && !isBytes(slot)) return undefined
      let name = toTag.call(slot).slice('[object '.length, -1)
      let at: string | null = null
      // Report the invalid bytes even if identifying their type or path throws.
      try {
        name = slot.constructor.name
        if (slot !== value) at = pathOf(value, this, key)
      } catch {}
      const refuse = REFUSED[by]
      if (slot === value) assertUsage(false, refuse(`this \`${name}\``))
      if (at === null) assertUsage(false, refuse(`a \`${name}\` in it`))
      assertUsage(false, refuse(`the \`${name}\` at \`${at}\``))
    },
  })
}

const toTag = Object.prototype.toString
const BYTES_TAGS = new Set(['[object ArrayBuffer]', '[object SharedArrayBuffer]', '[object Blob]', '[object File]'])
/** Recognizes binary objects from any realm and skips the tag check for local plain objects and arrays. */
function isBytes(value: object): boolean {
  const proto = Object.getPrototypeOf(value)
  if (proto === Object.prototype || proto === Array.prototype) return false
  return BYTES_TAGS.has(toTag.call(value))
}

/** Finds a property path through data properties so formatting a refusal never invokes an app getter. */
function pathOf(value: unknown, holder: object, key: string): string | null {
  const seen = new Set<object>()
  const step = (path: string | undefined, at: object, key: string): string => {
    if (Array.isArray(at)) return `${path ?? ''}[${Number(key)}]`
    if (path === undefined) return key
    return `${path}.${key}`
  }
  const search = (at: unknown, path?: string): string | null => {
    if (!isObject(at) || seen.has(at)) return null
    seen.add(at)
    if (at === holder) return step(path, at, key)
    for (const k of Object.keys(at)) {
      const field = Object.getOwnPropertyDescriptor(at, k)
      if (!field || !Object.hasOwn(field, 'value')) continue
      const found = search(field.value, step(path, at, k))
      if (found !== null) return found
    }
    return null
  }
  return search(value)
}
