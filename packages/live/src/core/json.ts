export { parseJson, printJson, memberOf, contains, hasKey, isScalar, JsonNumber }
export type { Json }

import { numberKey } from './numbers.js'

/** A parsed JSON value, its numbers as written: `1.0` and `1` are one `jsonb`, but two texts (`->>`). */
type Json = null | boolean | string | JsonNumber | Json[] | JsonObject
type JsonObject = { [key: string]: Json }

class JsonNumber {
  readonly text: string
  constructor(text: string) {
    this.text = text
  }
}

/** `undefined` when `text` isn't JSON, or the engine doesn't tell how its numbers are written (Node.js before 21). */
function parseJson(text: string): Json | undefined {
  let areNumbersKnown = true
  const revive = (_key: string, value: unknown, context?: { source?: string }) => {
    if (typeof value !== 'number') return value
    areNumbersKnown &&= context?.source !== undefined
    return new JsonNumber(context?.source ?? '')
  }
  try {
    const json = JSON.parse(text, revive) as Json
    if (!areNumbersKnown) return undefined
    return json
  } catch {
    return undefined
  }
}

function printJson(json: Json): string {
  if (json instanceof JsonNumber) return json.text
  if (Array.isArray(json)) return `[${json.map(printJson).join()}]`
  if (!isObject(json)) return JSON.stringify(json)
  const members = Object.entries(json).map(([key, value]) => `${JSON.stringify(key)}:${printJson(value)}`)
  return `{${members.join()}}`
}

/** An object's member `key`, or an array's item at `key` when that's a number, counted from its end below 0. */
function memberOf(json: Json, key: string | number): Json | undefined {
  if (typeof key === 'number') {
    if (!Array.isArray(json)) return undefined
    return json.at(key)
  }
  if (!isObject(json) || !Object.hasOwn(json, key)) return undefined
  return json[key]
}

/** Whether `a` contains `b`, as `jsonb`'s `@>` tells: at the top, an array contains each of its strings and numbers
 *  too. */
function contains(a: Json, b: Json): boolean {
  if (Array.isArray(a) && !Array.isArray(b) && !isObject(b)) return a.some((item) => includes(item, b))
  return includes(a, b)
}

function includes(a: Json, b: Json): boolean {
  if (Array.isArray(a) && Array.isArray(b)) return b.every((item) => a.some((own) => includes(own, item)))
  if (isObject(a) && isObject(b))
    return Object.entries(b).every(([key, value]) => {
      const own = memberOf(a, key)
      return own !== undefined && includes(own, value)
    })
  if (a instanceof JsonNumber && b instanceof JsonNumber) return numberKey(a.text) === numberKey(b.text)
  return a === b
}

/** Whether `key` is an object's key, one of an array's strings, or the string `json` is (`jsonb`'s `?`). */
function hasKey(json: Json, key: string): boolean {
  if (Array.isArray(json)) return json.includes(key)
  return json === key || memberOf(json, key) !== undefined
}

function isScalar(json: Json): boolean {
  return !Array.isArray(json) && !isObject(json)
}

function isObject(json: Json): json is JsonObject {
  return typeof json === 'object' && json !== null && !Array.isArray(json) && !(json instanceof JsonNumber)
}
