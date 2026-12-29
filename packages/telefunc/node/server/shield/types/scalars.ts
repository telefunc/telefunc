export { ScalarType, ConstType, TemplateType, UnreadableType, scalars, getScalar, packageTypes }
export type { Constant }

import { assert } from '../../../../utils/assert.js'
import { getGlobalObject } from '../../../../utils/getGlobalObject.js'
import { hasProp } from '../../../../utils/hasProp.js'
import { isCallable } from '../../../../utils/isCallable.js'
import { isObject } from '../../../../utils/isObject.js'
import { isObjectOrFunction } from '../../../../utils/isObjectOrFunction.js'
import { SERVER_BROADCAST_BRAND, SERVER_CHANNEL_BRAND } from '../../../../wire-protocol/channel/server/brands.js'
import { isLazyBlob, isLazyFile } from '../../../../wire-protocol/values/LazyFile.js'
import { isOfTemplate } from './isOfTemplate.js'
import { Mismatch } from './Mismatch.js'
import type { Type } from './Type.js'

/** A type that isn't made of others: `fits()` says it all. */
class ScalarType implements Type {
  constructor(
    readonly name: string,
    readonly fits: Fits,
  ) {}

  check(value: unknown): Mismatch | undefined {
    if (this.fits(value)) return undefined
    return new Mismatch(value, this)
  }

  getParts(): [] {
    return []
  }
}

type Constant = string | number | boolean | bigint | null | undefined

class ConstType extends ScalarType {
  constructor(constant: Constant) {
    super(formatConstant(constant), (value) => value === constant)
  }
}

/** `` `user_${number}` `` */
class TemplateType extends ScalarType {
  constructor(texts: string[], placeholders: string[]) {
    super(
      formatTemplate(texts, placeholders),
      (value) => typeof value === 'string' && isOfTemplate(value, texts, placeholders),
    )
  }
}

/** What the build couldn't read, in a function that a telefunction returned: no value is of it, and the log says why. */
class UnreadableType extends ScalarType {
  constructor(private readonly reason: string) {
    super(`a type that ${reason}`, () => false)
  }

  override check(value: unknown): Mismatch {
    const message = `Its type ${this.reason}, so every value is refused, see https://telefunc.com/shield`
    return new Mismatch(value, this, message)
  }
}

const scalars = {
  string: new ScalarType('string', (value) => typeof value === 'string'),
  number: new ScalarType('number', Number.isFinite),
  boolean: new ScalarType('boolean', (value) => typeof value === 'boolean'),
  bigint: new ScalarType('bigint', (value) => typeof value === 'bigint'),
  undefined: new ConstType(undefined),
  null: new ConstType(null),
  any: new ScalarType('any', () => true),
  never: new ScalarType('never', () => false),
  /** `{}` */
  nonNullish: new ScalarType('nonNullish', (value) => value !== undefined && value !== null),
  /** `object` */
  nonPrimitive: new ScalarType('object', isObjectOrFunction),
  channel: new ScalarType('channel', (value) => hasProp(value, SERVER_CHANNEL_BRAND)),
  broadcast: new ScalarType('broadcast', (value) => hasProp(value, SERVER_BROADCAST_BRAND)),
  /** An object that a package makes, and that it gave no name */
  instance: new ScalarType('object of a package', (value) => isObject(value) && !isFromTelefunc(value)),
  /** The keys of `Record<number, X>` */
  numericString: new ScalarType('numeric string', (value) => typeof value === 'string' && isNumberKey(value)),
  date: new ScalarType('date', (value) => value instanceof Date && !Number.isNaN(value.getTime())),
  regExp: new ScalarType('regExp', (value) => value instanceof RegExp),
  uint8Array: new ScalarType('uint8Array', (value) => value instanceof Uint8Array),
  file: new ScalarType('file', (value) => value instanceof File || isLazyFile(value)),
  blob: new ScalarType('blob', (value) => value instanceof Blob || isLazyBlob(value)),
  readableStream: new ScalarType('readableStream', (value) => value instanceof ReadableStream),
  function: new ScalarType('function', isCallable),
}

type Fits = Type['fits']

/** Whether `key` is what `String()` writes for a number: `5`, not `05`, as in TypeScript */
function isNumberKey(key: string): boolean {
  const number = Number(key)
  return Number.isFinite(number) && String(number) === key
}

function isFromTelefunc(value: unknown): boolean {
  const { file, blob, readableStream, channel, broadcast } = scalars
  return [file, blob, readableStream, channel, broadcast].some((type) => type.fits(value))
}

// Global, as a package can load another copy of this file than the one that checks. A copy recognizes only its own
// types, so it makes them itself.
const { packageTypes } = getGlobalObject('shield/types/scalars.ts', { packageTypes: new Map<string, Fits>() })

function getScalar(name: string): ScalarType {
  if (isBuiltin(name)) return scalars[name]
  const fits = packageTypes.get(name)
  assert(fits, name)
  return new ScalarType(name, fits)
}

function isBuiltin(name: string): name is keyof typeof scalars {
  return Object.hasOwn(scalars, name)
}

function formatConstant(constant: Constant): string {
  if (typeof constant === 'string') return JSON.stringify(constant)
  if (typeof constant === 'bigint') return `${constant}n`
  return String(constant)
}

function formatTemplate(texts: string[], placeholders: string[]): string {
  const [head = '', ...others] = texts
  const rest = others.map((text, i) => `\${${placeholders[i]}}${text}`)
  return [head, ...rest].join('')
}
