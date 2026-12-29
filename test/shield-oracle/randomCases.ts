// Random types, and values that are of them or almost: one field changed, one item more, a key that objects inherit.

export { Random }

import { opaque, packageNames, setOwn, type Entry, type Ref } from './text.ts'

const KEYS = ['a', 'b', 'c', 'n-1', '1', 'constructor', '__proto__', 'toString']
const STRINGS = [
  '',
  'a',
  'b',
  '1',
  '-1',
  '0',
  '01',
  '1.5',
  '1e3',
  'n-1',
  'n-a',
  'n-',
  'a-1-b',
  '--',
  '-0',
  'a1',
  '1-1',
  '😀',
  '😀1',
]
/** What a page writes for `${number}`. The last ones aren't numbers. */
const NUMBERS = ['0', '1', '-1', '1.5', '-0', '01', '1e21', '1e+21', ' 1', '0x1f', '.5', '1.', '-', '', '1e999', 'x']
const TEXTS = ['', '-', 'n-', 'a', '--', '1']
const SCALARS = [
  ...['string', 'number', 'boolean', 'bigint', 'undefined', 'null', 'any', 'never', 'nonNullish', 'nonPrimitive'],
  ...['numericString', 'date', 'regExp', 'uint8Array', 'file', 'blob', 'readableStream', 'function'],
  ...packageNames,
]
const SHIELDED = ['function', 'function', 'function', 'channel', 'broadcast', 'instance', 'p', 'q']
const CONSTANTS: Entry[] = [
  { kind: 'const', value: 'a' },
  { kind: 'const', value: 'b' },
  { kind: 'const', value: 0 },
  { kind: 'const', value: 1 },
  { kind: 'const', value: true },
  { kind: 'bigint', digits: '1' },
]
const ANYTHING = [undefined, null, true, false, 0, 1, Number.NaN, Number.POSITIVE_INFINITY, 1n, 0n]
/** How deep a value goes */
const LEVELS = 4
/** How many members a union has, with those of the unions in it. The proven program asks each at each level again. */
const MOST_MEMBERS = 6

class Random {
  private state: number

  constructor(seed: number) {
    this.state = seed
  }

  /** A number below `end` (mulberry32) */
  below(end: number): number {
    this.state = (this.state + 0x6d2b79f5) | 0
    let mixed = Math.imul(this.state ^ (this.state >>> 15), 1 | this.state)
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed
    return Math.floor((((mixed ^ (mixed >>> 14)) >>> 0) / 2 ** 32) * end)
  }

  /** True once in `n` times */
  once(n: number): boolean {
    return this.below(n) === 0
  }

  pick<T>(items: readonly T[]): T {
    const item = items[this.below(items.length)]
    if (item === undefined && items.length === 0) throw new Error('Nothing to pick from')
    return item as T
  }

  times<T>(end: number, make: () => T): T[] {
    return Array.from({ length: this.below(end) }, make)
  }

  getTable(): Entry[] {
    const count = 1 + this.below(9)
    const entries = Array.from({ length: count }, (_, place) => this.getEntry(place, count))
    if (entries.some((_, place) => countMembers(entries, place) > MOST_MEMBERS)) return this.getTable()
    return entries
  }

  private getEntry(place: number, count: number): Entry {
    const ref = () => this.getRef(0, count)
    switch (this.below(12)) {
      case 0:
        return this.pick(CONSTANTS)
      case 1:
        return this.getTemplate()
      case 2:
      case 3:
      case 4:
        return this.getObjectType(ref, () => this.getKeyType(place, count))
      case 5:
        return this.getListType(ref)
      case 6:
        if (this.once(2)) return { kind: 'set', item: ref() }
        return { kind: 'map', item: ref() }
      case 7:
      case 8:
        return this.getShieldedType(ref)
      default:
        // Only later places, so that no union contains itself directly
        return { kind: 'union', members: this.times(5, () => this.getRef(place + 1, count)) }
    }
  }

  private getRef(start: number, end: number): Ref {
    if (start >= end || this.once(4)) return this.pick(SCALARS)
    return start + this.below(end - start)
  }

  private getTemplate(): Entry {
    const placeholders = [0, ...this.times(3, () => 0)].map(() => this.pick(['string', 'number', 'bigint']))
    return { kind: 'template', texts: ['', ...placeholders].map(() => this.pick(TEXTS)), placeholders }
  }

  private getObjectType(ref: () => Ref, key: () => Ref): Entry {
    const fields: Record<string, Ref> = {}
    for (const name of this.times(4, () => this.pick(KEYS))) setOwn(fields, name, ref())
    if (this.once(2)) return { kind: 'object', fields }
    return { kind: 'object', fields, indexes: this.times(3, () => ({ key: key(), value: ref() })) }
  }

  private getKeyType(place: number, count: number): Ref {
    if (this.once(4)) return this.getRef(place + 1, count)
    return this.pick(['string', 'numericString'])
  }

  private getListType(ref: () => Ref): Entry {
    const first = this.times(3, ref)
    if (this.once(3)) return { kind: 'list', first }
    if (this.once(2)) return { kind: 'list', first, rest: ref() }
    const last = this.times(3, ref)
    // The last one can be left out
    if (this.once(2)) last.push(this.pick(['undefined', 'any']))
    return { kind: 'list', first, rest: ref(), last }
  }

  private getShieldedType(ref: () => Ref): Entry {
    const shields: Record<string, Ref> = {}
    for (const name of ['a', 'b']) if (this.once(2)) shields[name] = ref()
    return { kind: 'shielded', value: this.pick(SHIELDED), shields }
  }

  /** A value that's of the type or almost */
  getValue(entries: readonly Entry[], ref: Ref, level = 0): unknown {
    if (this.once(25) || level > LEVELS) return this.getAnything(level)
    if (typeof ref === 'string') return this.getScalar(ref, level)
    const entry = entries[ref]
    const inner = (type: Ref) => this.getValue(entries, type, level + 1)
    switch (entry?.kind) {
      case 'const':
        return entry.value
      case 'bigint':
        return BigInt(entry.digits)
      case 'template':
        return this.fillTemplate(entry)
      case 'object':
        return this.getObject(entries, entry, inner)
      case 'list':
        return this.getList(entry, inner)
      case 'map':
        return new Map(this.times(3, () => this.getPair(inner(entry.item))))
      case 'set':
        return new Set(this.times(3, () => inner(entry.item)))
      case 'union':
        return this.getOfMembers(entries, entry.members, level)
      case 'shielded':
        return this.getScalar(String(entry.value), level)
      default:
        return this.getAnything(level)
    }
  }

  private getPair(item: unknown): [unknown, unknown] {
    if (Array.isArray(item)) return [item[0], item[1]]
    return [item, undefined]
  }

  /** Of one member, or with the fields of two */
  private getOfMembers(entries: readonly Entry[], members: Ref[], level: number): unknown {
    if (members.length === 0) return this.getAnything(level)
    const value = this.getValue(entries, this.pick(members), level)
    if (!isPlain(value) || this.once(2)) return value
    const other = this.getValue(entries, this.pick(members), level)
    if (!isPlain(other)) return value
    return mix(value, other)
  }

  private getObject(
    entries: readonly Entry[],
    type: Entry & { kind: 'object' },
    inner: (type: Ref) => unknown,
  ): object {
    const value = {}
    for (const [key, ref] of Object.entries(type.fields)) if (!this.once(8)) setOwn(value, key, inner(ref))
    for (const { key, value: ref } of type.indexes ?? []) {
      for (const name of this.times(3, () => this.getKey(entries, key))) setOwn(value, name, inner(ref))
    }
    if (this.once(6)) setOwn(value, this.pick(KEYS), this.getAnything(LEVELS))
    return value
  }

  private getKey(entries: readonly Entry[], ref: Ref): string {
    const key = this.getValue(entries, ref, LEVELS)
    if (typeof key === 'string') return key
    return this.pick(KEYS)
  }

  private getList(type: Entry & { kind: 'list' }, inner: (type: Ref) => unknown): unknown[] {
    const { first, rest, last = [] } = type
    const list = first.map(inner)
    if (rest !== undefined) list.push(...this.times(3, () => inner(rest)))
    list.push(...last.map(inner))
    if (this.once(8)) list.push(this.getAnything(LEVELS))
    if (this.once(8)) list.splice(this.below(list.length + 1), 1)
    // A page can leave out the last ones
    if (this.once(4)) list.length = this.below(list.length + 1)
    return list
  }

  private fillTemplate({ texts, placeholders }: Entry & { kind: 'template' }): string {
    const [start, ...others] = texts
    const filled = others.map((text, i) => {
      if (placeholders[i] === 'string') return this.pick(STRINGS) + text
      return this.pick(NUMBERS) + text
    })
    const text = [start, ...filled].join('')
    // `text.slice()` would leave half an emoji.
    const characters = [...text]
    if (this.once(4)) characters.splice(this.below(characters.length), 1)
    return characters.join('')
  }

  private getScalar(name: string, level: number): unknown {
    const kinds: Record<string, string> = {
      ...{ date: 'd', regExp: 'r', uint8Array: 'y', file: 'f', readableStream: 's', function: 'F' },
      ...{ channel: 'C', broadcast: 'W', p: 'p', q: 'q' },
    }
    const kind = kinds[name]
    if (kind !== undefined) return this.pick(opaque[kind] ?? [])
    switch (name) {
      case 'string':
        return this.pick(STRINGS)
      case 'numericString':
        return this.pick(['0', '1', '-1', '1.5'])
      case 'number':
        return this.below(3)
      case 'boolean':
        return this.once(2)
      case 'bigint':
        return BigInt(this.below(3))
      case 'undefined':
        return undefined
      case 'null':
        return null
      case 'blob':
        return this.pick([...(opaque.b ?? []), ...(opaque.f ?? [])])
      case 'instance':
        // An object that the page wrote
        if (this.once(4)) return this.getAnything(level)
        return this.pick([...(opaque.p ?? []), ...(opaque.q ?? [])])
      default:
        return this.getAnything(level)
    }
  }

  private getAnything(level: number): unknown {
    const inner = () => this.getAnything(level + 1)
    let choices = 7
    if (level > LEVELS) choices = 3
    switch (this.below(choices)) {
      case 0:
        return this.pick(ANYTHING)
      case 1:
        return this.pick(STRINGS)
      case 2:
        return this.pick(this.pick(Object.values(opaque)))
      case 3:
        return this.times(3, inner)
      case 4:
        return new Set(this.times(3, inner))
      case 5:
        return new Map(this.times(3, () => [inner(), inner()]))
      default: {
        const value = {}
        for (const key of this.times(3, () => this.pick(KEYS))) setOwn(value, key, inner())
        return value
      }
    }
  }
}

function countMembers(entries: readonly Entry[], ref: Ref): number {
  const entry = entries[Number(ref)]
  if (entry?.kind !== 'union') return 1
  return entry.members.reduce((count: number, member) => count + countMembers(entries, member), 0)
}

function isPlain(value: unknown): value is object {
  return typeof value === 'object' && value !== null && Object.getPrototypeOf(value) === Object.prototype
}

function mix(a: object, b: object): object {
  const mixed = {}
  for (const [key, field] of [...Object.entries(a), ...Object.entries(b)]) setOwn(mixed, key, field)
  return mixed
}
