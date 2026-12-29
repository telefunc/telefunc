// Writes tables and values as text, for the proven program: Program.lean reads the same form.

export { writeTable, writeValue, made, opaque, packageNames, setOwn }
export type { Entry, Ref }

type Ref = number | string
type Entry =
  | { kind: 'const'; value: string | number | boolean }
  | { kind: 'bigint'; digits: string }
  | { kind: 'template'; texts: string[]; placeholders: string[] }
  | { kind: 'object'; fields: Record<string, Ref>; indexes?: { key: Ref; value: Ref }[] }
  | { kind: 'list'; first: Ref[]; rest?: Ref; last?: Ref[] }
  | { kind: 'map' | 'set'; item: Ref }
  | { kind: 'union'; members: Ref[] }
  | { kind: 'shielded'; value: Ref; shields: Record<string, Ref> }
  | { kind: 'unreadable'; reason: string }

const packageNames = ['p', 'q']
class PackageObject {
  readonly packageName: string

  constructor(packageName: string) {
    this.packageName = packageName
  }
}

// As in wire-protocol/channel/server/brands.ts
const CHANNEL: unique symbol = Symbol.for('telefunc.ServerChannel')
const BROADCAST: unique symbol = Symbol.for('ServerBroadcast')
class Channel {
  readonly [CHANNEL] = true
}
class Broadcast {
  readonly [BROADCAST] = true
}

/** What `opaque` holds for one of these: its kind in Program.lean, and which one it is */
const names = new WeakMap<object, string>()
/** Three of each kind of value that nothing looks into */
const opaque: Record<string, object[]> = {
  d: make('d', (i) => new Date(i)),
  D: make('D', () => new Date(Number.NaN)),
  r: make('r', () => /a/),
  y: make('y', () => new Uint8Array(1)),
  b: make('b', () => new Blob([])),
  f: make('f', () => new File([], 'a')),
  s: make('s', () => new ReadableStream()),
  F: make('F', () => () => {}),
  C: make('C', () => new Channel()),
  W: make('W', () => new Broadcast()),
  p: make('p', () => new PackageObject('p')),
  q: make('q', () => new PackageObject('q')),
}

/** Those that a reviver made in this call. The last one of each kind only looks like it. */
const made = new Set<unknown>(Object.values(opaque).flatMap((some) => some.slice(0, 2)))

function make(kind: string, create: (i: number) => object): object[] {
  return [0, 1, 2].map((i) => {
    const value = create(i)
    names.set(value, `o${kind}${kind.charCodeAt(0) * 10 + i};`)
    return value
  })
}

function setOwn(object: object, key: string, value: unknown): void {
  Object.defineProperty(object, key, { value, enumerable: true, writable: true, configurable: true })
}

function writeValue(value: unknown): string {
  if (value === undefined) return 'u'
  if (value === null) return 'n'
  if (value === true) return 't'
  if (value === false) return 'f'
  if (typeof value === 'string') return `"${value}"`
  if (typeof value === 'bigint') return `b${value};`
  if (typeof value === 'number') return writeNumber(value)
  if (typeof value !== 'object' && typeof value !== 'function') throw new Error('No request holds this')
  const name = names.get(value)
  if (name !== undefined) return name
  if (Array.isArray(value)) return `[${writeAll(value)}]`
  if (value instanceof Set) return `(${writeAll(value)})`
  if (value instanceof Map) return `<${writeAll([...value].flat(1))}>`
  let text = '{'
  for (const [key, field] of Object.entries(value)) text += `"${key}"${writeValue(field)}`
  return `${text}}`
}

function writeAll(values: Iterable<unknown>): string {
  let text = ''
  for (const value of values) text += writeValue(value)
  return text
}

function writeNumber(value: number): string {
  if (Number.isNaN(value)) return 'M'
  if (!Number.isFinite(value)) return 'I'
  return `N${value};`
}

const scalars: Record<string, string> = {
  string: 's',
  number: 'n',
  boolean: 'b',
  bigint: 'i',
  undefined: 'u',
  null: '0',
  any: 'a',
  never: 'x',
  nonNullish: 'e',
  nonPrimitive: 'o',
  numericString: 'N',
  date: 'd',
  regExp: 'r',
  uint8Array: 'y',
  file: 'f',
  blob: 'B',
  readableStream: 'S',
  function: 'F',
  channel: 'C',
  broadcast: 'W',
  instance: 'I',
  p: 'p',
  q: 'q',
}
const placeholders: Record<string, string> = { string: 's', number: 'n', bigint: 'i' }

function writeTable(entries: readonly Entry[]): string {
  return `T${entries.map(writeEntry).join('')}\n`
}

function writeEntry(entry: Entry): string {
  switch (entry.kind) {
    case 'const':
      return `c${writeValue(entry.value)}`
    case 'bigint':
      return `cb${entry.digits};`
    case 'template': {
      const [start, ...texts] = entry.texts
      const parts = texts.map((text, i) => `${placeholders[entry.placeholders[i] ?? '']}"${text}"`)
      const last = parts.pop()
      return `T"${start}"${parts.join('')}!${last}`
    }
    case 'object': {
      const indexes = (entry.indexes ?? []).map(({ key, value }) => writeRef(key) + writeRef(value))
      return `O${writeFields(entry.fields)}[${indexes.join('')}]`
    }
    case 'list':
      return `L${writeRefs(entry.first)}${writeRefs(entry.rest)}${writeRefs(entry.last)}`
    case 'map':
      return `M${writeRef(entry.item)}`
    case 'set':
      return `S${writeRef(entry.item)}`
    case 'union':
      return `U${writeRefs(entry.members)}`
    case 'shielded':
      return `V${writeRef(entry.value)}${writeFields(entry.shields)}`
    case 'unreadable':
      return 'X'
  }
}

function writeRef(ref: Ref): string {
  if (typeof ref === 'number') return `#${ref};`
  return `@${scalars[ref]}`
}

function writeRefs(refs: Ref[] | Ref = []): string {
  return `[${[refs].flat().map(writeRef).join('')}]`
}

function writeFields(fields: Record<string, Ref>): string {
  const texts = Object.entries(fields).map(([key, ref]) => `"${key}"${writeRef(ref)}`)
  return `{${texts.join('')}}`
}
