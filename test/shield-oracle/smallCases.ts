// All types and all values up to a size. The size is how many types, or values, it's made of.

export { getTypes, getValues }

import { opaque, setOwn, type Entry, type Ref } from './text.ts'

/** Adds the types that it's made of to `entries`, and gives the type itself. */
type Build = (entries: Entry[]) => Ref
type Sized<T> = T[][]

const scalars = ['string', 'number', 'undefined', 'any']
const callback: Entry = { kind: 'shielded', value: 'function', shields: {} }

const unary: ((type: Ref) => Entry)[] = [
  (a) => ({ kind: 'object', fields: { a } }),
  (a) => ({ kind: 'object', fields: {}, indexes: [{ key: 'string', value: a }] }),
  (a) => ({ kind: 'list', first: [a] }),
  (a) => ({ kind: 'list', first: [], rest: a }),
  (a) => ({ kind: 'set', item: a }),
]
const binary: ((a: Ref, b: Ref) => Entry)[] = [
  (a, b) => ({ kind: 'object', fields: { a, b } }),
  (a, b) => ({ kind: 'object', fields: { a }, indexes: [{ key: 'string', value: b }] }),
  (a, b) => ({ kind: 'list', first: [a], rest: b }),
  (a, b) => ({ kind: 'list', first: [], rest: a, last: [b] }),
  // A page can leave out the last item
  (a, b) => ({ kind: 'list', first: [], rest: a, last: [b, 'undefined'] }),
  (a, b) => ({ kind: 'union', members: [a, b] }),
]

/** The tables of all types of up to `size`, the type at place 0. Some contain themselves. */
function* getTypes(size: number): Generator<Entry[]> {
  const leaves: Build[] = [
    ...scalars.map((name) => () => name),
    (entries) => entries.push(callback) - 1,
    // The type that it's in
    () => 0,
  ]
  const make = (create: (...types: Ref[]) => Entry, inner: Build[]): Build => {
    return (entries) => {
      const place = entries.push(callback) - 1
      entries[place] = create(...inner.map((build) => build(entries)))
      return place
    }
  }
  const pair = (inner: Build[]): Build => make((key, value) => ({ kind: 'list', first: [key, value] }), inner)
  const types: Sized<Build> = [[], leaves]
  for (let i = 2; i <= size; i++) {
    const found = (types[i - 1] ?? []).flatMap((a) => unary.map((create) => make(create, [a])))
    for (const inner of getPairs(types, i - 1)) {
      for (const create of binary) found.push(make(create, inner))
      found.push(make((item) => ({ kind: 'map', item }), [pair(inner)]))
    }
    types.push(found)
  }
  for (const build of types.flat()) {
    const entries: Entry[] = []
    const ref = build(entries)
    // A name has no place in the table. A union of one is that one.
    if (typeof ref === 'string') entries.push({ kind: 'union', members: [ref] })
    if (entries.length > 0 && !isLoop(entries, 0, 0)) yield entries
  }
}

/** Whether a union contains itself directly: TypeScript refuses `type A = A | string`. */
function isLoop(entries: Entry[], place: Ref, steps: number): boolean {
  if (typeof place === 'string') return false
  const entry = entries[place]
  if (entry?.kind !== 'union') return false
  return steps > entries.length || entry.members.some((member) => isLoop(entries, member, steps + 1))
}

/** All values of up to `size` */
function getValues(size: number): unknown[] {
  const leaves = [undefined, 1, 'a', opaque.F?.[0], opaque.F?.[2], {}, []]
  const values: Sized<unknown> = [[], leaves]
  for (let i = 2; i <= size; i++) {
    const found = (values[i - 1] ?? []).flatMap((a) => [
      { a },
      { b: a },
      makeObject('__proto__', a),
      makeObject('constructor', a),
      [a],
      new Set([a]),
    ])
    for (const [a, b] of getPairs(values, i - 1)) found.push({ a, b }, [a, b], new Map([[a, b]]))
    values.push(found)
  }
  return values.flat()
}

function makeObject(key: string, field: unknown): object {
  const object = {}
  setOwn(object, key, field)
  return object
}

/** All pairs that have `size` together */
function* getPairs<T>(all: Sized<T>, size: number): Generator<[T, T]> {
  for (let i = 1; i < size; i++) {
    for (const a of all[i] ?? []) {
      for (const b of all[size - i] ?? []) yield [a, b]
    }
  }
}
