export { examples }
export type { Example }

/** `accepted` and `refused` are the TypeScript code of the arguments of `onCall()`, or of the function in its result
 *  that `called` names. A call with a callback is also refused if that answers something of another type. */
type Example = {
  name: string
  code: string
  called?: string
  typeArguments?: string
  accepted: string[]
  refused: string[]
}

const nest = (innermost: string, levels: number) =>
  `${'{ child: '.repeat(levels)}${innermost}${", type: 'a' }".repeat(levels)}`
const writeLink = (i: number) => `
interface A${i} { child: Link${i + 1}; type: 'a' }
interface B${i} { child: Link${i + 1}; type: 'b' }
type Link${i} = A${i} | B${i}`
/** What tells two returned objects apart: the types of both, and the second object */
const returnedShapes = [
  ['a field', "{ kind: 'text' }", "{ kind: 'number' }", "{ kind: 'number' }"],
  ['a list', '{ items: string[] }', '{ items: number[] }', '{ items: [1] }'],
  ['a nested object', '{ data: { text: string } }', '{ data: { count: number } }', '{ data: { count: 1 } }'],
] as const
const describeShapes = ([difference, text, number, value]: (typeof returnedShapes)[number]): Example => ({
  name: `a function of one of two returned shapes, told apart by ${difference}`,
  code: `type TextField = ${text} & { update(value: string): Promise<void> }
type NumberField = ${number} & { update(value: number): Promise<void> }
const field: NumberField = { ...${value}, update: async () => {} }
export async function onCall(): Promise<{ field: TextField | NumberField }> { return { field } }`,
  called: `{
    if (result.field !== field) throw new Error()
    return field.update
  }`,
  accepted: ['1'],
  refused: ["'a'"],
})
// A brand changes the static type without changing the value.
const brand = `type Brand = { __brand: 'Brand' }
function brand<T>(value: T): T & Brand
function brand(value: unknown) { return value }`

const examples: Example[] = [
  {
    name: 'recursive types',
    code: `type Json = string | number | boolean | null | Json[] | { [key: string]: Json }
interface Comment { text: string; replyTo?: Comment; replies: Comment[] }
export function onCall(a: Json, b: Comment) {}`,
    accepted: ["{ a: [1, { b: null }] }, { text: 'a', replies: [{ text: 'b', replies: [] }] }"],
    refused: [
      "{ a: [1, { b: undefined }] }, { text: 'a', replies: [] }",
      "null, { text: 'a', replies: [{ text: 1, replies: [] }] }",
    ],
  },
  {
    name: 'a union nested 50 levels deep, once per level',
    code: `type Node = { child?: Node; type: 'a' } | { child?: Node; type: 'b' }
export function onCall(a: Node) {}`,
    accepted: [nest("{ type: 'b' }", 50)],
    refused: [nest("{ type: 'c' }", 50)],
  },
  {
    name: 'a chain of 20 types, each a union that contains the next one',
    code: `${Array.from({ length: 20 }, (_, i) => writeLink(i)).join('')}
type Link20 = { type: 'a' } | { type: 'b' }
export function onCall(a: Link0) {}`,
    accepted: [nest("{ type: 'b' }", 20)],
    refused: [nest("{ type: 'c' }", 20)],
  },
  {
    name: 'rest parameters and tuples',
    code: `export function onCall(a: [string, ...number[]], ...b: [boolean, ...string[]]) {}`,
    accepted: ["['a'], true", "['a', 1, 2], true, 'b', 'c'"],
    refused: ['[1], true', "['a', 'b'], true", "['a']", "['a'], true, 1"],
  },
  {
    name: 'optional and default parameters',
    code: `export function onCall(a: string, b?: string, c: number = 1) {}`,
    accepted: ["'a'", "'a', undefined, 2", "'a', 'b', undefined"],
    refused: ['', "'a', 1", "'a', 'b', 'c'", "'a', 'b', null"],
  },
  {
    name: 'elements after a rest element',
    code: `export function onCall(a: [...number[], string], ...b: [string, ...number[], boolean, 'end']) {}`,
    accepted: ["['kg'], 'a', true, 'end'", "[1, 2, 'kg'], 'a', 1, 2, true, 'end'"],
    refused: [
      "[1, 2], 'a', true, 'end'",
      "['kg', 1], 'a', true, 'end'",
      "['kg'], 'a', 1, 'end'",
      "['kg'], 'a', true, 1, 'end'",
      "['kg'], 'a'",
    ],
  },
  {
    name: 'generic and alternative rest parameters',
    code: `export function onCall<T extends string[]>(...args: [1, ...T] | [2]) {}`,
    typeArguments: '<string[]>',
    accepted: ["1, 'a', 'b'", '2'],
    refused: ['', '1, 2', "2, 'a'"],
  },
  {
    name: 'one of two functions',
    code: `const send = async (to: string, text?: string) => ({ id: 1 })
const sendFake = async (to: string) => ({ ok: true })
function choose(isTest: boolean) {
  if (isTest) return sendFake
  return send
}
export const onCall = choose(true)`,
    accepted: ["'a'", "'a', 'b'"],
    refused: ['', '1', "'a', 1"],
  },
  {
    name: 'overloads',
    code: `export function onCall(a: string): void
export function onCall(a: number, b?: boolean): void
export function onCall(a: unknown, b?: unknown) {}`,
    accepted: ["'a'", '1', '1, true'],
    refused: ['', 'true', "'a', true", "1, 'a'"],
  },
  {
    name: 'generic tuples',
    code: `export function onCall<T extends [string, number?]>(a: [1, ...T], ...b: [boolean, ...T]) {}`,
    typeArguments: '<[string, number?]>',
    accepted: ["[1, 'a'], true, 'b'", "[1, 'a', 1], true, 'b', 2"],
    refused: ["[1, 'a'], true", "[1], true, 'b'", "[1, 2, 'a'], true, 'b'", "[1, 'a'], true, 'b', 2, 3"],
  },
  {
    name: 'type parameters, as their constraints',
    code: `interface User { id: number; name: string }
interface Events { move: [x: number, y: number]; say: [text: string] }
export function onCall<K extends keyof User, T extends User, E extends keyof Events>(
  key: K, value: User[K], users: T[], options: { by: NoInfer<K>; first?: T & { at: number } }, event: E, ...args: Events[E]
) {}`,
    accepted: [
      "'name', 'a', [{ id: 1, name: 'a' }], { by: 'name' }, 'say', 'hi'",
      "'id', 1, [{ id: 1, name: 'a' }], { by: 'id', first: { id: 1, name: 'a', at: 1 } }, 'move', 1, 2",
    ],
    refused: [
      "'other', 'a', [], { by: 'id' }, 'say', 'hi'",
      "'name', { $ne: 1 }, [], { by: 'name' }, 'say', 'hi'",
      "'name', 'a', [{ id: 1 }], { by: 'name' }, 'say', 'hi'",
      "'name', 'a', [], { by: 'other' }, 'say', 'hi'",
      "'name', 'a', [], { by: 'name', first: { id: 1, name: 'a' } }, 'say', 'hi'",
      "'name', 'a', [], { by: 'name' }, 'move', 1",
    ],
  },
  {
    name: 'types that extend Map and Set',
    code: `interface Groups<V> extends Map<V, V[]> {}
class Ids extends Set<number> {}
export function onCall(a: Groups<string>, b: Ids) {}`,
    accepted: ["new Map([['a', ['b']]]), new Set([1])"],
    refused: ["new Map([['a', 'b']]), new Set([1])", "new Map(), new Set(['a'])"],
  },
  {
    name: 'an index signature, alone and with fields',
    code: `export function onCall(a: Record<string, number>, b: { id: string; [key: string]: unknown }) {}`,
    accepted: ["{ x: 1 }, { id: 'a', y: [1] }"],
    refused: ["{ x: 'a' }, { id: 'a' }", '{}, { id: 1 }', '{}, { y: 1 }'],
  },
  {
    name: 'branded and template literal types',
    code: `${brand}
type UserId = string & Brand
type Email = \`\${string}@\${string}.\${string}\`
export function onCall(a: UserId, b: \`tool-\${string}\`, c: \`\${number}px\`, d?: Email) {}`,
    accepted: ["brand('a'), 'tool-', '1.5px'", "brand('a'), 'tool-x', '-1px', 'a@b.c.d'"],
    refused: [
      "1, 'tool-x', '1px'",
      "brand('a'), 'tool', '1px'",
      "brand('a'), 'tool-x', 'px'",
      "brand('a'), 'tool-x', 'apx'",
      "brand('a'), 'tool-x', '1px', 'a.b@c'",
    ],
  },
  {
    name: 'a type parameter with a brand',
    code: `${brand}
export function onCall<T extends string>(a: T & Brand) {}`,
    accepted: ["brand('a')"],
    refused: ['1', "{ __brand: 'Brand' }"],
  },
  {
    name: 'branded template literal types, placeholders and tuples',
    code: `${brand}
export function onCall(a: \`user_\${string}\` & Brand, b: \`\${number & Brand}px\`, c: [string, number] & Brand) {}`,
    accepted: ["brand('user_1'), `${brand(1)}px`, brand<[string, number]>(['a', 1])"],
    refused: [
      "brand('user'), `${brand(1)}px`, brand<[string, number]>(['a', 1])",
      "brand('user_1'), 'apx', brand<[string, number]>(['a', 1])",
      "brand('user_1'), `${brand(1)}px`, [1, 'a']",
    ],
  },
  {
    name: 'a branded date, and lists that are not empty',
    code: `${brand}
interface NonEmpty extends Array<string | number> { 0: string }
export function onCall(a: Date & Brand, b: string[] & { 0: string }, c: NonEmpty) {}`,
    accepted: ["brand(new Date(0)), ['a', 'b'], ['a', 1]"],
    refused: ["'a', ['a'], ['a']", "brand(new Date(0)), [], ['a']", "brand(new Date(0)), ['a'], [1, 'a']"],
  },
  {
    name: 'placeholders side by side in a template literal type',
    code: 'export function onCall(a: `id-${number}${number}-end`, b: `${string}${number}`) {}',
    accepted: ["'id-12-end', 'a1'", "'id-12-end', '😀1'"],
    refused: ["'id-xx-end', 'a1'", "'id-1-end', 'a1'", "'id-12-end', 'ab'", "'id-12-end', '1'"],
  },
  {
    name: 'a day as a template literal type',
    code: 'export function onCall(day: `${number}-${number}-${number}`) {}',
    accepted: ["'2026-05-09'"],
    refused: ["'2026-05'", "'2026-05-'", "'2026-May-09'"],
  },
  {
    name: 'a bigint in a template literal type',
    code: 'export function onCall(a: `id-${bigint}`) {}',
    accepted: ["'id-0'", "'id--12'", `'id-${'9'.repeat(310)}'`],
    refused: ["'id-'", "'id-1.5'", "'id-1n'", "'id-1e3'"],
  },
  {
    name: 'strings and keys with special characters',
    code: String.raw`export function onCall(a: "it's" | 'back\\slash' | 'line\nbreak', b: { 5: 1; 'x-"y"': 1; __proto__: 1 }) {}`,
    accepted: [
      `"it's", { 5: 1, 'x-"y"': 1, ['__proto__']: 1 }`,
      String.raw`'back\\slash', { 5: 1, 'x-"y"': 1, ['__proto__']: 1 }`,
      String.raw`'line\nbreak', { 5: 1, 'x-"y"': 1, ['__proto__']: 1 }`,
    ],
    refused: [`"it's", { 5: 1, 'x-"y"': 1, ['__proto__']: 2 }`],
  },
  {
    name: '{}, object, type parameters and never',
    code: `export function onCall<T>(a: {}, b: object, c: T, d?: never) {}`,
    accepted: ["{ x: 1 }, [1], 'a'", "'a', {}, null"],
    refused: ['null, {}, 1', "{}, 'a', 1", '{}, {}, 1, 1'],
  },
  {
    name: 'number keys',
    code: `export function onCall(a: Record<number, string>) {}`,
    accepted: ["{ 5: 'a' }", '{}'],
    refused: ["{ x: 'a' }", "{ '05': 'a' }", '{ 5: 1 }'],
  },
  {
    name: 'template literal keys',
    code: 'export function onCall(a: { id: string; [key: `data-${string}`]: string }) {}',
    accepted: ["{ id: 'a', 'data-x': 'b' }"],
    refused: ["{ id: 'a', 'data-x': 1 }", "{ id: 'a', other: 'b' }"],
  },
  {
    name: 'two index signatures for one key',
    code: 'export function onCall(a: { [key: string]: string | number; [key: `n-${string}`]: number }) {}',
    accepted: ["{ 'n-a': 1, b: 'x' }"],
    refused: ["{ 'n-a': 'x' }", '{ b: true }'],
  },
  {
    name: 'more overloads than TypeScript infers from',
    code: `${Array.from({ length: 12 }, (_, i) => `export function onCall(a: 'e${i}', b: ${['number', 'string'][i % 2]}): void`).join('\n')}
export function onCall(a: string, b: unknown) {}`,
    accepted: ["'e0', 1", "'e11', 'x'"],
    refused: ["'e0', 'x'", "'e11', 1", "'e12', 1"],
  },
  {
    name: 'an object that can be omitted or null',
    code: 'export function onCall(a?: { user?: { name: string } | null }) {}',
    accepted: ['', '{}', '{ user: null }', "{ user: { name: 'a' } }"],
    refused: ['{ user: { name: 1 } }', '{ user: 1 }', 'null'],
  },
  {
    name: 'primitives, dates, files and bytes',
    code: `export function onCall(
  a: Date | string, b: Uint8Array | null, c: File | undefined, d: Blob | RegExp, e: bigint | 1, f: ReadableStream | boolean,
) {}`,
    accepted: [
      "new Date(), new Uint8Array(1), new File([], 'a'), new Blob([]), 1n, new ReadableStream()",
      "'a', null, undefined, /a/, 1, true",
    ],
    refused: [
      '1, null, undefined, /a/, 1, true',
      "'a', [1], undefined, /a/, 1, true",
      "'a', null, new Blob([]), /a/, 1, true",
      "'a', null, undefined, 'a', 1, true",
      "'a', null, undefined, /a/, 2, true",
      "'a', null, undefined, /a/, 1, 1",
    ],
  },
  {
    name: 'enums',
    code: `export enum Level { Low, High }
export enum Name { A = 'a' }
export function onCall(a: Level, b: Name) {}`,
    accepted: ['Level.Low, Name.A', '1, Name.A'],
    refused: ["'Low', Name.A", '5, Name.A', "0, 'b'"],
  },
  {
    name: 'a union of tuples',
    code: `export function onCall(a: ['move', number, number] | ['say', string]) {}`,
    accepted: ["['move', 1, 2]", "['say', 'a']"],
    refused: ["['say', 1]", "['move', 1]"],
  },
  {
    name: 'a value of several members of a union',
    code: `type A = { a: number }
type B = { b: number }
export function onCall(x: A | B, y: { at: A } | { at: B }) {}`,
    accepted: ['{ a: 1, b: 2 }, { at: { a: 1, b: 2 } }'],
    refused: [
      "{ a: 1, b: 'x' }, { at: { a: 1 } }",
      '{ a: 1, c: 2 }, { at: { a: 1 } }',
      '{ a: 1 }, { at: { a: 1, c: 2 } }',
    ],
  },
  {
    name: 'a callback after a rest element, in a call that lacks what comes last',
    code: 'export function onCall(...args: [...number[], () => string, (() => 1) | undefined]) {}',
    accepted: ["() => 'a', undefined", "1, () => 'a', () => 1"],
    refused: ["1, () => 'a', () => 2", '1, () => 2, () => 1', '() => 1'],
  },
  {
    name: 'a union told apart by a boolean',
    code: `export function onCall(a: { ok: true; value: number } | { ok: false; error: string }) {}`,
    accepted: ['{ ok: true, value: 1 }', "{ ok: false, error: 'a' }"],
    refused: ["{ ok: true, value: 'a' }", '{ ok: false, value: 1 }'],
  },
  {
    name: 'a number or a comparison narrowed to a comparison',
    code: `type Where = { age: number | { $gt: number } }
export function onCall(where: Where & { age: { $gt: number } }) {}`,
    accepted: ['{ age: { $gt: 1 } }'],
    refused: ['{ age: 1 }'],
  },
  {
    name: 'a string or a message narrowed to a message',
    code: 'export function onCall(a: { value: string | { text: string } } & { value: { text: string } }) {}',
    accepted: ["{ value: { text: 'x' } }"],
    refused: ["{ value: 'x' }"],
  },
  {
    name: 'a list or a message narrowed to a message',
    code: 'export function onCall(a: { value: string[] | { text: string } } & { value: { text: string } }) {}',
    accepted: ["{ value: { text: 'x' } }"],
    refused: ["{ value: ['x'] }"],
  },
  {
    name: 'a date or a range narrowed to a range',
    code: 'export function onCall(a: { at: Date | { from: Date } } & { at: { from: Date } }) {}',
    accepted: ['{ at: { from: new Date(0) } }'],
    refused: ['{ at: new Date(0) }'],
  },
  {
    name: 'brands beside a wider type, null or an equivalent brand',
    code: `${brand}
type UserId = string & Brand
type OtherId = string & { __brand: 'Brand' }
export function onCall(a: UserId | string, b: UserId | null, c: UserId | OtherId) {}`,
    accepted: ["'id', brand('id'), brand('id')", "'id', null, brand('id')"],
    refused: ["'id', 1, brand('id')", "1, null, brand('id')", "'id', null, 1"],
  },
  {
    name: 'a field declared only by the intersection in a union',
    code: `type A = { x: number }
export function onCall(a: A | (A & { y: string })) {}`,
    accepted: ['{ x: 1 }', "{ x: 1, y: 's' }"],
    refused: ['{ x: 1, y: 1 }'],
  },
  {
    name: 'fields narrowed by an intersection',
    code: `${brand}
interface Row { tag: string | string[]; at: string | number | Date; size: string | [number, number]; id: (string & Brand) | number }
type Narrowed = Row & { tag: string[]; at: Date | boolean; size: [number, number]; id: string }
export function onCall(a: Narrowed, b?: 'a' | (string & {}), c?: { at: string } & { at: Date }) {}`,
    accepted: ["{ tag: ['a'], at: new Date(0), size: [1, 2], id: brand('a') }, 'b'"],
    refused: [
      "{ tag: 'a', at: new Date(0), size: [1, 2], id: brand('a') }",
      "{ tag: ['a'], at: 'a', size: [1, 2], id: brand('a') }",
      "{ tag: ['a'], at: 1, size: [1, 2], id: brand('a') }",
      "{ tag: ['a'], at: new Date(0), size: 'a', id: brand('a') }",
      "{ tag: ['a'], at: new Date(0), size: [1, 2], id: 1 }",
      "{ tag: ['a'], at: new Date(0), size: [1, 2], id: brand('a') }, 'b', { at: 'a' }",
    ],
  },
  {
    name: 'an intersection of types of which one is the narrowest',
    code: `type Files = { main: File | string } & { main: Blob }
export function onCall(
  a: Files, b?: Set<string> & Set<'x'>, c?: Date & object, d?: readonly string[] & string[]
) {}`,
    accepted: [
      "{ main: new File([], 'a') }",
      "{ main: new File([], 'a') }, new Set(['x'] as const), new Date(0), ['a']",
    ],
    refused: [
      "{ main: 'a' }",
      '{ main: new Blob([]) }',
      "{ main: new File([], 'a') }, new Set(['y'])",
      "{ main: new File([], 'a') }, undefined, {}",
      "{ main: new File([], 'a') }, undefined, undefined, [1]",
    ],
  },
  {
    name: 'an intersection that no value fits',
    code: `type Event = { type: 'created'; id: number } | { type: 'deleted'; reason: string }
export function onCall(a: Event & { type: 'created' }, b?: (Event & { type: 'other' })[]) {}`,
    accepted: ["{ type: 'created', id: 1 }", "{ type: 'created', id: 1 }, []"],
    refused: ['5', "{ type: 'deleted', reason: 'a' }", "{ type: 'created', id: 1 }, [5]"],
  },
  {
    name: 'a rest parameter that no arguments fit',
    code: `export function onCall(...a: [1] & [2]) {}`,
    accepted: [],
    refused: ['', '1', '1, 2'],
  },
  {
    name: 'Map and Set, also read-only',
    code: `export function onCall(
  a: Map<string, { id: number }>, b: ReadonlyMap<'x', number | null>, c: Set<string>, d: ReadonlySet<bigint> | readonly string[],
) {}`,
    accepted: ["new Map([['a', { id: 1 }]]), new Map([['x', null]]), new Set(['a']), new Set([1n])"],
    refused: [
      "new Map([['a', { id: 'a' }]]), new Map(), new Set(), []",
      "new Map(), new Map([['y', 1]]), new Set(), []",
      'new Map(), new Map(), new Set([1]), []',
      'new Map(), new Map(), new Set(), new Set([1])',
    ],
  },
  {
    name: 'an object of a class',
    code: `class Point { x = 1; #secret = 2; private z = 3; move() { return this.#secret + this.z } }
export function onCall(a: Pick<Point, 'x'>, b?: Point) {}`,
    accepted: ['{ x: 1 }'],
    refused: ["{ x: 'a' }", '{ x: 1 }, { x: 1 }'],
  },
  {
    name: 'an object with a field that has no value',
    code: `class JsonNull { declare private type: never; id = 1 }
export function onCall(a: string | JsonNull | { gone: never }) {}`,
    accepted: ["'a'"],
    refused: ['{ id: 1 }', '{ gone: undefined }'],
  },
  {
    name: 'what a callback answers',
    code: `export function onCall(a: () => number, b?: () => Promise<{ id: number }>) {}`,
    accepted: ['() => 1', '() => 1, async () => ({ id: 1 })'],
    refused: ["() => 'a'", "() => 1, async () => ({ id: 'a' })", '() => 1, async () => ({})'],
  },
  {
    name: 'a callback that answers nothing',
    code: `export function onCall(a: (progress: number) => void, b: () => Promise<void>) {}`,
    accepted: ['() => 1, async () => {}'],
    refused: ['() => 1, async () => 1'],
  },
  {
    name: 'callbacks inside other values',
    code: `interface Options { onProgress?: (percent: number) => string }
export function onCall(a: Options | null, b: [(() => number) | null, string], c: (() => 1)[], d: Map<string, () => 2>) {}`,
    accepted: ["{ onProgress: () => 'a' }, [() => 1, 'a'], [() => 1, () => 1], new Map([['a', () => 2]])"],
    refused: [
      "{ onProgress: () => 1 }, [null, 'a'], [], new Map()",
      "null, [() => 'a', 'a'], [], new Map()",
      "null, [null, 'a'], [() => 1, () => 2], new Map()",
      "null, [null, 'a'], [], new Map([['a', () => 1]])",
    ],
  },
  {
    name: 'a callback beside `Function`',
    code: `export function onCall(done: Function, ...steps: ((n: number) => Promise<number>)[]) {}`,
    accepted: ["() => 'a', async () => 1"],
    refused: ["() => 'a', async () => 'a'"],
  },
  {
    name: 'the callback of the member that a value is, not of one refused before',
    code: `type A = { a: { deep: string }; cb: () => number }
type B = { a: { deep: number }; cb: () => string }
export function onCall(a: A | B, b?: B | A) {}`,
    accepted: [
      "{ a: { deep: 1 }, cb: () => 'a' }",
      "{ a: { deep: 'a' }, cb: () => 1 }, { a: { deep: 1 }, cb: () => 'a' }",
    ],
    refused: ['{ a: { deep: 1 }, cb: () => 1 }', "{ a: { deep: 1 }, cb: () => 'a' }, { a: { deep: 1 }, cb: () => 1 }"],
  },
  {
    name: 'the same with the callback before what tells the members apart',
    code: `type A = { cb: () => number; a: { deep: string } }
type B = { cb: () => string; a: { deep: number } }
export function onCall(a: A | B, b?: B | A) {}`,
    accepted: [
      "{ cb: () => 'a', a: { deep: 1 } }",
      "{ cb: () => 1, a: { deep: 'a' } }, { cb: () => 'a', a: { deep: 1 } }",
    ],
    refused: ['{ cb: () => 1, a: { deep: 1 } }', "{ cb: () => 'a', a: { deep: 1 } }, { cb: () => 1, a: { deep: 1 } }"],
  },
  {
    name: 'callbacks of all members that a value is of',
    code: `export function onCall(a: { cb: () => string } | { cb: () => number }, b: (() => string)[] | (() => 1)[]) {}`,
    accepted: ["{ cb: () => 'a' }, [() => 1]", "{ cb: () => 1 }, [() => 'a']"],
    refused: ["{ cb: () => true }, [() => 'a']", "{ cb: () => 'a' }, [() => 2]"],
  },
  {
    name: 'one of several functions',
    code: `export function onCall(a: (() => string) | (() => number), b: (<T>(a: T) => string) | (() => number)) {}`,
    accepted: ["() => 'a', () => 1", "() => 1, () => 'a'"],
    refused: ["() => true, () => 'a'", "() => 'a', () => true"],
  },
  {
    name: 'a callback that answers something with more callbacks',
    code: `interface Query<T> { id: T; map: <U>(change: (id: T) => U) => Query<U> | null }
export function onCall(a: Query<number>) {}`,
    accepted: ['{ id: 1, map: () => null }'],
    refused: ["{ id: 'a', map: () => null }", '{ id: 1, map: () => 1 }'],
  },
  {
    name: 'a returned function',
    code: `export async function onCall() { return async (a: string, b?: number) => true }`,
    called: 'result',
    accepted: ["'a'", "'a', 1"],
    refused: ['', "'a', 'b'"],
  },
  {
    name: 'a function in a returned list, in a Map',
    code: `export async function onCall() { return new Map([['x', [1, { save: async (id: number) => {} }] as const]]) }`,
    called: `{
      const row = result.get('x')
      if (!row) throw new Error()
      return row[1].save
    }`,
    accepted: ['1'],
    refused: ["'a'"],
  },
  {
    name: 'a returned generic function',
    code: `interface User { id: number; name: string }
export async function onCall() { return { set: async <K extends keyof User>(key: K, value: User[K]) => {} } }`,
    called: 'result.set',
    accepted: ["'id', 1", "'name', 'a'"],
    refused: ["'other', 1", "'id', {}"],
  },
  {
    name: 'a returned overloaded function',
    code: `interface Watch { (event: 'count', limit: number): void; (event: 'name', prefix: string): void }
export async function onCall(): Promise<{ watch: Watch }> { return { watch: () => {} } }`,
    called: 'result.watch',
    accepted: ["'count', 1", "'name', 'a'"],
    refused: ["'count', 'a'", "'name', 1"],
  },
  ...returnedShapes.map(describeShapes),
  {
    name: 'a function in a returned value that contains itself',
    code: `type Node = { [K in 'next' | 'onEvent']: K extends 'next' ? Node | null : (x: string) => void }
export async function onCall(): Promise<Node> { return { next: { next: null, onEvent: () => {} }, onEvent: () => {} } }`,
    called: `{
      if (!result.next) throw new Error()
      return result.next.onEvent
    }`,
    accepted: ["'a'"],
    refused: ['1'],
  },
  {
    name: 'a method of a returned object',
    code: `class Todos { remove = async (id: number) => {}; async add(text: string) {} }
export async function onCall(): Promise<Pick<Todos, 'add'>> { return { add: async () => {} } }`,
    called: 'result.add',
    accepted: ["'a'"],
    refused: ['1'],
  },
  {
    name: 'beside a default export and a constant',
    code: `const onCall = async (a: string) => {}
export { onCall }
export default async function (a: number) {}
export const notATelefunction = 123`,
    accepted: ["'a'"],
    refused: ['1'],
  },
]
