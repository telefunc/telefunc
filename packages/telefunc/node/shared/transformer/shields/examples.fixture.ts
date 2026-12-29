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
    name: 'readonly rest parameters',
    code: `export function onCall<T extends readonly string[]>(...a: T) {}`,
    accepted: ['', "'a', 'b'"],
    refused: ['1', "'a', 1"],
  },
  {
    name: 'one of two functions',
    code: `const isTest = Boolean(1)
const send = async (to: string, text?: string) => ({ id: 1 })
const sendFake = async (to: string) => ({ ok: true })
export const onCall = isTest ? sendFake : send`,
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
    code: `interface Row { id: number; name: string }
export function onCall<K extends keyof Row, C extends string, T extends Row>(
a: Pick<Row, K>, b: Record<C, number>, c: T[], d: K,
) {}`,
    typeArguments: '<keyof Row, string, Row>',
    accepted: ["{ id: 1, name: 'a' }, { x: 1 }, [{ id: 1, name: 'a' }], 'name'"],
    refused: [
      "{ id: 1, name: { $ne: 1 } }, {}, [], 'name'",
      "{ admin: true }, {}, [], 'name'",
      "'a', {}, [], 'name'",
      "{ id: 1, name: 'a' }, { x: 'a' }, [], 'name'",
      "{ id: 1, name: 'a' }, 'a', [], 'name'",
      "{ id: 1, name: 'a' }, {}, [], 'name; DROP TABLE'",
    ],
  },
  {
    name: 'the fields that a page chooses',
    code: `interface User { id: number; name: string }
export function onCall<K extends keyof User, L extends 'a' | 'b'>(
a: Pick<User, K>, b?: Partial<Record<L, number>>, c?: { [Key in K]?: User[Key] | null },
) {}`,
    accepted: ["{ name: 'a' }", "{ id: 1, name: 'a' }, { a: 1 }, { name: null }"],
    refused: [
      '{ name: 1 }',
      '{ other: 1 }',
      "'a'",
      "{ name: 'a' }, { a: 'a' }",
      "{ name: 'a' }, { c: 1 }",
      "{ name: 'a' }, {}, { name: 1 }",
    ],
  },
  {
    name: 'the fields that a page chooses, and others',
    code: `interface User { id: number; name: string }
export function onCall<K extends keyof User>(a: Pick<User, K> & { by: number }) {}`,
    typeArguments: "<'name'>",
    accepted: ["{ name: 'a', by: 1 }"],
    refused: ["{ name: 'a' }", '{ name: 1, by: 1 }', "{ name: 'a', by: 1, other: 1 }"],
  },
  {
    name: 'a type parameter that its constraint contains',
    code: `export function onCall<T extends { [Key in keyof T]: T[Key] }>(a: T) {}`,
    accepted: ['{ x: 1 }'],
    refused: [''],
  },
  {
    name: 'the fields of the row that a page chooses',
    code: `interface Tables { users: { id: number; name: string }; posts: { id: number; title: string } }
export function onCall<Name extends keyof Tables>(
table: Name, a: Partial<Tables[Name]>, b?: Omit<Tables[Name], 'id'>, c?: Partial<Tables[Name]> & { by: number },
) {}`,
    accepted: ["'posts', { title: 'a' }", "'users', { id: 1 }, { name: 'a' }, { name: 'a', by: 1 }"],
    refused: [
      "'other', {}",
      "'posts', { title: 1 }",
      "'posts', { other: 1 }",
      "'posts', {}, { title: 1 }",
      "'posts', {}, undefined, { title: 'a' }",
    ],
  },
  {
    name: 'types that extend Map and Set',
    code: `interface Scores extends Map<string, number> {}
interface Ids extends ReadonlySet<number> {
forEach(visit: (id: number) => void): void
forEach(visit: (id: number, sameId: number, ids: ReadonlySet<number>) => void, thisArg?: unknown): void
}
export function onCall(a: Scores, b: Ids) {}`,
    accepted: ["new Map([['a', 1]]), new Set([1])"],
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
    code: `type UserId = string & { __brand: 'UserId' }
type Email = \`\${string}@\${string}.\${string}\`
export function onCall(a: UserId, b: \`tool-\${string}\`, c: \`\${number}px\`, d?: Email) {}`,
    accepted: ["'a' as UserId, 'tool-', '1.5px'", "'a' as UserId, 'tool-x', '-1px', 'a@b.c.d'"],
    refused: [
      "1, 'tool-x', '1px'",
      "'a' as UserId, 'tool', '1px'",
      "'a' as UserId, 'tool-x', 'px'",
      "'a' as UserId, 'tool-x', 'apx'",
      "'a' as UserId, 'tool-x', '1px', 'a.b@c'",
    ],
  },
  {
    name: 'placeholders side by side in a template literal type',
    code: 'export function onCall(a: `id-${number}${number}-end`, b: `${string}${number}`) {}',
    accepted: ["'id-12-end', 'a1'"],
    refused: ["'id-xx-end', 'a1'", "'id-1-end', 'a1'", "'id-12-end', 'ab'"],
  },
  {
    name: 'a bigint in a template literal type',
    code: 'export function onCall(a: `id-${bigint}`) {}',
    accepted: ["'id-0'", "'id--12'", "'id-0x1f'", `'id-${'9'.repeat(310)}'`],
    refused: ["'id-'", "'id-1.5'", "'id-1n'"],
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
    refused: ["{ x: 'a' }", '{ 5: 1 }'],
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
    name: 'types computed from others',
    code: `interface User { id: number; name: string; at: Date }
export function onCall(a: Partial<Omit<User, 'id'>>, b: Pick<User, 'id'>[], c: { [K in keyof User]?: User[K] | null }) {}`,
    accepted: ["{ name: 'a' }, [{ id: 1 }], { at: null }"],
    refused: ['{ id: 1 }, [], {}', "{}, [{ id: 'a' }], {}", '{}, [], { at: 1 }'],
  },
  {
    name: 'a union of tuples',
    code: `export function onCall(a: ['move', number, number] | ['say', string]) {}`,
    accepted: ["['move', 1, 2]", "['say', 'a']"],
    refused: ["['say', 1]", "['move', 1]"],
  },
  {
    name: 'a union told apart by a boolean',
    code: `export function onCall(a: { ok: true; value: number } | { ok: false; error: string }) {}`,
    accepted: ['{ ok: true, value: 1 }', "{ ok: false, error: 'a' }"],
    refused: ["{ ok: true, value: 'a' }", '{ ok: false, value: 1 }'],
  },
  {
    name: 'an interface that extends one, and an intersection',
    code: `interface A { a: string }
interface B extends A { b?: B[] }
export function onCall(x: B & { c: 1 }) {}`,
    accepted: ["{ a: 'x', c: 1, b: [{ a: 'y' }] }"],
    refused: ["{ a: 'x', c: 1, b: [{ a: 1 }] }", "{ a: 'x' }"],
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
    name: 'generic callbacks that answer more and more types',
    code: `interface Query<T> { id: T; map: <U>(change: (id: T) => U) => Query<U> | null }
export function onCall(a: Query<number>) {}`,
    accepted: ['{ id: 1, map: () => null }'],
    refused: ["{ id: 'a', map: () => null }", '{ id: 1, map: () => 1 }'],
  },
  {
    name: 'a generic callback',
    code: `interface Row { id: number }
export function onCall(a: <K extends keyof Row>(key: K) => Pick<Row, K>) {}`,
    accepted: ['() => ({ id: 1 })'],
    refused: ["() => ({ id: 'a' })"],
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
    called: "result.get('x')![1].save",
    accepted: ['1'],
    refused: ["'a'"],
  },
  {
    name: 'a returned generic function',
    code: `interface Row { id: number; name: string }
export async function onCall() { return { patch: async <K extends keyof Row>(patch: Pick<Row, K>, by: K) => {} } }`,
    called: 'result.patch',
    typeArguments: '<keyof Row>',
    accepted: ["{ id: 1, name: 'a' }, 'id'"],
    refused: ["{ id: 1, name: 'a' }, 'other'", "{ id: 'a', name: 'a' }, 'id'"],
  },
  {
    name: 'a returned overloaded function',
    code: `interface Watch { (event: 'count', limit: number): void; (event: 'name', prefix: string): void }
export async function onCall(): Promise<{ watch: Watch }> { return { watch: () => {} } }`,
    called: 'result.watch',
    accepted: ["'count', 1", "'name', 'a'"],
    refused: ["'count', 'a'", "'name', 1"],
  },
  {
    name: 'a function of one of several returned shapes',
    code: `interface TextField { id: number; kind: 'text'; update(value: string): Promise<void> }
interface NumberField { id: number; kind: 'number'; update(value: number): Promise<void> }
export async function onCall(): Promise<[NumberField, ...(TextField | NumberField)[]]> {
  const update = async () => {}
  return [{ id: 1, kind: 'number', update }, { id: 2, kind: 'text', update: async () => {} }]
}`,
    called: 'result[0].update',
    accepted: ['1'],
    refused: ["'a'"],
  },
  {
    name: 'a function in a returned value that contains itself',
    code: `type Node = { [K in 'next' | 'onEvent']: K extends 'next' ? Node | null : (x: string) => void }
export async function onCall(): Promise<Node> { return { next: { next: null, onEvent: () => {} }, onEvent: () => {} } }`,
    called: 'result.next!.onEvent',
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
    name: 'a function in what a returned object sends instead of itself',
    code: `class Todo { constructor(private add = async (text: string) => {}) {} toJSON() { return { add: this.add } } }
export async function onCall() { return new Todo() }`,
    called: 'result.toJSON().add',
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
