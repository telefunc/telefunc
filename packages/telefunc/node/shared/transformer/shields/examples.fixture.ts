export { examples }

// A brand changes the static type without changing the value.
const brand = `type Brand = { __brand: 'Brand' }
function brand<T>(value: T): T & Brand
function brand(value: unknown) { return value }`

const examples = [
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
    name: 'optional and default parameters',
    code: `export function onCall(a: string, b?: string, c: number = 1) {}`,
    accepted: ["'a'", "'a', undefined, 2", "'a', 'b', undefined"],
    refused: ['', "'a', 1", "'a', 'b', 'c'", "'a', 'b', null"],
  },
  {
    name: 'generic and alternative rest parameters',
    code: `export function onCall<T extends string[]>(...args: [1, ...T] | [2]) {}`,
    typeArguments: '<string[]>',
    accepted: ["1, 'a', 'b'", '2'],
    refused: ['', '1, 2', "2, 'a'"],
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
    name: 'type parameters are checked against their constraints',
    code: `interface User { id: number; name: string }
export function onCall<K extends keyof User, T extends User>(key: K, value: User[K], by: NoInfer<K>, user: T) {}`,
    accepted: ["'name', 'a', 'name', { id: 1, name: 'a' }"],
    refused: [
      "'other', 1, 'id', { id: 1, name: 'a' }",
      "'id', 'a', 'id', { id: 1, name: 'a' }",
      "'id', {}, 'id', { id: 1, name: 'a' }",
      "'id', 1, 'other', { id: 1, name: 'a' }",
      "'id', 1, 'id', { id: 1 }",
    ],
  },
  {
    name: 'a value or null for a key of combined types',
    code: `type User = { id: number } & ({ name: string } | { name: string; nick: string })
export function onCall<K extends keyof User>(key: K, value: User[K] | null) {}`,
    accepted: ["'id', 1", "'id', null", "'name', 'a'"],
    refused: ["'id', 'a'", "'name', 1"],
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
    name: 'brands on a type parameter, a tuple and a date',
    code: `${brand}
export function onCall<T extends string>(a: T & Brand, b: [number] & Brand, c: Date & Brand) {}`,
    accepted: ["brand('a'), brand<[number]>([1]), brand(new Date())"],
    refused: [
      '1, brand<[number]>([1]), brand(new Date())',
      "brand('a'), [1, 2], brand(new Date())",
      "brand('a'), brand<[number]>([1]), 'x'",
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
    name: 'a rest parameter that no arguments fit',
    code: `export function onCall(...a: [1] & [2]) {}`,
    accepted: [],
    refused: ['', '1', '1, 2'],
  },
  {
    name: 'an object with a field that has no value',
    code: `class JsonNull { declare private type: never; id = 1 }
export function onCall(a: string | JsonNull | { gone: never }) {}`,
    accepted: ["'a'"],
    refused: ['{ id: 1 }', '{ gone: undefined }'],
  },
  {
    name: 'file, blob and stream arguments',
    code: 'export function onCall(file: File, blob: Blob, stream: ReadableStream) {}',
    accepted: ["new File([], 'a'), new Blob(), new ReadableStream()"],
    refused: [
      'new Blob(), new Blob(), new ReadableStream()',
      "new File([], 'a'), 'x', new ReadableStream()",
      "new File([], 'a'), new Blob(), []",
    ],
  },
]
