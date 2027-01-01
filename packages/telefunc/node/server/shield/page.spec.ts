import { WIRE_VERSION } from '../../../wire-protocol/constants.js'
import { stringify } from '@brillout/json-serializer/stringify'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { createClient } from '../../../client/createClient.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { close } from '../../../client/close.js'
import { diagnostics, load, write } from '../../shared/transformer/shields/app.fixture.js'
import { onBug } from '../runTelefunc/onBug.js'
import { serve } from '../telefunc.js'

vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({ importServerProductionEntry: async () => false }))

const bugs: unknown[] = []
onBug((err) => void bugs.push(err))
beforeEach(() => {
  bugs.length = 0
  vi.spyOn(console, 'error').mockImplementation(() => {})
})

afterEach(() => {
  vi.restoreAllMocks()
  expect(bugs).toEqual([])
})

const url = `http://localhost/_telefunc?wire=${WIRE_VERSION}`
const makeRequest = (kind: 'txt' | 'bin', body: BodyInit) =>
  new Request(url, { method: 'POST', headers: { 'content-type': 'text/plain', 'x-telefunc-request': kind }, body })

// Each value is sent to a telefunction of each type.
// biome-ignore format: a line for each would be long
const TYPES = [
  'string', "'a'", 'number', '1', 'bigint', '2n', 'boolean', 'true', "true | 'a'", 'null', 'undefined', 'void', 'any',
  `{ 'x-"y"': "it's" }`, 'unknown', 'never', '{}', 'object', 'Date', 'RegExp', 'Uint8Array', 'Promise<string>', 'symbol',
  '`id-${number}`', '`id-${bigint}`', '`${string}${bigint}`', '`${number}-${number}-${number}`',
  '`id-${number}${number}-end`', '`${string}@${string}.${string}`', '`${boolean}`', "Capitalize<'a' | 'b'>",
  'string[]', 'readonly (string | number)[]', '[string, number?]', '[...number[], string]', '[1, ...string[], 2]', '[]',
  '{ a: string }', '{ a?: number }', "{ a: 'x' } | { a: 1; b: 1 }", '{ a: string } & { b?: 1 }', '{ a: null | { b: 1 } }',
  "Pick<{ a: 1; b: 2 }, 'a'>", "Omit<{ a: 1; b: 2 }, 'a'>", "Partial<Record<'a' | 'b', 1>>", 'Record<string, 1>',
  '{ a: 1; [key: number]: string }', '{ a: string } & { a: Date }', '[1] | [string, number]',
  '{ [key: `x-${string}`]: 1 }', "({ a: 'x' } | { a: 1 }) & { a: 1 }", 'Map<string, number>', "ReadonlyMap<'x', unknown>",
  '{ a: string | 1 | { b: 1 } } & { a: { b: 1 } }', '{ a: string[] | Date | { b: 1 } } & { a: { b: 1 } }',
  '{ a: number } | { b: number }', '{ a: 1 } | ({ a: 1 } & { b: string })', '{ a: number; [key: string]: unknown }',
  '{ [key: string]: string | number; [key: `x-${string}`]: number }',
  '{ a: true; b: 1 } | { a: false }', '{ a: string | Date } & { a: Date }', 'string[] & { 0: string }',
  'Set<string>', 'ReadonlySet<1> | null', 'Set<number> & Set<1>', "Exclude<string | Date, string>",
]
// biome-ignore format: a line for each would be long
const VALUES = [
  "'a'", "'A'", "'x'", "''", "'id-1'", "'id-x'", "'true'", '0', '1', '-1.5', '2n', '3n', 'true', 'false', 'null', 'undefined',
  "'id-1e999'", "'id-Infinity'", `'id-${'9'.repeat(310)}'`,
  "'id-1.5'", "'id--12'", "'id-1e3'", "'id-'", "'id-12-end'", "'id-1-end'", "'😀1'", "'😀x'", "'1'",
  "'2026-05-09'", "'2026-May-09'", "'2026-05-'", "'a@b.c.d'", "'a.b@c'",
  'new Date(0)', '/a/', 'new Uint8Array(1)', '[]', "['a']", "['a', 1]", '[1]', "[1, 'a']", "[1, 'a', 2]", '[1, 2]', '[undefined, 1]',
  '{}', "{ a: 'a' }", "{ a: 'x' }", '{ a: 1 }', '{ b: 2 }', '{ a: 1, b: 1 }', '{ a: null }', '{ a: { b: 1 } }', "{ 'x-a': 1 }",
  "{ a: 1, 5: 'a' }", "{ a: 1, '05': 'a' }", "{ a: 1, 5: 1 }",
  `{ 'x-"y"': "it's" }`, "{ a: ['a'] }", '{ a: new Date(0) }',
  "{ 'x-a': 'b' }", "{ a: 1, b: 'x' }", '{ a: true, b: 1 }', '{ a: false }',
  'new Map()', "new Map<'x', number>([['x', 1]])", "new Map([[1, 1]])", "new Map([['x', 'a']])",
  'new Set()', "new Set(['a'])", 'new Set<1>([1])', 'new Set([2])',
]

it('a telefunction accepts the values that match its TypeScript type', async () => {
  const functions = TYPES.map((type, i) => `export async function on${i}(a: ${type}) {}`)
  // Spreading an object lets TypeScript ignore the extra fields that Telefunc drops.
  const inputs = VALUES.map((value) => {
    if (value.startsWith('{')) return `{ ...${value} }`
    return value
  })
  const calls = TYPES.flatMap((_, i) => inputs.map((value) => `void (() => on${i}(${value}))`))
  const code = [...functions, `export default async () => [${VALUES}]`, ...calls].join('\n')
  const file = 'types.telefunc.ts'
  write(file, code)
  const { default: values, ...telefunctions } = await load(file)
  const made = await values()
  const errors = await diagnostics(file)
  // The calls come after the functions and the default export, a line each.
  const firstCall = functions.length + 1
  const refused = new Set<number>()
  for (const { startPosition, text, code } of errors) {
    if (!startPosition || startPosition.line < firstCall) throw new Error(text)
    // No fields in common with an all-optional type: the server accepts the empty object.
    const call = startPosition.line - firstCall
    if (code === 2559 && VALUES[call % VALUES.length]?.startsWith('{')) continue
    refused.add(call)
  }
  const differences: string[] = []
  for (const [i, type] of TYPES.entries()) {
    for (const [j, value] of VALUES.entries()) {
      const body = stringify({ name: `on${i}`, args: [made[j]] })
      const { statusCode } = await serve({ request: makeRequest('txt', body), telefunctions })
      let expected = 200
      if (refused.has(i * VALUES.length + j)) expected = 422
      if (statusCode !== expected) differences.push(`${type} <- ${value}: ${statusCode}`)
    }
  }
  expect(differences).toEqual([])
}, 60_000)

it('gives the page the issues of a schema passed to shield()', async () => {
  type Save = (id: number, todo: unknown) => Promise<void>
  const page = await client<{ onSave: Save; onLoad(): Promise<{ save: Save }> }>(
    'todo.telefunc.ts',
    `import { shield } from '../node/server/shield.js'
const t = shield.type
export const onSave = shield(t.number, { tags: t.array(t.string) }, async () => {})
export const onLoad = async () => ({ save: onSave })`,
  )
  const result = await page.onLoad()
  for (const save of [page.onSave, result.save]) {
    await expect(save(1, { tags: [false] })).rejects.toMatchObject({
      issues: [{ argument: 1, path: ['tags', 0], message: 'Expected `string`, got `boolean`' }],
    })
  }
  await close(result)
})

it('checks callback answers even when a schema handles an unknown type', async () => {
  const page = await client<{ onAsk(input: unknown): Promise<unknown> }>(
    'ask.telefunc.ts',
    `import type { Missing } from './missing'
import { shield } from '../node/server/shield.js'
import type { StandardSchemaV1 } from '../node/server/shield/schema/StandardSchema.js'
type Input = { ask: () => number; extra?: Missing }
const schema: StandardSchemaV1<Input> = {
  '~standard': { version: 1, vendor: 'page', validate: (value: any) => ({ value }) }
}
export const onAsk = shield(schema, async ({ ask }): Promise<Missing> => ask())`,
  )
  expect(await page.onAsk({ ask: () => 1 })).toBe(1)
  await expect(page.onAsk({ ask: () => 'a' })).rejects.toThrow(ShieldValidationError)
})

it('checks answers from callbacks in a list and a map against the matching types', async () => {
  const page = await client<{ onRead(fields: unknown[], options: Map<string, unknown>): Promise<void> }>(
    'callbacks.telefunc.ts',
    `type Field = { read: () => number; data: { n: number } } | { read: () => string; data: { n: string } }
type Option = { read: () => string } | { read: () => number }
export async function onRead(fields: Field[], options: Map<string, Option>) {
  await fields[0].read()
  await options.get('x')?.read()
}`,
  )
  const read = (a: unknown, b: unknown) =>
    page.onRead([{ read: () => a, data: { n: 'x' } }], new Map([['x', { read: () => b }]]))
  await read('a', 1)
  await read('a', 'b')
  await expect(read(1, 1)).rejects.toThrow(ShieldValidationError)
  await expect(read('a', true)).rejects.toThrow(ShieldValidationError)
})

it('lets a callback return a value for void but checks the answer for Promise<void>', async () => {
  const page = await client<{ onFinish(...args: unknown[]): Promise<void> }>(
    'finish.telefunc.ts',
    `export async function onFinish(progress: () => void, ...steps: [...number[], () => Promise<void>, undefined]) {
  await progress()
  for (const step of steps) {
    if (typeof step === 'function') await step()
  }
}`,
  )
  const progress = () => 1
  await page.onFinish(progress, async () => {})
  await expect(page.onFinish(progress, async () => 1)).rejects.toThrow(ShieldValidationError)
})

it('checks the method of a returned object by the type of its nested field', async () => {
  const page = await client<{ onLoad(): Promise<{ update(value: unknown): Promise<void> }> }>(
    'field.telefunc.ts',
    `type Field = { items: string[]; update(value: string): void } | { items: number[]; update(value: number): void }
export async function onLoad(): Promise<Field> { return { items: [1], update() {} } }`,
  )
  const field = await page.onLoad()
  await field.update(1)
  await expect(field.update('a')).rejects.toThrow(ShieldValidationError)
  await close(field)
})

it('logs which returned method has an argument the server cannot check', async () => {
  type Methods = { tag(value: unknown): Promise<void>; patch(id: number, patch: unknown): Promise<void> }
  const page = await client<{ onLoad(): Promise<Methods> }>(
    'returned.telefunc.ts',
    `import type { Missing } from './missing'
interface User { id: number; name: string }
export async function onLoad() {
  return {
    patch: async <K extends keyof User>(id: number, patch: Pick<User, K>) => {},
    tag: async (tag: string | { of: Missing }) => {},
  }
}`,
  )
  const result = await page.onLoad()
  const logged = vi.mocked(console.error)
  await result.tag('a')
  await expect(result.tag({ of: 1 })).rejects.toThrow(ShieldValidationError)
  expect(logged.mock.lastCall?.[0]).toContain("`tag()`: 0.of: Its type isn't known to TypeScript")
  await expect(result.patch(1, { name: 'a' })).rejects.toThrow(ShieldValidationError)
  expect(logged.mock.lastCall?.[0]).toContain('`patch()`: 1: Its type depends on a type parameter')
  await close(result)
})

async function client<Api extends object>(file: string, code: string) {
  write(file, code)
  const telefunctions = await load(file)
  return createClient<Api>({
    url,
    async fetch(input, init) {
      const response = await serve({ request: new Request(input, init), telefunctions })
      return new Response(response.getReadableWebStream(), { status: response.statusCode, headers: response.headers })
    },
  })
}

write('file.telefunc.ts', 'export async function onSave(...files: File[]) {}')
const upload = await load('file.telefunc.ts')
const FILE = { index: 0, size: 1, type: '', name: 'a', lastModified: 0 }
it.each([
  ['valid metadata', 200, [FILE]],
  ['no metadata', 400, [undefined]],
  ['a non-string name', 400, [{ ...FILE, name: {} }]],
  ['a non-numeric size', 400, [{ ...FILE, size: '1' }]],
  ['two with the same index', 400, [FILE, FILE]],
])('a request with a file: %s', async (_, expected, files) => {
  const args = files.map((file) => `!TelefuncFile:${stringify(file)}`)
  const call = Buffer.from(JSON.stringify({ name: 'onSave', args }))
  const length = Buffer.alloc(4)
  length.writeUInt32BE(call.length)
  const request = makeRequest('bin', Buffer.concat([length, call, Buffer.from('x')]))
  expect((await serve({ request, telefunctions: upload })).statusCode).toBe(expected)
})
