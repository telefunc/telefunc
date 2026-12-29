// What a page can send, all the way: the build reads the types of telefunctions, and the server gets real requests.
import fs from 'node:fs'
import path from 'node:path'
import { pathToFileURL } from 'node:url'
import { stringify } from '@brillout/json-serializer/stringify'
import { afterAll, beforeEach, expect, it, vi } from 'vitest'
import { createClient } from '../../../client/createClient.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { toPosixPath } from '../../../utils/path.js'
import { useProgram } from '../../shared/transformer/shields/compiler/Compiler.js'
import { generateShields } from '../../shared/transformer/shields/generateShields.js'
import { onBug } from '../runTelefunc/onBug.js'
import { serve } from '../telefunc.js'
import { setShields } from './telefunctionTypes.js'

vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({ importServerProductionEntry: async () => false }))

const directory = fs.realpathSync.native(fs.mkdtempSync(path.join(import.meta.dirname, '../../../.page-')))
const app = { root: toPosixPath(directory), extensions: [] }
const server = toPosixPath(path.join(import.meta.dirname, '../index.ts'))
const compilerOptions = { strict: true, target: 'esnext', module: 'esnext', moduleResolution: 'bundler', types: [] }
fs.writeFileSync(path.join(directory, 'tsconfig.json'), JSON.stringify({ compilerOptions, include: ['*'] }))
afterAll(() => fs.rmSync(directory, { recursive: true }))

const bugs: unknown[] = []
onBug((err) => void bugs.push(err))
beforeEach(() => {
  bugs.length = 0
  vi.spyOn(console, 'error').mockImplementation(() => {})
})

/** What a telefunc file exports, once its types are set as the build does */
async function load(name: string, code: string): Promise<Record<string, any>> {
  const file = path.join(directory, name)
  fs.writeFileSync(file, code)
  const { default: _, ...exported } = await import(pathToFileURL(file).href)
  const names = Object.keys(exported)
  const exportList = names.map((exportName) => ({ exportName, localName: null }))
  const shields = await generateShields({ telefuncFile: toPosixPath(file), exportList, app })
  const install = path.join(directory, `${name}.install.ts`)
  fs.writeFileSync(install, `import { ${names.join(', ')} } from './${name}'\n${shields}`)
  await import(pathToFileURL(install).href)
  return exported
}

const url = 'http://localhost/_telefunc'
const makeRequest = (kind: 'txt' | 'bin', body: BodyInit) =>
  new Request(url, { method: 'POST', headers: { 'content-type': 'text/plain', 'x-telefunc-request': kind }, body })

// Each value is sent to a telefunction of each type.
// biome-ignore format: a line for each would be long
const TYPES = [
  'string', "'a'", 'number', '1', 'bigint', '2n', 'boolean', 'true', "true | 'a'", 'null', 'undefined', 'void', 'any',
  'unknown', 'never', '{}', 'object', 'Date', 'RegExp', 'Uint8Array', 'Promise<string>', 'symbol',
  '`id-${number}`', '`${string}-${bigint}`', '`${boolean}`', "Capitalize<'a' | 'b'>",
  'string[]', 'readonly (string | number)[]', '[string, number?]', '[...number[], string]', '[1, ...string[], 2]', '[]',
  '{ a: string }', '{ a?: number }', "{ a: 'x' } | { a: 1; b: 1 }", '{ a: string } & { b?: 1 }', '{ a: null | { b: 1 } }',
  "Pick<{ a: 1; b: 2 }, 'a'>", "Omit<{ a: 1; b: 2 }, 'a'>", "Partial<Record<'a' | 'b', 1>>", 'Record<string, 1>',
  '{ [key: `x-${string}`]: 1 }', "({ a: 'x' } | { a: 1 }) & { a: 1 }", 'Map<string, number>', "ReadonlyMap<'x', unknown>",
  '{ a: string | 1 | { b: 1 } } & { a: { b: 1 } }', '{ a: string[] | Date | { b: 1 } } & { a: { b: 1 } }',
  'Set<string>', 'Set<1> | null', "Exclude<string | Date, string>", 'NonNullable<string | null>', 'Awaited<Promise<1>>',
]
// biome-ignore format: a line for each would be long
const VALUES = [
  "'a'", "'A'", "'x'", "''", "'id-1'", "'id-x'", "'true'", '0', '1', '-1.5', '2n', '3n', 'true', 'false', 'null', 'undefined',
  'new Date(0)', '/a/', 'new Uint8Array(1)', '[]', "['a']", "['a', 1]", '[1]', "[1, 'a']", "[1, 'a', 2]", '[1, 2]', '[undefined, 1]',
  '{}', "{ a: 'a' }", "{ a: 'x' }", '{ a: 1 }', '{ b: 2 }', '{ a: 1, b: 1 }', '{ a: null }', '{ a: { b: 1 } }', "{ 'x-a': 1 }",
  "{ a: ['a'] }", '{ a: new Date(0) }',
  'new Map([] as const)', "new Map([['x', 1]] as const)", "new Map([[1, 1]] as const)", 'new Set([] as const)',
  "new Set(['a'] as const)", 'new Set([1] as const)',
]

it('a telefunction runs exactly if TypeScript accepts the call', async () => {
  const functions = TYPES.map((type, i) => `export async function on${i}(a: ${type}) {}`)
  const calls = TYPES.flatMap((_, i) => VALUES.map((value) => `void (() => on${i}(${value}))`))
  const code = [...functions, `export default [${VALUES}]`, ...calls].join('\n')
  const exported = await load('types.telefunc.ts', code)

  const file = path.posix.join(app.root, 'types.telefunc.ts')
  const errors = await useProgram({ telefuncFile: file, canChange: false }, app, ({ compiled }) =>
    compiled.getSemanticDiagnostics(file),
  )
  // The number of each call that TypeScript refuses: they come after the functions and the default export, a line each.
  const refused = new Set(errors.map(({ pos }) => code.slice(0, pos).split('\n').length - functions.length - 2))
  const { default: made } = await import(pathToFileURL(file).href)
  const differences: string[] = []
  for (const [i, type] of TYPES.entries()) {
    for (const [j, value] of VALUES.entries()) {
      const body = stringify({ name: `on${i}`, args: [made[j]] })
      const { statusCode } = await serve({ request: makeRequest('txt', body), telefunctions: exported })
      let expected = 200
      if (refused.has(i * VALUES.length + j)) expected = 422
      if (statusCode !== expected) differences.push(`${type} <- ${value}: ${statusCode}`)
    }
  }
  expect(differences).toEqual([])
}, 60_000)

it('what a page sends after its call is of its type too', async () => {
  const telefunctions = await load(
    'later.telefunc.ts',
    `import { BroadcastChannel, Channel, shield } from '${server}'
const channel = new Channel<{ n: number }, number>({ ack: true })
channel.listen(({ n }) => n)
// Of the one that a page gets, the arguments are checked, and of the one that it sends, the answer.
type Double = (n: number) => Promise<number>
export async function onOpen() {
  const double: Double = async (n) => 2 * n
  return { double, channel: channel.client, broadcast: new BroadcastChannel<number>({ key: 'page' }) }
}
export async function onAsk(ask: Double) { return ask(1) }
type Ask = { input: () => number; output: () => number }
const schema = { '~standard': { version: 1, vendor: 'page', validate: (value: any) => ({ value }), types: {} as Ask } } as const
export const onAskShielded = shield(schema, async (ask) => ask())`,
  )
  const fetch: typeof globalThis.fetch = async (input, init) => {
    const response = await serve({ request: new Request(input, init), telefunctions })
    return new Response(response.getReadableWebStream(), { status: response.statusCode, headers: response.headers })
  }
  type Send = (value: unknown) => Promise<unknown>
  const page = createClient<{ onOpen(): Promise<any>; onAsk: Send; onAskShielded: Send }>({ url, fetch })
  const { double, channel, broadcast } = await page.onOpen()
  const ways: Send[] = [
    (value) => double(value),
    (n) => channel.send({ n }),
    (value) => broadcast.publish(value),
    (value) => page.onAsk(() => value),
    (value) => page.onAskShielded(() => value),
  ]
  for (const send of ways) {
    await send(1)
    await expect(send('a'), String(send)).rejects.toThrow(ShieldValidationError)
  }
  expect(bugs).toEqual([])
}, 60_000)

const FILE = { index: 0, size: 1, type: '', name: 'a', lastModified: 0 }
it.each([
  ['a right one', 200, [FILE]],
  ['no metadata', 400, [undefined]],
  ['a name that is no text', 400, [{ ...FILE, name: {} }]],
  ['a size that is no number', 400, [{ ...FILE, size: '1' }]],
  ['an index that is an object', 400, [{ ...FILE, index: { toString: 1 } }]],
  ['two with the same index', 400, [FILE, FILE]],
])('a request with a file: %s', async (_, expected, files) => {
  const telefunctions = { onSave: async (..._files: File[]) => {} }
  const table = [
    { kind: 'shielded', value: 'function', shields: { args: 1 } },
    { kind: 'list', first: [], rest: 'file' },
  ]
  setShields(JSON.stringify(table), [[telefunctions.onSave, 0]])
  const args = files.map((file) => `!TelefuncFile:${stringify(file)}`)
  const call = Buffer.from(JSON.stringify({ name: 'onSave', args }))
  const length = Buffer.alloc(4)
  length.writeUInt32BE(call.length)
  const request = makeRequest('bin', Buffer.concat([length, call, Buffer.from('x')]))
  expect((await serve({ request, telefunctions })).statusCode).toBe(expected)
  expect(bugs).toEqual([])
})
