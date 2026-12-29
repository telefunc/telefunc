import fs from 'node:fs'
import { randomUUID } from 'node:crypto'
import path from 'node:path'
import { pathToFileURL } from 'node:url'
import { stringify } from '@brillout/json-serializer/stringify'
import { afterAll, beforeAll, describe, expect, it, onTestFinished, vi } from 'vitest'
import { assert } from '../../../../utils/assert.js'
import { getOrCreate } from '../../../../utils/getOrCreate.js'
import { toPosixPath } from '../../../../utils/path.js'
import { config } from '../../../server/serverConfig.js'
import { callReturnedFunction } from '../../../server/shield/callReturnedFunction.js'
import { checkCall } from '../../../server/shield/checkCall.js'
import { getTelefunctionType } from '../../../server/shield/telefunctionTypes.js'
import { ValueShield } from '../../../server/shield/ValueShield.js'
import { ShieldRefusal } from '../../../server/shield/ShieldRefusal.js'
import { findShielded } from '../../../server/shield/types/findShielded.js'
import { addPackageType } from '../../../server/shield/builtin.js'
import { transformTelefuncFileServerSide } from '../transformTelefuncFileServerSide.js'
import { useProgram } from './compiler/Compiler.js'
import { NamedTypes } from './compiler/NamedTypes.js'
import { examples, type Example } from './examples.fixture.js'
import { generateShields } from './generateShields.js'

const directory = fs.realpathSync.native(fs.mkdtempSync(path.join(import.meta.dirname, '../../../../.shields-')))
const app = { root: toPosixPath(directory), extensions: [] }
const here = toPosixPath(import.meta.dirname)
const telefuncId = { telefunctionName: 'onCall' }

beforeAll(() => {
  config.log = { shieldErrors: false }
  const compilerOptions = { strict: true, target: 'esnext', module: 'esnext', moduleResolution: 'bundler', types: [] }
  write('tsconfig.json', JSON.stringify({ compilerOptions, include: ['**/*'] }))
  for (const [i, example] of examples.entries()) write(`example${i}.telefunc.ts`, writeCalls(example))
})
afterAll(() => fs.rmSync(app.root, { recursive: true }))

describe('what TypeScript accepts, and nothing else', () => {
  it('TypeScript accepts and refuses the calls of the examples', async () => {
    const errors: string[] = []
    for (const [i, { name }] of examples.entries()) {
      const file = path.posix.join(app.root, `example${i}.telefunc.ts`)
      const diagnostics = await useProgram({ telefuncFile: file, canChange: false }, app, ({ compiled }) =>
        compiled.getSemanticDiagnostics(file),
      )
      errors.push(...diagnostics.map(({ text }) => `${name}: ${text}`))
    }
    expect(errors).toEqual([])
  }, 60_000)

  it.each(examples.map((example, i) => ({ ...example, i })))('$name', async ({ i, called, accepted, refused }) => {
    const { onCall, calls } = await load(`example${i}.telefunc.ts`)
    let isAccepted = (args: unknown[]) => isCallAccepted(onCall, args)
    if (called) {
      const result = await onCall()
      const fn = calls.find(result)
      const shield = findShields(result, onCall)(fn)
      isAccepted = (args) => isTaken(() => callReturnedFunction(fn, args, shield))
    }
    const getArguments = (...args: unknown[]) => args
    for (const [n, args] of calls.accepted(getArguments).entries())
      expect(await isAccepted(args), accepted[n]).toBe(true)
    for (const [n, args] of calls.refused(getArguments).entries())
      expect(await isAccepted(args), refused[n]).toBe(false)
  })
})

describe('types of packages', () => {
  it('the most specific type, by its name', async () => {
    write(
      'named.telefunc.ts',
      `declare global {
  namespace Telefunc {
    interface ShieldTypeMap { animal: { isAnimal: true }; dog: { isAnimal: true; isDog: true } }
  }
}
export async function onAnimal(a: { isAnimal: true }) {}
export async function onDog(a: { isAnimal: true; isDog: true }) {}`,
    )
    addPackageType('animal', (value) => value === 'animal' || value === 'dog')
    addPackageType('dog', (value) => value === 'dog')
    const { onAnimal, onDog } = await load('named.telefunc.ts')
    expect(await isCallAccepted(onAnimal, ['animal'])).toBe(true)
    expect(await isCallAccepted(onDog, ['dog'])).toBe(true)
    expect(await isCallAccepted(onDog, ['animal'])).toBe(false)
  })

  it('what a page sends to a value of a package', async () => {
    write(
      'marker.telefunc.ts',
      `import type { TELEFUNC_SHIELDS } from '${here}/compiler/shieldKey.ts'
type Payload<T, U> = { readonly [TELEFUNC_SHIELDS]: { data: T; ack: U; empty: never } }
export async function onSend(a: Payload<string, void>) {}
export async function onEither(a: Payload<string, void> | (() => string)) {}
class Message { declare readonly [TELEFUNC_SHIELDS]: { data: number; ack: unknown; empty: never } }
export async function onLoad(): Promise<{ payload: Payload<number, unknown> }> { return { payload: new Message() } }`,
    )
    const { onSend, onEither, onLoad } = await load('marker.telefunc.ts')
    expect(await isCallAccepted(onEither, [() => 'a'])).toBe(true)
    expect(await isCallAccepted(onEither, [() => 1])).toBe(false)
    const payload = {}
    const sent = new ValueShield(telefuncId)
    await checkCall({ telefunction: onSend, args: [payload], telefuncId, shields: new Map([[payload, sent]]) })
    const result = await onLoad()
    const returned = findShields(result, onLoad)(result.payload)
    const isAccepted = (shield: ValueShield, name: string, value: unknown) => !shield.refuses(name, value)
    expect([isAccepted(sent, 'data', 'a'), isAccepted(sent, 'data', 1)]).toEqual([true, false])
    expect([isAccepted(sent, 'ack', undefined), isAccepted(sent, 'ack', 1)]).toEqual([true, false])
    expect(isAccepted(sent, 'empty', undefined)).toBe(false)
    expect([isAccepted(returned, 'data', 1), isAccepted(returned, 'data', 'a')]).toEqual([true, false])
    expect(isAccepted(returned, 'ack', { any: 'thing' })).toBe(true)
  })
})

describe('types that the server cannot check', () => {
  it.each([
    [
      'a type that is not found',
      `import type { Missing } from './missing'
export async function onSave(id: number, ...rest: [todo: { tags: Missing[] }]) {}`,
      ["`1.tags.[]` of `onSave()` isn't known to TypeScript", "Cannot find module './missing'"],
    ],
    [
      'a type without an end',
      `type Grow<T> = { value: T; next?: Grow<T[]> }
export async function onGrow(a: Grow<string>) {}`,
      ['`onGrow()` contains larger and larger types'],
    ],
    [
      'an uppercase text',
      'export async function onOrder(id: Uppercase<string>) {}',
      ['`0` of `onOrder()` is a text pattern that only TypeScript can check (use `string`)'],
    ],
    [
      'an uppercase text inside another one',
      'export async function onOrder(id: `${Uppercase<string>}_ID`) {}',
      ['`0` of `onOrder()` is a text pattern that only TypeScript can check (use `string`)'],
    ],
    [
      'a text of two patterns',
      'export async function onOrder(id: `a${string}` & `${string}b`) {}',
      ['`0` of `onOrder()` can only be checked by TypeScript'],
    ],
    [
      'two tuples in one',
      'export async function onMove(...to: [string | number, boolean] & [string, unknown]) {}',
      ['`onMove()` can only be checked by TypeScript'],
    ],
    [
      'a tuple whose element is narrowed',
      'export async function onMove(to: [string | number, boolean] & { 0: string }) {}',
      ['`0` of `onMove()` can only be checked by TypeScript'],
    ],
    [
      'a class',
      'export async function onCreate(a: { type: { new (): Date; tag: string } }) {}',
      ['`0.type` of `onCreate()` can only be checked by TypeScript'],
    ],
    [
      'a telefunction of type any',
      `declare const imported: any
export const onAny = imported.wrap(async (a: string) => {})`,
      ["`onAny()` isn't known to TypeScript"],
    ],
  ])('%s', async (_name, code, messages) => {
    write('problem.telefunc.ts', code)
    onTestFinished(() => fs.rmSync(path.posix.join(app.root, 'problem.telefunc.ts')))
    let error = ''
    try {
      await generate('problem.telefunc.ts')
    } catch (err) {
      error = String(err)
    }
    for (const message of [...messages, 'problem.telefunc.ts', 'shield()']) expect(error).toContain(message)
  })

  it.each([
    "File & { name: 'a.png' }",
    'Uint8Array & { length: 32 }',
    "RegExp & { flags: 'g' }",
    'Date & RegExp',
    'Set<string> & Set<number>',
    'string[] & { length: 2 }',
    'string[] & { 1: string }',
    'Uint8Array & { 0: 1 }',
    'Date & { [key: string]: string }',
  ])('a type that says more than what the server checks: %s', async (type) => {
    write('narrowed.telefunc.ts', `export async function onCall(a: ${type}) {}`)
    onTestFinished(() => fs.rmSync(path.posix.join(app.root, 'narrowed.telefunc.ts')))
    await expect(generate('narrowed.telefunc.ts')).rejects.toThrow('`0` of `onCall()` can only be checked')
  })

  it.each([
    'Pick<User, K>',
    'Pick<User, K> & { at: number }',
    "Pick<User, K | 'id'>",
    'Record<K, number>',
    'Partial<Tables[N]>',
    'Partial<T>',
    'keyof T',
    'T[L]',
    '`${K}-id`',
    "K extends 'id' ? number : string",
    '() => Pick<User, K>',
  ])('a type that depends on a type parameter: %s', async (type) => {
    write(
      'generic.telefunc.ts',
      `interface User { id: number; name: string }
interface Tables { users: User; posts: { id: number; title: string } }
export async function onCall<
  K extends keyof User, N extends keyof Tables, T extends User, L extends keyof T
>(a: ${type}) {}`,
    )
    onTestFinished(() => fs.rmSync(path.posix.join(app.root, 'generic.telefunc.ts')))
    await expect(generate('generic.telefunc.ts')).rejects.toThrow('of `onCall()` depends on a type parameter')
  })

  it('refuse the calls of a function that a telefunction returned, and the log says why', async () => {
    write(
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
    const { onLoad } = await load('returned.telefunc.ts')
    config.log = { shieldErrors: true }
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => {
      logged.mockRestore()
      config.log = { shieldErrors: false }
    })
    const result = await onLoad()
    const getShield = findShields(result, onLoad)
    const call = async (fn: Function, ...args: unknown[]) => callReturnedFunction(fn, args, getShield(fn))
    await call(result.tag, 'a')
    await expect(call(result.tag, { of: 1 })).rejects.toThrow(ShieldRefusal)
    expect(logged.mock.lastCall?.[0]).toContain("0.of: Expected `a type that isn't known to TypeScript`")
    await expect(call(result.patch, 1, { name: 'a' })).rejects.toThrow(ShieldRefusal)
    expect(logged.mock.lastCall?.[0]).toContain('1: Expected `a type that depends on a type parameter`')
  })

  it('is no problem where no argument needs them', async () => {
    write(
      'fine.telefunc.ts',
      `import type { Missing } from './missing'
import { shield } from '${here}/../../../server/shield.ts'
export async function onLoad(): Promise<Missing> { return null }
export async function onLog(a: any, b: unknown) {}
export const onSave = shield(shield.type.string, async (a: Missing) => {})`,
    )
    const { onLog, onSave } = await load('fine.telefunc.ts')
    expect(await isCallAccepted(onLog, [1, { any: 'thing' }])).toBe(true)
    expect([await isCallAccepted(onSave, ['a']), await isCallAccepted(onSave, [1])]).toEqual([true, false])
  })
})

it('reads a file again after a type that it imports was edited, broken or fixed', async () => {
  write('global.d.ts', 'interface User { id: number }')
  write('todo.ts', `export interface Todo { id: number }`)
  write('edited.telefunc.ts', `import type { Todo } from './todo'\nexport async function onSave(todo: Todo) {}`)
  const { onSave } = await load('edited.telefunc.ts')
  expect(await isCallAccepted(onSave, [{ id: 1 }])).toBe(true)
  const dependencies: string[] = []
  await generate('edited.telefunc.ts', dependencies)
  const [todo, globals] = [path.posix.join(app.root, 'todo.ts'), path.posix.join(app.root, 'global.d.ts')]
  expect(dependencies).toEqual(expect.arrayContaining([todo, globals]))

  write('todo.ts', `export interface Todo { id: number; text: string }`)
  await load('edited.telefunc.ts')
  expect(await isCallAccepted(onSave, [{ id: 1 }])).toBe(false)
  expect(await isCallAccepted(onSave, [{ id: 1, text: 'a' }])).toBe(true)

  fs.rmSync(path.posix.join(app.root, 'todo.ts'))
  await expect(generate('edited.telefunc.ts')).rejects.toThrow("Cannot find module './todo'")
  write('todo.ts', `export interface Todo { text: string }`)
  await load('edited.telefunc.ts')
  expect(await isCallAccepted(onSave, [{ text: 'a' }])).toBe(true)
})

it('reads a file again that declares a global type, wherever it is', async () => {
  const globals = {
    'role.ts': "type Role = 'admin' | 'user'",
    'level.ts': 'const enum Level { low = 1, high }',
    'member.ts': 'interface Member { role: Role }',
  }
  for (const [file, code] of Object.entries(globals)) write(file, `declare global { ${code} }\nexport {}`)
  write('member.telefunc.ts', 'export async function onSave(member: Member, level: Level) {}')
  const { onSave } = await load('member.telefunc.ts')
  expect(await isCallAccepted(onSave, [{ role: 'guest' }, 1])).toBe(false)
  expect(await isCallAccepted(onSave, [{ role: 'user' }, 1])).toBe(true)
  const dependencies: string[] = []
  await generate('member.telefunc.ts', dependencies)
  expect(dependencies).toEqual(
    expect.arrayContaining(Object.keys(globals).map((file) => path.posix.join(app.root, file))),
  )
  expect(dependencies).not.toContain(path.posix.join(app.root, 'member.telefunc.ts'))
})

it('reads a file of a package again that declares a type, as `prisma generate` changes it', async () => {
  const client = 'node_modules/client/index.d.ts'
  write('node_modules/client/package.json', '{ "name": "client", "types": "index.d.ts" }')
  write(client, 'export interface User { id: number }')
  // TypeScript reads the package here, before a telefunction needs it.
  write('client.ts', `export type { User } from 'client'`)
  write('user.telefunc.ts', 'export async function onSave(id: number) {}')
  await load('user.telefunc.ts')
  write(client, 'export interface User { id: number; age: number }')
  write('user.telefunc.ts', `import type { User } from 'client'\nexport async function onSave(user: User) {}`)
  const { onSave } = await load('user.telefunc.ts')
  await load('user.telefunc.ts')
  expect(await isCallAccepted(onSave, [{ id: 1, age: 1 }])).toBe(true)
  for (const name of ['name', 'email']) {
    write(client, `export interface User { id: number; ${name}: string }`)
    await load('user.telefunc.ts')
    expect(await isCallAccepted(onSave, [{ id: 1, [name]: 'a' }])).toBe(true)
    expect(await isCallAccepted(onSave, [{ id: 1 }])).toBe(false)
  }
})

it('reads a file again that was saved while TypeScript was reading it', async () => {
  write('imported/id.ts', 'export type Id = number')
  write('raced.telefunc.ts', `import type { Id } from './imported/id'\nexport async function onSave(id: Id) {}`)
  const { onSave } = await load('raced.telefunc.ts')
  // TypeScript has read the files once our own types are looked up in the program.
  const saveMeanwhile = (type: string) => {
    const { load } = NamedTypes
    vi.spyOn(NamedTypes, 'load').mockImplementationOnce((...args) => {
      write('imported/id.ts', `export type Id = ${type}`)
      return load(...args)
    })
  }
  for (const [type, value] of [
    ['string', 'a'],
    ['boolean', true],
  ] as const) {
    write('imported/id.ts', `export type Id = 'something else'`)
    saveMeanwhile(type)
    await load('raced.telefunc.ts')
    expect(await isCallAccepted(onSave, [value]), type).toBe(false)
    await load('raced.telefunc.ts')
    expect(await isCallAccepted(onSave, [value]), type).toBe(true)
  }
})

it('reads a telefunc file again that was deleted and comes back', async () => {
  write('one.telefunc.ts', 'export async function onOne(id: number) {}')
  write('other.telefunc.ts', 'export async function onOther(id: number) {}')
  const before = await generate('one.telefunc.ts', [], ['onOne'])
  fs.rmSync(path.posix.join(app.root, 'one.telefunc.ts'))
  write('other.telefunc.ts', 'export async function onOther(id: string) {}')
  await generate('other.telefunc.ts')
  write('one.telefunc.ts', 'export async function onOne(id: number) {}')
  expect(await generate('one.telefunc.ts', [], ['onOne'])).toBe(before)
})

describe('tsconfig.json', () => {
  const options = { strict: true, target: 'esnext', module: 'esnext', moduleResolution: 'bundler' }
  const paths = { '#id': ['./src/id.ts'] }
  const references = [{ path: './tsconfig.app.json' }, { path: './tsconfig.node.json' }]
  const node = { compilerOptions: { ...options, composite: true }, include: ['*.config.ts'] }
  const inSrc = { compilerOptions: { ...options, composite: true, types: [], paths }, include: ['src'] }

  it.each<[string, { telefuncFile?: string; from?: string; tsconfigs: Record<string, object> }]>([
    [
      'refers to the one that includes the file',
      {
        tsconfigs: {
          'tsconfig.json': { files: [], references },
          'tsconfig.app.json': inSrc,
          'tsconfig.node.json': node,
        },
      },
    ],
    [
      'includes the file as well as one that it refers to',
      {
        tsconfigs: {
          'tsconfig.json': { compilerOptions: { ...options, paths: { '#id': ['./other.ts'] } }, references },
          'tsconfig.app.json': inSrc,
          'tsconfig.node.json': node,
        },
      },
    ],
    [
      'refers to others that all leave out the file',
      {
        telefuncFile: 'server/id.telefunc.ts',
        tsconfigs: {
          'tsconfig.json': { files: [], references },
          'tsconfig.app.json': inSrc,
          'tsconfig.node.json': node,
        },
      },
    ],
    ['leaves out the file', { telefuncFile: 'server/id.telefunc.ts', tsconfigs: { 'tsconfig.json': inSrc } }],
    [
      'has a `baseUrl`',
      { from: 'id', tsconfigs: { 'tsconfig.json': { compilerOptions: { ...options, baseUrl: './src' } } } },
    ],
    [
      'inherits a `baseUrl` that `paths` start from',
      {
        from: '@/id',
        tsconfigs: {
          'base.json': { compilerOptions: { ...options, baseUrl: './src', paths: { '@/*': ['*'] } } },
          'tsconfig.json': { extends: './base.json' },
        },
      },
    ],
  ])('%s', async (_name, { telefuncFile = 'src/id.telefunc.ts', from = '#id', tsconfigs }) => {
    const root = path.posix.basename(fs.mkdtempSync(path.posix.join(app.root, 'tsconfig-')))
    for (const [file, tsconfig] of Object.entries(tsconfigs)) write(`${root}/${file}`, JSON.stringify(tsconfig))
    write(`${root}/src/id.ts`, 'export type Id = `id-${number}`')
    write(`${root}/other.ts`, 'export type Id = boolean')
    write(`${root}/vite.config.ts`, '')
    write(`${root}/node_modules/a-package/index.d.ts`, 'export type Name = string')
    write(`${root}/node_modules/a-package/package.json`, '{ "name": "a-package", "types": "index.d.ts" }')
    // One that every tsconfig but that of the app may include
    write(`${root}/first.telefunc.ts`, 'export async function onFirst(a: string) {}')
    await load(`${root}/first.telefunc.ts`)
    write(
      `${root}/${telefuncFile}`,
      `import type { Id } from '${from}'
import type { Name } from 'a-package'
export async function onLoad(id: Id, name: Name) {}`,
    )
    const { onLoad } = await load(`${root}/${telefuncFile}`)
    expect(await isCallAccepted(onLoad, ['id-1', 'a'])).toBe(true)
    expect(await isCallAccepted(onLoad, ['a', 'a'])).toBe(false)
    expect(await isCallAccepted(onLoad, ['id-1', 1])).toBe(false)
  })

  it('leaves out the types of a folder that it no longer includes', async () => {
    const include = (...directories: string[]) => {
      write('shop/tsconfig.json', JSON.stringify({ compilerOptions: options, include: directories }))
    }
    include('src', 'legacy')
    write('shop/src/user.ts', 'export interface User { name: string }')
    write(
      'shop/legacy/signup.telefunc.ts',
      `declare module '../src/user' { interface User { age: number } }\nexport async function onSignup() {}`,
    )
    write(
      'shop/src/save.telefunc.ts',
      `import type { User } from './user'\nexport async function onSave(user: User) {}`,
    )
    await load('shop/legacy/signup.telefunc.ts')
    const { onSave } = await load('shop/src/save.telefunc.ts')
    expect(await isCallAccepted(onSave, [{ name: 'Jo' }])).toBe(false)
    include('src')
    await load('shop/src/save.telefunc.ts')
    expect(await isCallAccepted(onSave, [{ name: 'Jo' }])).toBe(true)
  })

  it('keeps optional and nullable values when the app disables strictNullChecks', async () => {
    const compilerOptions = { ...options, strictNullChecks: false }
    write('nullable/tsconfig.json', JSON.stringify({ compilerOptions }))
    write('nullable/load.telefunc.ts', 'export function onLoad(filter?: { query?: string; after: string | null }) {}')
    const { onLoad } = await load('nullable/load.telefunc.ts')
    expect(await isCallAccepted(onLoad, [])).toBe(true)
    expect(await isCallAccepted(onLoad, [{ after: null }])).toBe(true)
    expect(await isCallAccepted(onLoad, [{ after: 'May' }])).toBe(true)
    expect(await isCallAccepted(onLoad, [{}])).toBe(false)
  })

  it('without `types` knows the global types of all `@types` packages', async () => {
    write('types/tsconfig.json', JSON.stringify({ compilerOptions: options }))
    write('types/node_modules/@types/geo/index.d.ts', 'declare type Point = { x: number }')
    write('types/node_modules/@types/geo/package.json', '{ "name": "@types/geo", "types": "index.d.ts" }')
    write('types/point.telefunc.ts', 'export async function onSave(point: Point) {}')
    const { onSave } = await load('types/point.telefunc.ts')
    expect(await isCallAccepted(onSave, [{ x: 1 }])).toBe(true)
    expect(await isCallAccepted(onSave, [{ x: 'a' }])).toBe(false)
  })
})

it('reads thousands of types that lead to each other', { timeout: 60_000 }, async () => {
  const count = 8_000
  const nodes = Array.from(
    { length: count },
    (_, i) => `interface Node${i} { id: ${i}; next?: Node${(i + 1) % count} }`,
  )
  const all = nodes.map((_, i) => `a${i}?: Node${i}`)
  const code = `interface All { ${all.join('; ')} }\nexport async function onLoad(a: All | (() => void)) {}`
  write('nodes.telefunc.ts', `${nodes.join('\n')}\n${code}`)
  const { onLoad } = await load('nodes.telefunc.ts')
  expect(await isCallAccepted(onLoad, [{ a1: { id: 1, next: { id: 2 } } }])).toBe(true)
  expect(await isCallAccepted(onLoad, [{ a1: { id: 1, next: { id: 1 } } }])).toBe(false)
})

it.each([
  [false, true, true],
  [{ dev: false }, true, false],
  [{ prod: false }, false, true],
])(
  'applies config.shield from the build even when the server uses the default: %j',
  async (setting, offInDev, offInProd) => {
    onTestFinished(() => void (config.shield = true))
    for (const [isDev, off] of [
      [true, offInDev],
      [false, offInProd],
    ] as const) {
      const typed = await transform('typed.telefunc.ts', 'id: number', isDev)
      const untyped = await transform('untyped.telefunc.js', 'id', isDev)
      expect(await isCallAccepted(typed, [1])).toBe(true)
      expect(await isCallAccepted(typed, ['a'])).toBe(off)
      expect(await isCallAccepted(untyped, [1])).toBe(off)
      expect(await isCallAccepted(untyped, ['a'])).toBe(off)
    }

    async function transform(file: string, parameter: string, isDev: boolean) {
      const src = `const save = async (${parameter}) => {}\nexport { save as onSave }`
      write(file, src)
      config.shield = setting
      const transformed = await transformTelefuncFileServerSide(src, path.posix.join(app.root, file), app.root, isDev)
      config.shield = true
      assert(transformed)
      const { onSave } = await importCode(transformed.code)
      return onSave
    }
  },
)

/** The example, with a function for each of its calls that TypeScript checks */
function writeCalls({ code, called, typeArguments = '', accepted, refused }: Example): string {
  const writeCall = (args: string) => `    call${typeArguments}(${args}),`
  let type = 'typeof onCall'
  if (called) type = 'ReturnType<typeof find>'
  return [
    code,
    `const find = (result: Awaited<ReturnType<typeof onCall>>) => ${called ?? 'undefined'}`,
    'export const calls = {\n  find,',
    `  accepted: (call: ${type}) => [`,
    ...accepted.map(writeCall),
    `  ],\n  refused: (call: ${type}) => [`,
    ...refused.map((args) => `    // @ts-expect-error\n${writeCall(args)}`),
    '  ],\n}',
  ].join('\n')
}

function write(file: string, content: string): void {
  fs.mkdirSync(path.dirname(path.posix.join(app.root, file)), { recursive: true })
  fs.writeFileSync(path.posix.join(app.root, file), content)
}

function generate(file: string, dependencies: string[] = [], names: string[] = []): Promise<string> {
  return generateShields({
    telefuncFile: path.posix.join(app.root, file),
    exportList: names.map((exportName) => ({ exportName, localName: null })),
    app,
    addDependencies: (files) => dependencies.push(...files),
  })
}

/** What the telefunc file exports, once its shields are set as the build does */
async function load(file: string): Promise<any> {
  const exported = await import(pathToFileURL(path.posix.join(app.root, file)).href)
  const names = Object.keys(exported).filter((name) => name !== 'default')
  const code = await generate(file, [], names)
  await importCode(`import { ${names.join(', ')} } from './${file}'\n${code}`)
  return exported
}

function importCode(code: string) {
  const file = `install-${randomUUID()}.ts`
  write(file, code)
  return import(pathToFileURL(path.posix.join(app.root, file)).href)
}

/** Whether a page may call `onCall` with `args`, and the functions in them may answer what they do */
async function isCallAccepted(onCall: Function, args: unknown[]): Promise<boolean> {
  const shields = new Map<Function, ValueShield>()
  stringify(args, {
    replacer(_key, value) {
      if (typeof value !== 'function') return undefined
      shields.set(value, new ValueShield(telefuncId))
      return { replacement: '' }
    },
  })
  if (!(await isTaken(() => checkCall({ telefunction: onCall, args, telefuncId, shields })))) return false
  for (const [callback, shield] of shields) {
    if (shield.refuses('return', await callback())) return false
  }
  return true
}

async function isTaken(call: () => unknown): Promise<boolean> {
  try {
    await call()
    return true
  } catch (err) {
    if (err instanceof ShieldRefusal) return false
    throw err
  }
}

/** The shields of the functions in `result` */
function findShields(result: unknown, onCall: Function): (value: unknown) => ValueShield {
  const found = new Map<unknown, ValueShield>()
  const resultType = getTelefunctionType(onCall)?.getShield('return')
  assert(resultType)
  for (const [value, type] of findShielded(resultType, result, { has: () => true })) {
    getOrCreate(found, value, () => new ValueShield(telefuncId)).addType(type)
  }
  return (value) => {
    const shield = found.get(value)
    assert(shield)
    return shield
  }
}
