import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { describe, expect, it, onTestFinished, vi } from 'vitest'
import { ShieldValidationError } from '../../../../shared/ShieldValidationError.js'
import { assert } from '../../../../utils/assert.js'
import { toPosixPath } from '../../../../utils/path.js'
import type { Telefunction } from '../../../server/types.js'
import { config } from '../../../server/serverConfig.js'
import { checkCall } from '../../../server/shield/checkCall.js'
import { ValueShield } from '../../../server/shield/ValueShield.js'
import { ShieldRefusal } from '../../../server/shield/ShieldRefusal.js'
import { transformTelefuncFileServerSide } from '../transformTelefuncFileServerSide.js'
import { closeCompiler } from './compiler/compilers.js'
import { NamedTypes } from './compiler/NamedTypes.js'
import { app, compilerOptions, diagnostics, generate, importCode, load, write } from './app.fixture.js'
import { examples } from './examples.fixture.js'
import { generateShields } from './generateShields.js'

const telefuncId = { telefunctionName: 'onCall' }
config.log = { shieldErrors: false }

function check(telefunction: Telefunction, ...args: unknown[]) {
  return checkCall({ telefunction, args, telefuncId, shields: new Map() })
}

for (const [i, example] of examples.entries()) {
  const { name, code, typeArguments = '', accepted, refused } = example
  const file = `example${i}.telefunc.ts`
  // TypeScript checks each call. Calling the same code with a collector gives the server its arguments.
  const call = (args: string) => `call${typeArguments}(${args}),`
  write(
    file,
    [
      code,
      'export default (call: typeof onCall) => [',
      ...accepted.map(call),
      ...refused.map((args) => `// @ts-expect-error\n${call(args)}`),
      ']',
    ].join('\n'),
  )

  // The first example selected also starts the compiler and opens the project.
  it(name, { timeout: 60_000 }, async () => {
    const { onCall, default: calls } = await load(file)
    expect((await diagnostics(file)).map(({ text }) => text)).toEqual([])
    const lists = await calls((...args: unknown[]) => args)
    for (const args of lists.slice(0, accepted.length)) await check(onCall, ...args)
    for (const args of lists.slice(accepted.length)) await expect(check(onCall, ...args)).rejects.toThrow(ShieldRefusal)
  })
}

it('checks what a page or the server sends to a value of a package', async () => {
  write(
    'marker.telefunc.ts',
    `import type { TELEFUNC_SHIELDS } from '../node/shared/transformer/shields/compiler/shieldKey.js'
import { CHECKED_BY_TYPES, type ValueShield } from 'telefunc/__internal'
type User = { kind: 'guest'; at: { x: number } } | { kind: 'host'; at: { y: number } }
type Data = { user: User; roles?: Map<string, { name: string }> }
class Doc<T = Data> {
  declare static readonly [TELEFUNC_SHIELDS]: {}
  declare static readonly [CHECKED_BY_TYPES]?: ValueShield
  static open<T = Data>() { return new Doc<T>(this[CHECKED_BY_TYPES]) }
  declare readonly [TELEFUNC_SHIELDS]: { data: T; ack: void; empty: never }
  constructor(readonly types?: ValueShield) {}
}
export async function onOpen() { return Doc.open().types?.check('data', {}) }
export async function onGeneric<T extends object>() { return Doc.open<T & Data>().types }
export async function onCall(doc: Doc) {}`,
  )
  const { onCall, onOpen, onGeneric } = await load('marker.telefunc.ts')
  const generic = await onGeneric()
  expect(generic?.has('data')).toBe(false)
  expect(generic?.has('ack')).toBe(true)
  await expect(onOpen()).rejects.toThrow(ShieldValidationError)
  const doc = {}
  const valueShield = new ValueShield(telefuncId)
  await checkCall({ telefunction: onCall, args: [doc], telefuncId, shields: new Map([[doc, valueShield]]) })
  valueShield.check('ack', undefined)
  expect(() => valueShield.check('ack', 1)).toThrow(ShieldRefusal)
  expect(() => valueShield.check('empty', undefined)).toThrow(ShieldRefusal)
  const roles = new Map([['a', { name: 'admin', id: 1 }]])
  const data = { user: { kind: 'guest', at: { x: 1, y: 2 } }, roles, id: 1 }
  expect(valueShield.check('data', data)).toEqual({
    user: { kind: 'guest', at: { x: 1 } },
    roles: new Map([['a', { name: 'admin' }]]),
  })
  expect(() => valueShield.check('data', { user: { kind: 'host', at: { x: 1 } } })).toThrow(ShieldRefusal)
})

describe('types that stop the build', () => {
  it('names the missing import and the argument that needs it', async () => {
    write(
      'problem.telefunc.ts',
      `import type { Missing } from './missing'
export async function onSave(id: number, ...rest: [todo: { tags: Missing[] }]) {}`,
    )
    const build = generate('problem.telefunc.ts')
    await expect(build).rejects.toThrow("`1.tags.[]` of `onSave()` isn't known to TypeScript")
    await expect(build).rejects.toThrow("Cannot find module './missing'")
  })

  it('stops when each nested type is larger than the last', async () => {
    write(
      'grow.telefunc.ts',
      `type Grow<T> = { value: T; next?: Grow<T[]> }
export async function onGrow(a: Grow<string>) {}`,
    )
    await expect(generate('grow.telefunc.ts')).rejects.toThrow('contains larger and larger types')
  })

  it('refuses an export of type any', async () => {
    write('any.telefunc.ts', 'declare const imported: any\nexport const onAny = imported.wrap(async () => {})')
    await expect(generate('any.telefunc.ts')).rejects.toThrow("`onAny()` isn't known to TypeScript")
  })

  it.each(['Uppercase<string>', '`${Uppercase<string>}_ID`'])('cannot check the pattern %s', async (type) => {
    write('pattern.telefunc.ts', `export async function onCall(a: ${type}) {}`)
    await expect(generate('pattern.telefunc.ts')).rejects.toThrow('a text pattern')
  })

  it('cannot check a rest parameter that must fit two different tuples', async () => {
    const rest = '[string | number, boolean] & [string, unknown]'
    write('rest.telefunc.ts', `export async function onMove(...to: ${rest}) {}`)
    await expect(generate('rest.telefunc.ts')).rejects.toThrow('`onMove()` can only be checked')
  })

  it.each([
    '{ new (): Date; tag: string }',
    '`a${string}` & `${string}b`',
    "File & { name: 'a.png' }",
    'Set<string> & Set<number>',
    'string[] & { 1: string }',
    '[string | number, boolean] & { 0: string }',
    'Date & { [key: string]: string }',
  ])('cannot check all the constraints of %s', async (type) => {
    write('narrowed.telefunc.ts', `export async function onCall(a: ${type}) {}`)
    await expect(generate('narrowed.telefunc.ts')).rejects.toThrow('`0` of `onCall()` can only be checked')
  })

  it.each([
    'Pick<User, K> & { at: number }',
    "Pick<User, K | 'id'>",
    'Partial<T>',
    'keyof T',
    'T[L]',
    '`${K}-id`',
    '() => Pick<User, K>',
  ])('needs the type parameter of %s', async (type) => {
    write(
      'generic.telefunc.ts',
      `interface User { id: number; name: string }
export async function onCall<K extends keyof User, T extends User, L extends keyof T>(a: ${type}) {}`,
    )
    await expect(generate('generic.telefunc.ts')).rejects.toThrow('depends on a type parameter')
  })
})

it('reads a file again after a type that it imports was edited, broken or fixed', async () => {
  write('todo.ts', `export interface Todo { id: number }`)
  write('edited.telefunc.ts', `import type { Todo } from './todo'\nexport async function onSave(todo: Todo) {}`)
  const dependencies: string[] = []
  let api = await load('edited.telefunc.ts', dependencies)
  expect(dependencies).toContain(path.posix.join(app.root, 'todo.ts'))
  await check(api.onSave, { id: 1 })

  write('todo.ts', `export interface Todo { id: number; text: string }`)
  api = await load('edited.telefunc.ts')
  await expect(check(api.onSave, { id: 1 })).rejects.toThrow(ShieldRefusal)
  await check(api.onSave, { id: 1, text: 'a' })

  fs.rmSync(path.posix.join(app.root, 'todo.ts'))
  await expect(generate('edited.telefunc.ts')).rejects.toThrow("Cannot find module './todo'")
  write('todo.ts', `export interface Todo { text: string }`)
  api = await load('edited.telefunc.ts')
  await check(api.onSave, { text: 'a' })
})

it('watches files that declare global types', async () => {
  write('global.d.ts', 'interface User { id: number }')
  write('role.ts', "declare global { type Role = 'admin' | 'user' }\nexport {}")
  write('member.ts', 'declare global { interface Member { role: Role } }\nexport {}')
  write('member.telefunc.ts', 'export async function onSave(member: Member) {}')
  const dependencies: string[] = []
  let api = await load('member.telefunc.ts', dependencies)
  await check(api.onSave, { role: 'user' })
  for (const file of ['role.ts', 'member.ts', 'global.d.ts']) {
    expect(dependencies).toContain(path.posix.join(app.root, file))
  }
  expect(dependencies).not.toContain(path.posix.join(app.root, 'member.telefunc.ts'))
  write('role.ts', "declare global { type Role = 'admin' }\nexport {}")
  api = await load('member.telefunc.ts')
  await expect(check(api.onSave, { role: 'user' })).rejects.toThrow(ShieldRefusal)
})

it('reads a package again when it regenerates its types', async () => {
  const file = 'node_modules/client/index.d.ts'
  write('node_modules/client/package.json', '{ "name": "client", "types": "index.d.ts" }')
  write(file, "export type Id = 'before'")
  write('client.ts', "export type { Id } from 'client'")
  write('user.telefunc.ts', 'export async function onSave(id: number) {}')
  await generate('user.telefunc.ts')
  write(file, "export type Id = 'after'")
  write('user.telefunc.ts', "import type { Id } from 'client'\nexport async function onSave(id: Id) {}")
  const dependencies: string[] = []
  await load('user.telefunc.ts', dependencies)
  expect(dependencies).toContain(path.posix.join(app.root, file))
  let api = await load('user.telefunc.ts')
  await check(api.onSave, 'after')
  write(file, "export type Id = 'latest'")
  api = await load('user.telefunc.ts')
  await check(api.onSave, 'latest')
  await expect(check(api.onSave, 'after')).rejects.toThrow(ShieldRefusal)
})

it('reads a file again that was saved while TypeScript was reading it', async () => {
  write('imported/id.ts', 'export type Id = number')
  write('raced.telefunc.ts', `import type { Id } from './imported/id'\nexport async function onSave(id: Id) {}`)
  await load('raced.telefunc.ts')
  // TypeScript has read the files once our own types are looked up in the program.
  const read = NamedTypes.load
  vi.spyOn(NamedTypes, 'load').mockImplementationOnce((...args) => {
    write('imported/id.ts', 'export type Id = boolean')
    return read(...args)
  })
  onTestFinished(() => void vi.restoreAllMocks())
  write('imported/id.ts', 'export type Id = string')
  let api = await load('raced.telefunc.ts')
  await check(api.onSave, 'a')
  api = await load('raced.telefunc.ts')
  await check(api.onSave, true)
  await expect(check(api.onSave, 'a')).rejects.toThrow(ShieldRefusal)
})

it('reads a telefunc file again that was deleted and comes back', async () => {
  write('one.telefunc.ts', 'export async function onOne(id: number) {}')
  write('other.telefunc.ts', 'export async function onOther(id: number) {}')
  await load('one.telefunc.ts')
  fs.rmSync(path.posix.join(app.root, 'one.telefunc.ts'))
  write('other.telefunc.ts', 'export async function onOther(id: string) {}')
  await generate('other.telefunc.ts')
  write('one.telefunc.ts', 'export async function onOne(id: number) {}')
  const { onOne } = await load('one.telefunc.ts')
  await check(onOne, 1)
})

describe('tsconfig.json', () => {
  const paths = { '#id': ['./src/id.ts'] }
  const references = [{ path: './tsconfig.app.json' }, { path: './tsconfig.node.json' }]
  const node = { compilerOptions: { ...compilerOptions, composite: true }, include: ['*.config.ts'] }
  const inSrc = { compilerOptions: { ...compilerOptions, composite: true, types: [], paths }, include: ['src'] }
  const solution = {
    'tsconfig.json': { files: [], references },
    'tsconfig.app.json': inSrc,
    'tsconfig.node.json': node,
  }
  const ui = { path: './tsconfig.ui.json' }
  const circular = {
    ...solution,
    'tsconfig.json': { files: [], references: [ui] },
    'tsconfig.ui.json': { files: [], references },
    'tsconfig.app.json': { ...inSrc, references: [ui] },
  }
  const other = { compilerOptions: { ...compilerOptions, paths: { '#id': ['./other.ts'] } }, references }
  const base = { ...compilerOptions, baseUrl: './src' }

  it.each([
    ['prefers the referenced project', { ...solution, 'tsconfig.json': other }, 'src', '#id'],
    ['uses the app paths for a file outside all projects', solution, 'server', '#id'],
    ['uses the nearest config for an excluded file', { 'tsconfig.json': inSrc }, 'server', '#id'],
    ['follows nested references once', circular, 'src', '#id'],
    ['resolves baseUrl', { 'tsconfig.json': { compilerOptions: base } }, 'src', 'id'],
    [
      'resolves inherited paths relative to baseUrl',
      {
        'base.json': { compilerOptions: { ...base, paths: { '@/*': ['*'] } } },
        'tsconfig.json': { extends: './base.json' },
      },
      'src',
      '@/id',
    ],
  ])('%s', async (_name, tsconfigs, folder, from) => {
    const root = path.posix.basename(fs.mkdtempSync(path.posix.join(app.root, 'tsconfig-')))
    for (const [file, tsconfig] of Object.entries(tsconfigs)) write(`${root}/${file}`, JSON.stringify(tsconfig))
    write(`${root}/src/id.ts`, 'export type Id = `id-${number}`')
    write(`${root}/other.ts`, 'export type Id = boolean')
    write(`${root}/vite.config.ts`, '')
    const file = `${root}/${folder}/id.telefunc.ts`
    write(file, `import type { Id } from '${from}'\nexport async function onLoad(id: Id) {}`)
    const { onLoad } = await load(file)
    await check(onLoad, 'id-1')
    await expect(check(onLoad, 'a')).rejects.toThrow(ShieldRefusal)
  })

  it('leaves out the types of a folder that it no longer includes', async () => {
    const include = (...directories: string[]) => {
      write('shop/tsconfig.json', JSON.stringify({ compilerOptions, include: directories }))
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
    let api = await load('shop/src/save.telefunc.ts')
    await expect(check(api.onSave, { name: 'Jo' })).rejects.toThrow(ShieldRefusal)
    include('src')
    api = await load('shop/src/save.telefunc.ts')
    await check(api.onSave, { name: 'Jo' })
  })

  it('keeps optional and nullable values when the app disables strictNullChecks', async () => {
    const options = { ...compilerOptions, strictNullChecks: false }
    write('nullable/tsconfig.json', JSON.stringify({ compilerOptions: options }))
    write('nullable/load.telefunc.ts', 'export function onLoad(filter?: { query?: string; after: string | null }) {}')
    const { onLoad } = await load('nullable/load.telefunc.ts')
    await check(onLoad)
    await check(onLoad, { after: null })
    await expect(check(onLoad, {})).rejects.toThrow(ShieldRefusal)
  })

  it.each(['without tsconfig.json', 'without compilerOptions.types'])('includes @types %s', async (mode) => {
    const root = toPosixPath(fs.realpathSync.native(fs.mkdtempSync(path.join(os.tmpdir(), 'compiler-'))))
    onTestFinished(async () => {
      await closeCompiler(root)
      fs.rmSync(root, { recursive: true })
    })
    if (mode === 'without compilerOptions.types')
      fs.writeFileSync(`${root}/tsconfig.json`, JSON.stringify({ compilerOptions }))
    const geo = `${root}/node_modules/@types/geo`
    fs.mkdirSync(geo, { recursive: true })
    fs.writeFileSync(`${geo}/index.d.ts`, 'declare type Point = { latitude: number }')
    const telefuncFile = `${root}/point.telefunc.ts`
    fs.writeFileSync(telefuncFile, 'export async function onSave(point: Point) {}')
    const table = await generateShields({ telefuncFile, app: { root, extensions: [] } })
    expect(table?.json).toContain('latitude')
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
  await check(onLoad, { a1: { id: 1, next: { id: 2 } } })
  await expect(check(onLoad, { a1: { id: 1, next: { id: 1 } } })).rejects.toThrow(ShieldRefusal)
})

it.each([
  { file: 'typed.telefunc.ts', parameter: 'id: number', isDev: true, setting: { dev: false }, enabled: false },
  { file: 'typed.telefunc.ts', parameter: 'id: number', isDev: false, setting: { dev: false }, enabled: true },
  { file: 'untyped.telefunc.js', parameter: 'id', isDev: false, setting: { prod: false }, enabled: false },
])(
  'honors config.shield from the build for $file (dev $isDev)',
  async ({ file, parameter, isDev, setting, enabled }) => {
    const src = `const save = async (${parameter}) => id
export { save as onSave }
export async function onCopy() { return save('a') }`
    write(file, src)
    onTestFinished(() => void (config.shield = true))
    config.shield = setting
    const id = path.posix.join(app.root, file)
    const transformed = await transformTelefuncFileServerSide(src, id, { root: app.root, isDev })
    config.shield = true
    assert(transformed)
    const { onSave, onCopy } = await importCode(transformed.code)
    if (enabled) {
      await check(onSave, 1)
      expect(await onSave(1)).toBe(1)
      await expect(check(onSave, 'a')).rejects.toThrow(ShieldRefusal)
      await expect(onCopy()).rejects.toThrow(ShieldValidationError)
    } else {
      await check(onSave, 'a')
      expect(await onCopy()).toBe('a')
    }
  },
)
