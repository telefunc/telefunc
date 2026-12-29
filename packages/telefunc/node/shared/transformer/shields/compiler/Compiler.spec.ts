import { ChildProcess } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { setTimeout } from 'node:timers/promises'
import { afterEach, beforeEach, expect, it, onTestFinished, vi } from 'vitest'
import { assert } from '../../../../../utils/assert.js'
import { toPosixPath } from '../../../../../utils/path.js'
import { generateShields } from '../generateShields.js'
import { closeCompiler } from './Compiler.js'

const compilerOptions = { strict: true, target: 'esnext', module: 'esnext', moduleResolution: 'bundler', types: [] }

let root: string
beforeEach(() => {
  root = toPosixPath(fs.realpathSync.native(fs.mkdtempSync(path.join(os.tmpdir(), 'compiler-'))))
})
afterEach(async () => {
  await closeCompiler(root)
  fs.rmSync(root, { recursive: true })
})

it('follows a tsconfig that refers to one that refers to the one of the app', async () => {
  const [ui, app] = [{ path: './tsconfig.ui.json' }, { path: './tsconfig.app.json' }]
  const paths = { '@/*': ['./src/*'] }
  write('tsconfig.json', JSON.stringify({ files: [], references: [ui] }))
  write('tsconfig.ui.json', JSON.stringify({ files: [], references: [app] }))
  // In a circle too
  const composite = { ...compilerOptions, paths, composite: true }
  write('tsconfig.app.json', JSON.stringify({ compilerOptions: composite, include: ['src'], references: [ui] }))
  write('src/id.ts', 'export type Id = `id-${number}`')
  const code = `import type { Id } from '@/id'\nexport async function onLoad(id: Id) {}`
  write('src/load.telefunc.ts', code)
  write('server/load.telefunc.ts', code)
  expect(await generate('src/load.telefunc.ts')).toContain('id-')
  expect(await generate('server/load.telefunc.ts')).toContain('id-')
})

it('knows the global types of `@types` packages without a tsconfig', async () => {
  write('node_modules/@types/geo/index.d.ts', 'declare type Point = { latitude: number }')
  write('node_modules/@types/geo/package.json', '{ "name": "@types/geo", "types": "index.d.ts" }')
  write('point.telefunc.ts', 'export async function onLoad(point: Point) {}')
  expect(await generate('point.telefunc.ts')).toContain('latitude')
})

it('reads the file of a package again that declares an alias', async () => {
  write('tsconfig.json', JSON.stringify({ compilerOptions }))
  write('node_modules/client/index.d.ts', "export type Id = 'before'")
  write('node_modules/client/package.json', '{ "name": "client", "types": "index.d.ts" }')
  write('id.telefunc.ts', `import type { Id } from 'client'\nexport async function onLoad(id: Id) {}`)
  expect(await generate('id.telefunc.ts')).toContain('before')
  write('node_modules/client/index.d.ts', "export type Id = 'after'")
  expect(await generate('id.telefunc.ts')).toContain('after')
})

it.each([0, 200])('starts TypeScript anew if its process ended %d ms before a question', async (ms) => {
  write('tsconfig.json', JSON.stringify({ compilerOptions }))
  write('id.telefunc.ts', "export async function onLoad(id: 'an-id') {}")
  const ref = vi.spyOn(ChildProcess.prototype, 'ref')
  onTestFinished(() => ref.mockRestore())
  await generate('id.telefunc.ts')
  const [child] = ref.mock.contexts
  assert(child instanceof ChildProcess)
  expect(child.spawnargs).toContain(root)
  expect(child.kill()).toBe(true)
  await setTimeout(ms)
  await expect(generate('id.telefunc.ts')).rejects.toThrow()
  expect(await generate('id.telefunc.ts')).toContain('an-id')
})

function write(file: string, content: string): void {
  fs.mkdirSync(path.dirname(path.join(root, file)), { recursive: true })
  fs.writeFileSync(path.join(root, file), content)
}

function generate(file: string): Promise<string> {
  return generateShields({
    telefuncFile: `${root}/${file}`,
    exportList: [{ exportName: 'onLoad', localName: null }],
    app: { root, extensions: [] },
    addDependencies: () => {},
  })
}
