// Exercises `generateShield()` through its tsconfig batch path, on real files.
// Kept apart from generateShield.spec.ts because served shields are recorded for `logResult()`.

import { generateShield, testGetImportPath } from './generateShield.js'
import { getExportList } from '../getExportList.js'
import { afterEach, describe, expect, it, vi } from 'vitest'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

const tmpDirs: string[] = []
afterEach(() => {
  for (const dir of tmpDirs.splice(0)) fs.rmSync(dir, { recursive: true, force: true })
})

function createApp(files: Record<string, string>): string {
  // generateShield() asserts POSIX paths, as Vite passes them
  const dir = fs
    .realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'telefunc-shield-batch-')))
    .split(path.sep)
    .join('/')
  tmpDirs.push(dir)
  files = { 'tsconfig.json': JSON.stringify({ compilerOptions: { strict: true } }), ...files }
  for (const [name, code] of Object.entries(files)) {
    fs.mkdirSync(path.dirname(path.join(dir, name)), { recursive: true })
    fs.writeFileSync(path.join(dir, name), code)
  }
  return dir
}

async function shieldFor(dir: string, name: string, code: string, extensionImports: string[] = []) {
  const filePath = path.posix.join(dir, name)
  const src = [...extensionImports, code].join('\n')
  return generateShield(src, filePath, dir, await getExportList(src, filePath), extensionImports)
}

describe('generateShield batch path', () => {
  it('regenerates a cached shield after a file it imports types from changes', async () => {
    const a = `import type { b } from './b.telefunc'\nexport async function a(x: Parameters<typeof b>[0]) {}\n`
    const bString = `export async function b(x: string) {}\n`
    const bNumber = `export async function b(x: number) {}\n`
    const dir = createApp({ 'a.telefunc.ts': a, 'b.telefunc.ts': bString })

    expect(await shieldFor(dir, 'a.telefunc.ts', a)).toContain('__telefunc_shield(a, [__telefunc_t.string]')
    expect(await shieldFor(dir, 'b.telefunc.ts', bNumber)).toContain('__telefunc_shield(b, [__telefunc_t.number]')
    expect(await shieldFor(dir, 'a.telefunc.ts', a)).toContain('__telefunc_shield(a, [__telefunc_t.number]')
  })

  it('a file that breaks the batch does not block the other files', async () => {
    const good = `export async function good(x: string) {}\n`
    const dir = createApp({
      'good.telefunc.ts': good,
      'bad.telefunc.ts': `export async function bad(cb: () => '') {}\n`,
    })

    expect(await shieldFor(dir, 'good.telefunc.ts', good)).toContain('__telefunc_shield(good, [__telefunc_t.string]')
  })

  it('a file is served the shield of the tsconfig that owns it, whichever batch runs first', async () => {
    const root = `export async function root(x: string) {}\n`
    const app = `import type { T } from '#t'\nexport async function app(x: T) {}\n`
    const dir = createApp({
      'tsconfig.json': JSON.stringify({
        compilerOptions: { strict: true },
        include: ['**/*.ts'],
        references: [{ path: './app/tsconfig.app.json' }],
      }),
      'app/tsconfig.app.json': JSON.stringify({
        compilerOptions: { strict: true, composite: true, baseUrl: '.', paths: { '#t': ['./t.ts'] } },
        include: ['./**/*.ts'],
      }),
      'app/t.ts': 'export type T = number\n',
      'root.telefunc.ts': root,
      'app/app.telefunc.ts': app,
    })

    // The root tsconfig's batch also loads app/app.telefunc.ts, where `#t` doesn't resolve.
    await shieldFor(dir, 'root.telefunc.ts', root)
    expect(await shieldFor(dir, 'app/app.telefunc.ts', app)).toContain('__telefunc_shield(app, [__telefunc_t.number]')
  })

  it('a tsconfig without `strict` reports the usage error', async () => {
    const f = `export async function f(x: string) {}\n`
    const dir = createApp({
      'tsconfig.json': JSON.stringify({ compilerOptions: { strict: false } }),
      'f.telefunc.ts': f,
    })

    await expect(shieldFor(dir, 'f.telefunc.ts', f)).rejects.toThrow('Set `compilerOptions.strict` to `true`')
  })

  it('files with extension imports are served from the batch', async () => {
    const extensionImports = [`import type {} from './ext'`]
    const one = `export async function one(x: string) {}\n`
    const two = `export async function two(x: number) {}\n`
    const dir = createApp({ 'ext.ts': 'export {}\n', 'one.telefunc.ts': one, 'two.telefunc.ts': two })

    vi.stubEnv('TELEFUNC_SHIELD_DEBUG', '1')
    const stderr = vi.spyOn(process.stderr, 'write').mockImplementation(() => true)
    try {
      expect(await shieldFor(dir, 'one.telefunc.ts', one, extensionImports)).toContain('__telefunc_shield(one,')
      expect(await shieldFor(dir, 'two.telefunc.ts', two, extensionImports)).toContain('__telefunc_shield(two,')
      const misses = stderr.mock.calls.filter(([line]) => String(line).includes('cache miss after batch'))
      expect(misses).toEqual([])
    } finally {
      stderr.mockRestore()
      vi.unstubAllEnvs()
    }
  })
})

describe('generateShield import paths', () => {
  it('imports a file beside the aggregate by relative path', () => {
    expect(testGetImportPath('/__agg.ts', '/app/f.telefunc.ts', path.posix)).toBe('./app/f.telefunc')
    expect(testGetImportPath('D:\\__agg.ts', 'D:/app/f.telefunc.ts', path.win32)).toBe('./app/f.telefunc')
  })

  it('imports a file on another Windows drive by absolute path', () => {
    expect(testGetImportPath('D:\\__agg.ts', 'C:\\pkg\\TypeToShield.ts', path.win32)).toBe('C:/pkg/TypeToShield')
  })
})
