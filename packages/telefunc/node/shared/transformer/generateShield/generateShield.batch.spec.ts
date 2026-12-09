// Exercises `generateShield()` through its tsconfig batch path, on real files.
// Kept apart from generateShield.spec.ts because served shields are recorded for `logResult()`.

import { generateShield } from './generateShield.js'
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
  const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'telefunc-shield-batch-')))
  tmpDirs.push(dir)
  fs.writeFileSync(path.join(dir, 'tsconfig.json'), JSON.stringify({ compilerOptions: { strict: true } }))
  for (const [name, code] of Object.entries(files)) fs.writeFileSync(path.join(dir, name), code)
  return dir
}

async function shieldFor(dir: string, name: string, code: string, extensionImports: string[] = []) {
  const filePath = path.join(dir, name)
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
