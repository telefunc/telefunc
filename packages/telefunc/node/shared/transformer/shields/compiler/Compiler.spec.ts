import { execFileSync } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { setTimeout } from 'node:timers/promises'
import { afterEach, beforeEach, expect, it } from 'vitest'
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

it.each([0, 200])('starts TypeScript anew if its process ended %d ms before a question', async (ms) => {
  write('tsconfig.json', JSON.stringify({ compilerOptions }))
  write('id.telefunc.ts', "export async function onLoad(id: 'an-id') {}")
  await generate('id.telefunc.ts')
  execFileSync('pkill', ['-P', String(process.pid), '-f', root])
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
