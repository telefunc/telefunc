export { app, compilerOptions, write, generate, load, importCode, diagnostics }

import fs from 'node:fs'
import { randomUUID } from 'node:crypto'
import path from 'node:path'
import { pathToFileURL } from 'node:url'
import { afterAll } from 'vitest'
import { toPosixPath } from '../../../../utils/path.js'
import { useProgram } from './compiler/Compiler.js'
import { closeCompiler } from './compiler/compilers.js'
import { transformTelefuncFileServerSide } from '../transformTelefuncFileServerSide.js'
import { assert } from '../../../../utils/assert.js'

const directory = fs.realpathSync.native(fs.mkdtempSync(path.join(import.meta.dirname, '../../../../.shields-')))
const app = { root: toPosixPath(directory), extensions: [] }
const compilerOptions = { strict: true, target: 'esnext', module: 'esnext', moduleResolution: 'bundler' }
write('tsconfig.json', JSON.stringify({ compilerOptions: { ...compilerOptions, types: [] } }))
afterAll(async () => {
  await closeCompiler(app.root)
  fs.rmSync(app.root, { recursive: true })
})

function diagnostics(name: string) {
  const telefuncFile = path.posix.join(app.root, name)
  return useProgram({ telefuncFile, canChange: false }, app, ({ compiled }) =>
    compiled.getSemanticDiagnostics(telefuncFile),
  )
}

function write(file: string, content: string): void {
  fs.mkdirSync(path.dirname(path.posix.join(app.root, file)), { recursive: true })
  fs.writeFileSync(path.posix.join(app.root, file), content)
}

async function generate(file: string, dependencies: string[] = []) {
  const id = path.posix.join(app.root, file)
  const src = fs.readFileSync(id, 'utf8')
  const add = (files: string[]) => dependencies.push(...files)
  const result = await transformTelefuncFileServerSide(src, id, { root: app.root, isDev: true, addDependencies: add })
  assert(result)
  return result.code
}

async function load(file: string, dependencies: string[] = []) {
  const code = await generate(file, dependencies)
  return importCode(code, path.posix.dirname(file))
}

function importCode(code: string, folder = '.') {
  const file = path.posix.join(folder, `.install-${randomUUID()}.ts`)
  write(file, code)
  return import(pathToFileURL(path.posix.join(app.root, file)).href)
}
