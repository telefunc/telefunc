export { app, compilerOptions, write, generate, load, importCode, diagnostics }

import fs from 'node:fs'
import { randomUUID } from 'node:crypto'
import path from 'node:path'
import { pathToFileURL } from 'node:url'
import { afterAll } from 'vitest'
import { toPosixPath } from '../../../../utils/path.js'
import { useProgram } from './compiler/Compiler.js'
import { closeCompiler } from './compiler/compilers.js'
import { generateShields } from './generateShields.js'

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

function generate(file: string, dependencies: string[] = [], names: string[] = []): Promise<string> {
  return generateShields({
    telefuncFile: path.posix.join(app.root, file),
    exportList: names.map((exportName) => ({ exportName, localName: null })),
    app,
    addDependencies: (files) => dependencies.push(...files),
  })
}

/** What the telefunc file exports, once its shields are set as the build does */
async function load(file: string, dependencies: string[] = []) {
  const exported = await import(pathToFileURL(path.posix.join(app.root, file)).href)
  const names = Object.keys(exported).filter((name) => name !== 'default')
  const code = await generate(file, dependencies, names)
  await importCode(`import { ${names.join(', ')} } from './${file}'\n${code}`)
  return exported
}

function importCode(code: string) {
  const file = `.install-${randomUUID()}.ts`
  write(file, code)
  return import(pathToFileURL(path.posix.join(app.root, file)).href)
}
