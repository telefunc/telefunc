import { execFile } from 'node:child_process'
import fs from 'node:fs'
import { createRequire } from 'node:module'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import { build, createServer, type InlineConfig } from 'vite'
import { afterEach, beforeEach, describe, expect, it, onTestFinished } from 'vitest'
import { assert } from '../../utils/assert.js'
import { pluginTransformTelefuncFiles } from './plugins/pluginTransformTelefuncFiles.js'

const viteCli = path.join(path.dirname(createRequire(import.meta.url).resolve('vite/package.json')), 'bin/vite.js')
const plugin = fileURLToPath(new URL('./index.ts', import.meta.url))
const settings: InlineConfig = {
  ssr: { external: ['telefunc', 'telefunc/__internal/loadBuildEntry'] },
  build: {
    ssr: true,
    minify: false,
    rolldownOptions: { input: 'app.telefunc.ts', external: ['telefunc', 'telefunc/__internal/loadBuildEntry'] },
  },
  logLevel: 'error',
}

let root: string
beforeEach(() => {
  root = fs.realpathSync.native(fs.mkdtempSync(path.join(os.tmpdir(), 'vite-')))
  const compilerOptions = { strict: true, target: 'esnext', module: 'esnext', moduleResolution: 'bundler', types: [] }
  write('tsconfig.json', JSON.stringify({ compilerOptions, include: ['*.ts'] }))
  write('package.json', '{ "type": "module" }')
  write(
    'app.telefunc.ts',
    `import type { Id } from './id'\nimport type { Key } from 'client'
export async function onSave(id: Id, key: Key) {}`,
  )
  write('id.ts', 'export type Id = string')
  write('node_modules/client/package.json', '{ "name": "client", "types": "index.d.ts" }')
  write('node_modules/client/index.d.ts', "export type { Key } from './key'")
  write('node_modules/client/key.d.ts', 'export type Key = string')
})
afterEach(() => fs.rmSync(root, { recursive: true }))

it.each([
  ['closes it', 'telefunc()'],
  ["doesn't close it, as webpack", 'telefunc().map(({ closeBundle, ...plugin }) => plugin)'],
])("a build ends once it's done, where the build tool %s", { timeout: 60_000 }, async (_name, plugins) => {
  write(
    'vite.config.ts',
    `import { telefunc } from ${JSON.stringify(plugin)}
export default { plugins: ${plugins}, ...${JSON.stringify(settings)} }`,
  )
  await promisify(execFile)(process.execPath, [viteCli, 'build'], { cwd: root, timeout: 50_000 })
  expect(getArguments(readBuild())).toEqual(['string', 'string'])
})

it('goes on after it closed TypeScript', { timeout: 60_000 }, async () => {
  // Nothing else keeps Node from ending while Vite reads its settings.
  const compiler = fileURLToPath(new URL('../shared/transformer/shields/compiler/Compiler.ts', import.meta.url))
  write(
    'vite.config.ts',
    `import { closeCompiler, useProgram } from ${JSON.stringify(compiler)}
const [root, telefuncFile] = ${JSON.stringify([root, `${root}/app.telefunc.ts`])}
await useProgram({ telefuncFile, canChange: false }, { root, extensions: [] }, async () => {})
await closeCompiler(root)
export default ${JSON.stringify(settings)}`,
  )
  await promisify(execFile)(process.execPath, [viteCli, 'build'], { cwd: root, timeout: 50_000 })
  expect(readBuild()).toContain('onSave')
})

describe('reads all files again', { timeout: 60_000 }, () => {
  it('for the next build in the same process', async () => {
    const run = async () => {
      await build({ ...settings, root, configFile: false, plugins: pluginTransformTelefuncFiles() })
      return getArguments(readBuild())
    }
    expect(await run()).toEqual(['string', 'string'])
    write('id.ts', 'export type Id = number')
    write('node_modules/client/key.d.ts', 'export type Key = boolean')
    expect(await run()).toEqual(['number', 'boolean'])
    write('id.ts', 'export type Id = Missing')
    await expect(run()).rejects.toThrow("Cannot find name 'Missing'")
    write('id.ts', 'export type Id = bigint')
    expect(await run()).toEqual(['bigint', 'boolean'])
  })

  it('after a restart of the development server', async () => {
    const server = await createServer({
      ...settings,
      root,
      configFile: false,
      plugins: pluginTransformTelefuncFiles(),
      server: { middlewareMode: true, ws: false },
      optimizeDeps: { noDiscovery: true },
    })
    onTestFinished(() => server.close())
    const read = async () => {
      const transformed = await server.environments.ssr.transformRequest('/app.telefunc.ts')
      assert(transformed)
      return getArguments(transformed.code)
    }
    expect(await read()).toEqual(['string', 'string'])
    write('node_modules/client/key.d.ts', 'export type Key = boolean')
    await server.restart()
    expect(await read()).toEqual(['string', 'boolean'])
  })
})

function write(file: string, content: string): void {
  fs.mkdirSync(path.dirname(path.join(root, file)), { recursive: true })
  fs.writeFileSync(path.join(root, file), content)
}

function readBuild(): string {
  const dist = path.join(root, 'dist')
  const files = fs.readdirSync(dist, { recursive: true, encoding: 'utf8' }).filter((file) => file.endsWith('js'))
  return files.map((file) => fs.readFileSync(path.join(dist, file), 'utf8')).join('\n')
}

/** The types of the telefunction's arguments, as the generated table has them */
function getArguments(code: string): unknown {
  const [json] = /\[\{.*?\}\](?="|`)/s.exec(code.replaceAll('\\"', '"')) ?? []
  assert(json)
  return JSON.parse(json).find(({ kind }: { kind: string }) => kind === 'list').first
}
