import { execFile } from 'node:child_process'
import fs from 'node:fs'
import { createRequire } from 'node:module'
import { randomUUID } from 'node:crypto'
import path from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { promisify } from 'node:util'
import { build, createServer, type InlineConfig } from 'vite'
import { afterEach, beforeEach, describe, expect, it, onTestFinished } from 'vitest'
import { config } from '../server/serverConfig.js'
import { checkCall } from '../server/shield/checkCall.js'
import { ShieldRefusal } from '../server/shield/ShieldRefusal.js'
import { pluginTransformTelefuncFiles } from './plugins/pluginTransformTelefuncFiles.js'

const viteCli = path.join(path.dirname(createRequire(import.meta.url).resolve('vite/package.json')), 'bin/vite.js')
const plugin = fileURLToPath(new URL('./index.ts', import.meta.url))
const settings: InlineConfig = {
  ssr: { external: ['telefunc', 'telefunc/__internal/loadBuildEntry'] },
  build: {
    ssr: true,
    minify: false,
    rolldownOptions: {
      input: { app: 'app.telefunc.ts' },
      external: ['telefunc', 'telefunc/__internal/loadBuildEntry'],
    },
  },
  logLevel: 'error',
}

let root: string
beforeEach(() => {
  config.log = { shieldErrors: false }
  root = fs.realpathSync.native(fs.mkdtempSync(path.join(import.meta.dirname, '../../.vite-')))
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
  // Else the next server of this repository imports this build, which is gone by then
  const vitePluginServerEntry = { disableAutoImport: true }
  write(
    'vite.config.ts',
    `import { telefunc } from ${JSON.stringify(plugin)}
export default { plugins: ${plugins}, ...${JSON.stringify({ ...settings, vitePluginServerEntry })} }`,
  )
  await promisify(execFile)(process.execPath, [viteCli, 'build'], { cwd: root, timeout: 50_000 })
  await checkArguments(await readBuild(), 'id', 'key')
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
  expect(await readBuild()).toBeTypeOf('function')
})

describe('reads all files again', { timeout: 60_000 }, () => {
  it('for the next build in the same process', async () => {
    const run = async () => {
      await build({ ...settings, root, configFile: false, plugins: pluginTransformTelefuncFiles() })
      return readBuild()
    }
    await checkArguments(await run(), 'id', 'key')
    write('id.ts', 'export type Id = number')
    write('node_modules/client/key.d.ts', 'export type Key = boolean')
    await checkArguments(await run(), 1, true)
    write('id.ts', 'export type Id = Missing')
    await expect(run()).rejects.toThrow("Cannot find name 'Missing'")
    write('id.ts', 'export type Id = bigint')
    await checkArguments(await run(), BigInt(1), true)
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
    const read = async () => (await server.ssrLoadModule('/app.telefunc.ts')).onSave
    await checkArguments(await read(), 'id', 'key')
    write('node_modules/client/key.d.ts', 'export type Key = boolean')
    await server.restart()
    await checkArguments(await read(), 'id', true)
  })
})

function write(file: string, content: string): void {
  fs.mkdirSync(path.dirname(path.join(root, file)), { recursive: true })
  fs.writeFileSync(path.join(root, file), content)
}

async function readBuild(): Promise<Function> {
  const file = pathToFileURL(path.join(root, 'dist/app.js'))
  file.search = randomUUID()
  return (await import(file.href)).onSave
}

async function checkArguments(telefunction: Function, id: unknown, key: unknown) {
  const telefuncId = { telefunctionName: 'onSave' }
  const check = (...args: unknown[]) => checkCall({ telefunction, args, telefuncId, shields: new Map() })
  expect(await check(id, key)).toMatchObject({ args: [id, key] })
  await expect(check(null, key)).rejects.toThrow(ShieldRefusal)
  await expect(check(id, null)).rejects.toThrow(ShieldRefusal)
}
