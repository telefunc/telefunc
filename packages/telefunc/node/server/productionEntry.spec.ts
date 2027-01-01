import { WIRE_VERSION } from '../../wire-protocol/constants.js'
import { expect, it, onTestFinished, vi } from 'vitest'
import { serve } from './telefunc.js'
import { registerTelefunction } from './runTelefunc/loadTelefuncFilesUsingRegistration.js'
import { setTelefuncLoaders } from './runTelefunc/loadTelefuncFilesUsingVite/loadBuildEntry.js'

// The build the server finds: none it may read (Deno without `--allow-read`), another framework's entry, or a stale Telefunc build.
type Build = 'unreadable' | 'foreign' | 'stale'
const entry = vi.hoisted(() => ({ build: 'unreadable' as Build }))
vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({
  importServerProductionEntry: async () => {
    if (entry.build === 'unreadable') throw Object.assign(new Error('Requires read access'), { name: 'NotCapable' })
    if (entry.build === 'foreign') return true
    const telefuncFilesGlob = { '/hello.telefunc.ts': async () => ({ hello: async () => 'built' }) }
    const manifest = { version: '0.0.0' }
    setTelefuncLoaders({ loadTelefuncFiles: async () => ({ telefuncFilesGlob }), loadManifest: () => manifest })
    return true
  },
}))

it('runs a registered telefunction when it may not read the build or another framework owns it', async () => {
  const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
  onTestFinished(() => consoleError.mockRestore())
  registerTelefunction(async () => 'registered', 'hello', '/hello.telefunc.ts')
  for (const build of ['unreadable', 'foreign'] as const) {
    useBuild(build)
    expect((await callHello()).statusCode).toBe(200)
  }
  expect(consoleError).not.toHaveBeenCalled()
})

it('fails a call when another version of Telefunc made the build', async () => {
  const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
  onTestFinished(() => consoleError.mockRestore())
  useBuild('stale')
  expect((await callHello()).statusCode).toBe(500)
})

function useBuild(build: Build): void {
  entry.build = build
  delete (globalThis as any)._telefunc['loadTelefuncFilesUsingVite.ts']?.productionEntry
}

function callHello() {
  return serve({
    url: `/_telefunc?wire=${WIRE_VERSION}`,
    method: 'POST',
    headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
    body: JSON.stringify({ file: '/hello.telefunc.ts', name: 'hello', args: [] }),
  })
}
