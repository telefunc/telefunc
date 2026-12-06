import { describe, expect, it, vi } from 'vitest'
import { stringify } from '@brillout/json-serializer/stringify'
import { serve } from './telefunc.js'
import { registerTelefunction } from './runTelefunc/registryCatalog.js'
import { setTelefuncLoaders } from './runTelefunc/viteCatalog/loadBuildEntry.js'

// A build made with another Telefunc version
vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({
  importServerProductionEntry: async () =>
    setTelefuncLoaders({
      loadTelefuncFiles: async () => ({ telefuncFilesGlob: {} }),
      loadManifest: () => ({ version: '0.0.0', config: {} }),
    }),
}))

const call = (file: string, telefunctions?: Record<string, () => Promise<unknown>>) =>
  serve({
    url: '/_telefunc',
    method: 'POST',
    headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
    body: stringify({ file, name: 'hello', args: [] }),
    telefunctions,
  })

describe('a production entry that fails to load', () => {
  it('fails every call of a `.telefunc.js` file, also of one the server imported', async () => {
    registerTelefunction(async () => 'registered', 'hello', '/hello.telefunc.ts')
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    expect((await call('/hello.telefunc.ts')).statusCode).toBe(500)
    expect((await call('/hello.telefunc.ts')).statusCode).toBe(500)
    expect(String(consoleError.mock.calls[0]![0])).toContain('Re-build your app')
    expect((await call('', { hello: async () => 'passed' })).statusCode).toBe(200)
    consoleError.mockRestore()
  })
})
