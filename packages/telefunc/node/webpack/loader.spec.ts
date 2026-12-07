import webpackLoader from './loader.js'
import type { Loader } from './types.js'
import { expect, describe, it } from 'vitest'

describe('webpack loader', () => {
  const runLoader = async (name: string | undefined, resource: string, input: string) => {
    let result: { err: Error | null; code?: string } | undefined
    const loader = {
      _compiler: { name, context: '/app' },
      resource,
      mode: 'development',
      async: () => {},
      callback: (err: Error | null, code?: string) => {
        result = { err, code }
      },
    } as unknown as Loader
    await webpackLoader.call(loader, input)
    return result
  }

  it('rejects an unnamed compiler for .telefunc files', async () => {
    await expect(runLoader(undefined, '/app/a.telefunc.ts', 'export async function hi() {}')).rejects.toThrow()
    await expect(runLoader('', '/app/a.telefunc.ts', 'export async function hi() {}')).rejects.toThrow()
  })

  it('accepts app modules of child compilers (e.g. Workbox InjectManifest)', async () => {
    const result = await runLoader('InjectManifest', '/app/sw.js', "import { createClient } from 'telefunc/client'")
    expect(result?.err).toBe(null)
  })
})
