import { addExtensionImports, getMissingExtensionImports } from './extensionImports.js'
import { getInfo } from '../webpack/getInfo.js'
import type { Loader } from '../webpack/types.js'
import { expect, describe, it } from 'vitest'

const id = '/root/pages/index.js'
const extensions = {
  client: ['@telefunc/a/client', '@telefunc/b/client'],
  server: ['@telefunc/a/server'],
  packageDirs: ['/root/node_modules/@telefunc/a', '/repo/packages/b'],
}

async function add(code: string, isServerCompile = false, moduleId = id) {
  return (await addExtensionImports(code, moduleId, extensions, isServerCompile))?.code
}

describe('addExtensionImports()', () => {
  it('telefunc/client gets the client side, in client and server compiles', async () => {
    const code = "import { createClient } from 'telefunc/client'"
    const expected =
      "import '@telefunc/a/client';import '@telefunc/b/client';import { createClient } from 'telefunc/client'"
    expect(await add(code)).toBe(expected)
    expect(await add(code, true)).toBe(expected)
  })

  it('a server runtime entry gets the server side, only in server compiles', async () => {
    expect(await add("import { Telefunc } from 'telefunc/node'", true)).toBe(
      "import '@telefunc/a/server';import { Telefunc } from 'telefunc/node'",
    )
    expect(await add('import { __decorateTelefunction } from "telefunc";', true)).toBe(
      'import \'@telefunc/a/server\';import { __decorateTelefunction } from "telefunc";',
    )
    expect(await add("import { Telefunc } from 'telefunc/node'")).toBe(undefined)
  })

  it('dynamic imports and re-exports count', async () => {
    expect(await add("const { createClient } = await import('telefunc/client')")).toBe(
      "import '@telefunc/a/client';import '@telefunc/b/client';const { createClient } = await import('telefunc/client')",
    )
    expect(await add("export * from 'telefunc/client'")).toBe(
      "import '@telefunc/a/client';import '@telefunc/b/client';export * from 'telefunc/client'",
    )
  })

  it('skips extensions the module already imports', async () => {
    expect(await add("import '@telefunc/b/client'\nimport 'telefunc/client'")).toBe(
      "import '@telefunc/a/client';import '@telefunc/b/client'\nimport 'telefunc/client'",
    )
    expect(await add("import '@telefunc/a/client'\nimport '@telefunc/b/client'\nimport 'telefunc/client'")).toBe(
      undefined,
    )
  })

  it('keeps the hashbang, comments and directives first', async () => {
    expect(await add("#!/usr/bin/env node\n'use strict';\nimport 'telefunc/client'")).toBe(
      "#!/usr/bin/env node\n'use strict';\nimport '@telefunc/a/client';import '@telefunc/b/client';import 'telefunc/client'",
    )
    expect(await add('/* banner */\n"use client"\nimport "telefunc/client"')).toBe(
      '/* banner */\n"use client"\nimport \'@telefunc/a/client\';import \'@telefunc/b/client\';import "telefunc/client"',
    )
  })

  it('does nothing without an import of Telefunc or without extensions', async () => {
    expect(await add("import { foo } from 'telefunc-foo'\nconst s = 'telefunc/client'")).toBe(undefined)
    const none = { client: [], server: [], packageDirs: [] }
    expect(await addExtensionImports("import 'telefunc/client'", id, none, false)).toBe(undefined)
  })

  it("leaves the extensions' own modules alone", async () => {
    expect(await add("import { config } from 'telefunc/client'", true, '/repo/packages/b/dist/shared.js')).toBe(
      undefined,
    )
    expect(await add("import { config } from 'telefunc/client'", true, '/repo/packages/bb/dist/shared.js')).toBe(
      "import '@telefunc/a/client';import '@telefunc/b/client';import { config } from 'telefunc/client'",
    )
  })

  it('getMissingExtensionImports() returns only missing specifiers', () => {
    expect(getMissingExtensionImports(id, ['telefunc/client', '@telefunc/a/client'], extensions, false)).toEqual([
      '@telefunc/b/client',
    ])
  })
})

describe('webpack getInfo()', () => {
  const loaderFor = (name: string | undefined) =>
    ({
      _compiler: { name, context: '/app' },
      resource: '/app/a.telefunc.ts',
      mode: 'development',
      async: () => {},
      callback: () => {},
    }) as unknown as Loader

  it('accepts client, server, and edge-server compilers and rejects unnamed ones', () => {
    expect(getInfo(loaderFor('client')).isClientSide).toBe(true)
    expect(getInfo(loaderFor('server')).isClientSide).toBe(false)
    expect(getInfo(loaderFor('edge-server')).isClientSide).toBe(false)
    expect(() => getInfo(loaderFor(undefined))).toThrow()
    expect(() => getInfo(loaderFor(''))).toThrow()
  })
})
