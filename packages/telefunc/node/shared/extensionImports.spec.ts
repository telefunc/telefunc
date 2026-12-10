import { addExtensionImports } from './extensionImports.js'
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
  it('keeps the hashbang, comments and directives first', async () => {
    expect(await add("#!/usr/bin/env node\n'use strict';\nimport 'telefunc/client'")).toBe(
      "#!/usr/bin/env node\n'use strict';\nimport '@telefunc/a/client';import '@telefunc/b/client';import 'telefunc/client'",
    )
    expect(await add('/* banner */\n"use client"\nimport "telefunc/client"')).toBe(
      '/* banner */\n"use client"\nimport \'@telefunc/a/client\';import \'@telefunc/b/client\';import "telefunc/client"',
    )
  })

  it('adds the server side to server modules only', async () => {
    expect(await add("import { Telefunc } from 'telefunc/node'", true)).toBe(
      "import '@telefunc/a/server';import { Telefunc } from 'telefunc/node'",
    )
    expect(await add("import { useGenerator } from 'telefunc/react'")).toBe(undefined)
  })

  it("leaves the extensions' own modules alone", async () => {
    expect(await add("import { config } from 'telefunc/client'", true, '/repo/packages/b/dist/shared.js')).toBe(
      undefined,
    )
    expect(await add("import { config } from 'telefunc/client'", true, '/repo/packages/bb/dist/shared.js')).toBe(
      "import '@telefunc/a/client';import '@telefunc/b/client';import { config } from 'telefunc/client'",
    )
  })
})
