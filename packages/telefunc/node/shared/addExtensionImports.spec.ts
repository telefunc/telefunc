import { addExtensionImports } from './addExtensionImports.js'
import { expect, describe, it } from 'vitest'

const id = '/root/pages/index.js'
const extensions = {
  client: ['@telefunc/a/client', '@telefunc/b/client'],
  server: ['@telefunc/a/server'],
  packageDirs: ['/root/node_modules/@telefunc/a', '/repo/packages/b'],
}

function add(code: string, isServerCompile = false, moduleId = id) {
  return addExtensionImports(code, moduleId, extensions, isServerCompile)?.code
}

describe('addExtensionImports()', () => {
  it('adds them after the code', () => {
    expect(add('"use client"\nimport "./setup"\nimport "telefunc/client" // last')).toBe(
      '"use client"\nimport "./setup"\nimport "telefunc/client" // last\nimport \'@telefunc/a/client\';\nimport \'@telefunc/b/client\';',
    )
  })

  it('adds none for an import that TypeScript removes', () => {
    const tsx = '/root/pages/index.tsx'
    expect(add("import { type Config } from 'telefunc/client'", false, tsx)).toBe(undefined)
    expect(add("import { Config } from 'telefunc/client'\nexport const config: Config = {}", false, tsx)).toBe(
      undefined,
    )
    for (const moduleId of [tsx, '/root/pages/index.cts']) {
      expect(add("import { config } from 'telefunc/client'\nconfig.headers = {}", false, moduleId)).toContain(
        '@telefunc/a/client',
      )
    }
  })

  it('adds the server side to server modules only', () => {
    expect(add("import { Telefunc } from 'telefunc/node'", true)).toBe(
      "import { Telefunc } from 'telefunc/node'\nimport '@telefunc/a/server';",
    )
    expect(add("import { useGenerator } from 'telefunc/react'")).toBe(undefined)
  })

  it("leaves the extensions' own modules alone", () => {
    expect(add("import { config } from 'telefunc/client'", true, '/repo/packages/b/dist/shared.js')).toBe(undefined)
    expect(add("import { config } from 'telefunc/client'", true, '/repo/packages/bb/dist/shared.js')).toBe(
      "import { config } from 'telefunc/client'\nimport '@telefunc/a/client';\nimport '@telefunc/b/client';",
    )
  })
})
