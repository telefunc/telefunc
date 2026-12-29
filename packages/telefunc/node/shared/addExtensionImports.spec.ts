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

  it('adds none for an import of types', () => {
    for (const code of [
      "import type { Config } from 'telefunc/client'",
      "import { type Config } from 'telefunc/client'",
      "export { type Config } from 'telefunc/client'",
    ]) {
      expect(add(code, false, '/root/pages/index.tsx')).toBe(undefined)
    }
  })

  it('adds them for `export … from` and `import()`', () => {
    expect(add("export { config } from 'telefunc/client'")).toContain('@telefunc/a/client')
    expect(add("const client = await import('telefunc/client')")).toContain('@telefunc/a/client')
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
