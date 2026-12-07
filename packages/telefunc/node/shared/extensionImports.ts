export { getExtensions }
export { addExtensionImports }
export { getMissingExtensionImports }
export type { Extensions }

import { readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { createRequire } from 'node:module'
import { init, parse } from 'es-module-lexer'
import { getMagicString } from './getMagicString.js'
import { toPosixPath } from '../../utils/path.js'

type PackageJson = {
  dependencies?: Record<string, string>
  devDependencies?: Record<string, string>
  /** Each entry is the full bare import specifier, e.g. `"@telefunc/rxjs/server"`. */
  telefunc?: { server?: string; client?: string }
}

type Extensions = {
  /** The import specifiers of the extensions' client and server sides, e.g. `"@telefunc/rxjs/client"`. */
  client: string[]
  server: string[]
  /** The extensions' package directories. */
  packageDirs: string[]
}

// The hashbang, comments and directives (e.g. 'use client') that must stay at the top of the module
const PROLOGUE_RE = /^(?:#!.*)?(?:\s|\/\/.*|\/\*[\s\S]*?\*\/|(['"])use [^'"\n]*\1;?)*/

/** Return the `@telefunc/*` extensions declared in the project's package.json. */
function getExtensions(root: string): Extensions {
  const extensions: Extensions = { client: [], server: [], packageDirs: [] }
  for (const { telefunc, packageDir } of iterateExtensions(root)) {
    if (telefunc.client !== undefined) extensions.client.push(telefunc.client)
    if (telefunc.server !== undefined) extensions.server.push(telefunc.server)
    extensions.packageDirs.push(packageDir)
  }
  return extensions
}

/**
 * Prepend the extension imports that the module's imports of Telefunc call for, see `getMissingExtensionImports()`.
 * They are added to the first line of code, so that the module's lines don't move.
 */
async function addExtensionImports(code: string, id: string, extensions: Extensions, isServerCompile: boolean) {
  if ((extensions.client.length === 0 && extensions.server.length === 0) || !code.includes('telefunc')) {
    return undefined
  }
  await init
  const imported = parse(code)[0].map((i) => i.n)
  const missing = getMissingExtensionImports(id, imported, extensions, isServerCompile)
  if (missing.length === 0) return undefined
  const { magicString, getMagicStringResult } = getMagicString(code, id)
  const prologue = code.match(PROLOGUE_RE)![0]
  magicString.appendLeft(prologue.length, missing.map((specifier) => `import '${specifier}';`).join(''))
  return getMagicStringResult()
}

/**
 * A module importing `telefunc/client` gets the extensions' client side, also on the server (`createClient()` runs during SSR).
 * A module importing Telefunc's server runtime (`telefunc`, `telefunc/node`, ...) gets their server side.
 */
function getMissingExtensionImports(
  id: string,
  imported: (string | undefined)[],
  extensions: Extensions,
  isServerCompile: boolean,
): string[] {
  // The extensions' own modules import Telefunc too, and importing the extensions there would be circular
  if (extensions.packageDirs.some((packageDir) => id.startsWith(`${packageDir}/`))) return []
  const missing: string[] = []
  if (imported.includes('telefunc/client')) missing.push(...extensions.client)
  if (isServerCompile && imported.some(isServerRuntime)) missing.push(...extensions.server)
  return missing.filter((specifier) => !imported.includes(specifier))
}

function isServerRuntime(specifier: string | undefined): boolean {
  if (specifier === undefined || specifier === 'telefunc/client') return false
  return specifier === 'telefunc' || specifier.startsWith('telefunc/')
}

/**
 * Yield each `@telefunc/*` extension package declared in the project's package.json
 * along with its `"telefunc"` manifest field.
 *
 * Works in monorepos because it uses Node's module resolution (createRequire)
 * rather than scanning node_modules directories.
 */
function* iterateExtensions(
  root: string,
): Generator<{ telefunc: NonNullable<PackageJson['telefunc']>; packageDir: string }> {
  const pkgJsonPath = join(root, 'package.json')
  const pkgJson = readJson<PackageJson>(pkgJsonPath)
  if (!pkgJson) return

  const require = createRequire(pkgJsonPath)

  for (const name of Object.keys({ ...pkgJson.dependencies, ...pkgJson.devDependencies })) {
    if (!name.startsWith('@telefunc/')) continue

    const extPkgJsonPath = tryResolve(require, `${name}/package.json`)
    if (!extPkgJsonPath) continue

    const telefunc = readJson<PackageJson>(extPkgJsonPath)?.telefunc
    if (!telefunc) continue

    yield { telefunc, packageDir: toPosixPath(dirname(extPkgJsonPath)) }
  }
}

function tryResolve(require: ReturnType<typeof createRequire>, request: string): string | null {
  try {
    return require.resolve(request)
  } catch {
    return null
  }
}

function readJson<T>(path: string): T | null {
  try {
    return JSON.parse(readFileSync(path, 'utf-8')) as T
  } catch {
    return null
  }
}
