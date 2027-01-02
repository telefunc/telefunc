export { getExtensions }
export { getExtensionImports }
export type { Extensions }

import { readFileSync } from 'node:fs'
import { dirname } from 'node:path'
import { createRequire } from 'node:module'
import { toPosixPath } from '../../utils/path.js'
import { findNearestFile } from './findNearestFile.js'

type PackageJson = {
  dependencies?: Record<string, string>
  devDependencies?: Record<string, string>
  /** Each entry is the full bare import specifier, e.g. `"@telefunc/rxjs/server"`. */
  telefunc?: { server?: string; client?: string }
}

type Extensions = {
  /** The extensions' package names, e.g. `"@telefunc/rxjs"`. */
  names: string[]
  /** The import specifiers of the extensions' client and server sides, e.g. `"@telefunc/rxjs/client"`. */
  client: string[]
  server: string[]
  /** The extensions' package directories. */
  packageDirs: string[]
}

/**
 * Return the `@telefunc/*` extensions declared in the project's package.json.
 *
 * Works in monorepos because it uses Node's module resolution (createRequire)
 * rather than scanning node_modules directories.
 */
function getExtensions(root: string): Extensions {
  const extensions: Extensions = { names: [], client: [], server: [], packageDirs: [] }
  const pkgJsonPath = findNearestFile(root, 'package.json')
  if (pkgJsonPath === undefined) return extensions
  const pkgJson = readJson<PackageJson>(pkgJsonPath)
  if (!pkgJson) return extensions

  const require = createRequire(pkgJsonPath)

  for (const name of Object.keys({ ...pkgJson.dependencies, ...pkgJson.devDependencies })) {
    if (!name.startsWith('@telefunc/')) continue

    const extPkgJsonPath = tryResolve(require, `${name}/package.json`)
    if (!extPkgJsonPath) continue

    const telefunc = readJson<PackageJson>(extPkgJsonPath)?.telefunc
    if (!telefunc) continue

    extensions.names.push(name)
    if (telefunc.client !== undefined) extensions.client.push(telefunc.client)
    if (telefunc.server !== undefined) extensions.server.push(telefunc.server)
    extensions.packageDirs.push(toPosixPath(dirname(extPkgJsonPath)))
  }
  return extensions
}

/**
 * A module importing `telefunc/client` gets the extensions' client side, also on the server (`createClient()` runs during SSR).
 * In a server compile, a module importing Telefunc's server runtime (`telefunc`, `telefunc/node`, ...) gets their server side.
 * A module that imports an extension itself gets it again: TypeScript removes an import of which only types are used.
 */
function getExtensionImports(
  id: string,
  imported: (string | undefined)[],
  extensions: Extensions,
  isServerCompile: boolean,
): string[] {
  // The extensions' own modules import Telefunc too, and importing the extensions there would be circular
  if (extensions.packageDirs.some((packageDir) => id.startsWith(`${packageDir}/`))) return []
  const imports: string[] = []
  if (imported.includes('telefunc/client')) imports.push(...extensions.client)
  if (isServerCompile && imported.some(isServerRuntime)) imports.push(...extensions.server)
  return imports
}

function isServerRuntime(specifier: string | undefined): boolean {
  if (specifier === undefined || specifier === 'telefunc/client') return false
  return specifier === 'telefunc' || specifier.startsWith('telefunc/')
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
