export { transformModule }
export type { SourceMap }

import path from 'node:path'
import { assert } from '../../../utils/assert.js'
import { toPosixPath } from '../../../utils/path.js'
import { addExtensionImports } from '../addExtensionImports.js'
import type { Extensions } from '../extensionImports.js'
import { transformTelefuncFileClientSide } from './transformTelefuncFileClientSide.js'
import { transformTelefuncFileServerSide } from './transformTelefuncFileServerSide.js'

type ModuleInfo = {
  id: string
  root: string
  isServerSide: boolean
  isDev: boolean
  extensions: Extensions
  /** The bundler keeps the result between builds, until one of the files it came from changes. */
  addDependency: (file: string) => void
}

// Subset of:
// ```ts
// declare interface SourceMap {
// 	version: number;
// 	sources: string[];
// 	mappings: string;
// 	file?: string;
// 	sourceRoot?: string;
// 	sourcesContent?: string[];
// 	names?: string[];
// 	debugId?: string;
// }
// ```
// https://github.com/webpack/webpack/blob/79c5575cfc85f5edd76a5b07c52311d87d1d77a5/types.d.ts#L14365-L14374
type SourceMap = {
  mappings: string
}

type Transformed = { code: string; map?: SourceMap }

/** What webpack and Turbopack do to a module of the app. */
async function transformModule(code: string, map: SourceMap | undefined, module: ModuleInfo): Promise<Transformed> {
  const id = toPosixPath(module.id)
  const root = toPosixPath(module.root)
  const { isServerSide, isDev, extensions, addDependency } = module
  // The extensions are the app's `@telefunc/*` dependencies
  addDependency(path.join(module.root, 'package.json'))

  let res: Transformed | undefined = { code, map }
  if (id.includes('.telefunc.')) {
    const addDependencies = (files: string[]) => files.forEach((file) => addDependency(path.normalize(file)))
    if (isServerSide) res = await transformTelefuncFileServerSide(code, id, root, isDev, addDependencies)
    // Rollup's empty map breaks webpack's source maps, and Turbopack's of the module that imports this one
    else res = { code: transformTelefuncFileClientSide(code, id, root).code }
    assert(res)
  }
  // The extension imports go after the code, so the source map stays valid
  const withExtensions = addExtensionImports(res.code, id, extensions, isServerSide)
  return { code: withExtensions?.code ?? res.code, map: res.map }
}
