export { transformModule }
export type { SourceMap }

import { assert } from '../../../utils/assert.js'
import { isTelefuncFilePath } from '../../../utils/isTelefuncFilePath.js'
import { addExtensionImports } from '../addExtensionImports.js'
import type { Extensions } from '../extensionImports.js'
import { transformTelefuncFileClientSide } from './transformTelefuncFileClientSide.js'
import { transformTelefuncFileServerSide, type ServerOptions } from './transformTelefuncFileServerSide.js'

type ModuleInfo = ServerOptions & {
  id: string
  isServerSide: boolean
  extensions: Extensions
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
  const { id, root, isServerSide, extensions } = module
  let res: Transformed | undefined = { code, map }
  if (isTelefuncFilePath(id)) {
    if (isServerSide) {
      res = await transformTelefuncFileServerSide(code, id, module)
      assert(res)
    } else {
      // Rollup's empty map breaks webpack's source maps, and Turbopack's of the module that imports this one
      res = { code: transformTelefuncFileClientSide(code, id, root).code }
    }
  }
  // The extension imports go after the code, so the source map stays valid
  const withExtensions = addExtensionImports(res.code, id, extensions, isServerSide)
  return { code: withExtensions?.code ?? res.code, map: res.map }
}
