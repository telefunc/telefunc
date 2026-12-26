export { transformModule }

import { assert } from '../../utils/assert.js'
import { toPosixPath } from '../../utils/path.js'
import { transformTelefuncFileClientSide } from '../shared/transformer/transformTelefuncFileClientSide.js'
import { transformTelefuncFileServerSide } from '../shared/transformer/transformTelefuncFileServerSide.js'
import { addExtensionImports, type Extensions } from '../shared/extensionImports.js'
import type { SourceMap } from './types.js'

type ModuleInfo = {
  id: string
  root: string
  isServerSide: boolean
  isDev: boolean
  extensions: Extensions
}

/** What webpack and Turbopack do to a module of the app. */
async function transformModule(code: string, map: SourceMap | undefined, module: ModuleInfo) {
  const id = toPosixPath(module.id)
  const root = toPosixPath(module.root)
  const { isServerSide, isDev, extensions } = module

  let res: { code: string; map?: SourceMap } | undefined = { code, map }
  if (id.includes('.telefunc.')) {
    if (isServerSide) res = await transformTelefuncFileServerSide(code, id, root, isDev)
    else res = await transformTelefuncFileClientSide(code, id, root)
    assert(res)
  }
  // The extension imports go on the first line of code, so the source map's lines stay valid
  const withExtensions = await addExtensionImports(res.code, id, extensions, isServerSide)
  return { code: withExtensions?.code ?? res.code, map: res.map }
}
