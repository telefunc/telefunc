import { toPosixPath } from '../../utils/path.js'
import { transformTelefuncFileClientSide } from '../shared/transformer/transformTelefuncFileClientSide.js'
import { transformTelefuncFileServerSide } from '../shared/transformer/transformTelefuncFileServerSide.js'
import { addExtensionImports, getExtensions, type Extensions } from '../shared/extensionImports.js'
import type { Loader, SourceMap } from './types.js'
import { getInfo } from './getInfo.js'

// Computed once, lazily on first use, then reused.
let extensions: Extensions | undefined

export default async function (this: Loader, input: string, inputMap?: SourceMap): Promise<void> {
  this.async()
  const { id, root, isClientSide, isDev } = getInfo(this)
  const posixId = toPosixPath(id)
  const posixRoot = toPosixPath(root)
  extensions ??= getExtensions(posixRoot)

  let res: { code: string; map?: SourceMap } = { code: input, map: inputMap }
  if (posixId.includes('.telefunc.')) {
    const transformed = isClientSide
      ? await transformTelefuncFileClientSide(input, posixId, posixRoot)
      : await transformTelefuncFileServerSide(input, posixId, posixRoot, isDev, extensions.server)
    if (!transformed) return
    res = transformed
  }
  // The extension imports don't shift lines, so the source map stays valid
  const withExtensions = await addExtensionImports(res.code, posixId, extensions, !isClientSide)
  this.callback(null, withExtensions?.code ?? res.code, res.map)
}
