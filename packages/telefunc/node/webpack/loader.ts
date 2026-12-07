import { toPosixPath } from '../../utils/path.js'
import { assert } from '../../utils/assert.js'
import { transformTelefuncFileClientSide } from '../shared/transformer/transformTelefuncFileClientSide.js'
import { transformTelefuncFileServerSide } from '../shared/transformer/transformTelefuncFileServerSide.js'
import { addExtensionImports, getExtensions, type Extensions } from '../shared/extensionImports.js'
import type { Loader, SourceMap } from './types.js'
import { getInfo } from './getInfo.js'

// Computed once, lazily on first use, then reused.
let extensions: Extensions | undefined

export default async function (this: Loader, input: string, inputMap?: SourceMap): Promise<void> {
  this.async()
  if (typeof this.resource === 'string' && !this.resource.includes('.telefunc.') && !input.includes('telefunc')) {
    this.callback(null, input, inputMap)
    return
  }
  const { id, root, isClientSide, isServerSide, isDev } = getInfo(this)
  const posixId = toPosixPath(id)
  const isTelefuncFile = posixId.includes('.telefunc.')
  const posixRoot = toPosixPath(root)
  extensions ??= getExtensions(posixRoot)

  let res: { code: string; map?: SourceMap } = { code: input, map: inputMap }
  if (isTelefuncFile) {
    // Refuse an unknown compiler name rather than risk emitting server code into a browser bundle
    assert(isClientSide || isServerSide)
    const transformed = isClientSide
      ? await transformTelefuncFileClientSide(input, posixId, posixRoot)
      : await transformTelefuncFileServerSide(input, posixId, posixRoot, isDev, extensions.server)
    if (!transformed) return
    res = transformed
  }
  // The extension imports don't shift lines, so the source map stays valid
  const withExtensions = await addExtensionImports(res.code, posixId, extensions, isServerSide)
  this.callback(null, withExtensions?.code ?? res.code, res.map)
}
