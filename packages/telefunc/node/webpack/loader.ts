import { toPosixPath } from '../../utils/path.js'
import { transformTelefuncFileClientSide } from '../shared/transformer/transformTelefuncFileClientSide.js'
import { transformTelefuncFileServerSide } from '../shared/transformer/transformTelefuncFileServerSide.js'
import { addExtensionImports, getExtensions, type Extensions } from '../shared/extensionImports.js'
import type { Loader } from './types.js'
import { getInfo } from './getInfo.js'

// Computed once, lazily on first use, then reused.
let extensions: Extensions | undefined

export default async function (this: Loader, input: string): Promise<void> {
  this.async()
  const { id, root, isClientSide, isDev } = getInfo(this)
  const posixId = toPosixPath(id)
  const posixRoot = toPosixPath(root)
  extensions ??= getExtensions(posixRoot)

  const res = isClientSide
    ? await transformTelefuncFileClientSide(input, posixId, posixRoot)
    : await transformTelefuncFileServerSide(input, posixId, posixRoot, isDev, extensions.server)
  if (!res) return
  const withExtensions = await addExtensionImports(res.code, posixId, extensions, !isClientSide)
  // The extension imports only shift the lines of the .telefunc file's source map
  this.callback(null, withExtensions?.code ?? res.code, res.map)
}
