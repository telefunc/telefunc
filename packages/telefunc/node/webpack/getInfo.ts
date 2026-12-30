export { getInfo }

import { assert } from '../../utils/assert.js'
import { getOrCreate } from '../../utils/getOrCreate.js'
import { toPosixPath } from '../../utils/path.js'
import { getExtensions, type Extensions } from '../shared/extensionImports.js'
import { TELEFUNC_FILE_RE } from '../shared/fileSelectors.js'
import type { Loader } from './types.js'

const extensionsByRoot = new Map<string, Extensions>()

function getInfo(loader: Loader) {
  const { isServerSide, shield } = loader.getOptions?.() ?? {}
  if ('_compiler' in loader) {
    const { name, context } = loader._compiler
    assert(typeof context === 'string')
    assert(typeof loader.resource === 'string')
    // Child compilers have their own names. Never send server code to an unknown target.
    if (TELEFUNC_FILE_RE.test(loader.resource)) assert(name === 'client' || name === 'server')
    const root = toPosixPath(context)
    const extensions = getOrCreate(extensionsByRoot, root, () => getExtensions(root))
    return { root, isServerSide: name === 'server', shield, extensions }
  }

  assert(typeof isServerSide === 'boolean')
  const root = toPosixPath(loader.rootContext)
  return { root, isServerSide, shield, extensions: getExtensions(root) }
}
