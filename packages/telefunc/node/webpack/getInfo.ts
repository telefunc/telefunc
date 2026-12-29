export { getInfo }

import { assert } from '../../utils/assert.js'
import { getOrCreate } from '../../utils/getOrCreate.js'
import { toPosixPath } from '../../utils/path.js'
import { getExtensions, type Extensions } from '../shared/extensionImports.js'
import type { Loader } from './types.js'

const extensionsByRoot = new Map<string, Extensions>()

function getInfo(loader: Loader) {
  if ('_compiler' in loader) {
    const { name, context } = loader._compiler
    assert(typeof context === 'string')
    assert(typeof loader.resource === 'string')
    // Child compilers have their own names. Never send server code to an unknown target.
    if (loader.resource.includes('.telefunc.')) assert(name === 'client' || name === 'server')
    const root = toPosixPath(context)
    const extensions = getOrCreate(extensionsByRoot, root, () => getExtensions(root))
    return { root, isServerSide: name === 'server', extensions }
  }

  // Turbopack runs its loaders in other processes than `next.config.ts`
  const { isServerSide, shield } = loader.getOptions()
  assert(typeof isServerSide === 'boolean')
  const root = toPosixPath(loader.rootContext)
  return { root, isServerSide, shield, extensions: getExtensions(root) }
}
