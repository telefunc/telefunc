import { assert } from '../../utils/assert.js'
import { toPosixPath } from '../../utils/path.js'
import { getExtensions, type Extensions } from '../shared/extensionImports.js'
import { transformModule } from './transformModule.js'
import type { Loader, SourceMap } from './types.js'
import { getInfo } from './getInfo.js'

// Computed once per root, lazily on first use, then reused.
const extensionsByRoot = new Map<string, Extensions>()

export default async function (this: Loader, input: string, inputMap?: SourceMap): Promise<void> {
  this.async()
  const { id, root, isClientSide, isServerSide, isDev } = getInfo(this)
  // Refuse an unknown compiler name rather than risk emitting server code into a browser bundle
  if (id.includes('.telefunc.')) assert(isClientSide || isServerSide)
  const extensions = extensionsByRoot.get(root) ?? getExtensions(toPosixPath(root))
  extensionsByRoot.set(root, extensions)
  const { code, map } = await transformModule(input, inputMap, { id, root, isServerSide, isDev, extensions })
  this.callback(null, code, map)
}
