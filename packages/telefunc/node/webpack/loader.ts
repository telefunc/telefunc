import { assert } from '../../utils/assert.js'
import { getOrCreate } from '../../utils/getOrCreate.js'
import { toPosixPath } from '../../utils/path.js'
import { getExtensions, type Extensions } from '../shared/extensionImports.js'
import { transformModule, type SourceMap } from '../shared/transformer/transformModule.js'
import type { WebpackLoader } from './types.js'
import { getInfo } from './getInfo.js'

// Computed once per root, lazily on first use, then reused.
const extensionsByRoot = new Map<string, Extensions>()

export default function (this: WebpackLoader, input: string, inputMap?: SourceMap): void {
  const { id, root, isClientSide, isServerSide, isDev } = getInfo(this)
  // Refuse an unknown compiler name rather than risk emitting server code into a browser bundle
  if (id.includes('.telefunc.')) assert(isClientSide || isServerSide)
  const extensions = getOrCreate(extensionsByRoot, root, () => getExtensions(toPosixPath(root)))
  const { addDependency } = this
  const { code, map } = transformModule(input, inputMap, { id, root, isServerSide, isDev, extensions, addDependency })
  this.callback(null, code, map)
}
