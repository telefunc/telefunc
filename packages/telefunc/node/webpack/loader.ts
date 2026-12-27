import { assert } from '../../utils/assert.js'
import { getOrCreate } from '../../utils/getOrCreate.js'
import { toPosixPath } from '../../utils/path.js'
import { getExtensions, type Extensions } from '../shared/extensionImports.js'
import { runLoader } from './runLoader.js'
import { transformModule } from './transformModule.js'
import type { Loader, SourceMap } from './types.js'
import { getInfo } from './getInfo.js'

// Computed once per root, lazily on first use, then reused.
const extensionsByRoot = new Map<string, Extensions>()

export default function (this: Loader, input: string, inputMap?: SourceMap): void {
  void runLoader(this, () => load(this, input, inputMap))
}

async function load(loader: Loader, input: string, inputMap: SourceMap | undefined) {
  const { id, root, isClientSide, isServerSide, isDev } = getInfo(loader)
  // Refuse an unknown compiler name rather than risk emitting server code into a browser bundle
  if (id.includes('.telefunc.')) assert(isClientSide || isServerSide)
  const extensions = getOrCreate(extensionsByRoot, root, () => getExtensions(toPosixPath(root)))
  const { addDependency } = loader
  return transformModule(input, inputMap, { id, root, isServerSide, isDev, extensions, addDependency })
}
