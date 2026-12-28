import { assert } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { isObject } from '../../utils/isObject.js'
import { toPosixPath } from '../../utils/path.js'
import { config } from '../server/serverConfig.js'
import { getExtensions } from '../shared/extensionImports.js'
import { logShieldFailures } from '../shared/transformer/generateShield/generateShield.js'
import { runLoader } from '../webpack/runLoader.js'
import { transformModule } from '../webpack/transformModule.js'
import type { Loader, SourceMap } from '../webpack/types.js'

export default function (this: Loader, input: string, inputMap?: SourceMap): void {
  void runLoader(this, () => load(this, input, inputMap))
}

async function load(loader: Loader, input: string, inputMap: SourceMap | undefined) {
  const options = loader.getOptions()
  assert(isObject(options))
  assert(hasProp(options, 'isServerSide', 'boolean'))
  assert(hasProp(options, 'shield', 'object'))
  const { isServerSide, shield } = options
  // Turbopack runs its loaders in other processes than `next.config.ts`
  config.shield = shield

  const root = loader.rootContext
  const isDev = loader.mode === 'development'
  const extensions = getExtensions(toPosixPath(root))
  const transformed = await transformModule(input, inputMap, {
    id: loader.resource,
    root,
    isServerSide,
    isDev,
    extensions,
    addDependency: loader.addDependency,
  })
  logShieldFailures(root)
  return transformed
}
