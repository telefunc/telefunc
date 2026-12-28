import { assert } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { isObject } from '../../utils/isObject.js'
import { toPosixPath } from '../../utils/path.js'
import { config } from '../server/serverConfig.js'
import { getExtensions } from '../shared/extensionImports.js'
import { logShieldFailures } from '../shared/transformer/generateShield/generateShield.js'
import { transformModule, type SourceMap } from '../shared/transformer/transformModule.js'
import type { Loader } from '../webpack/types.js'

export default function (this: Loader, input: string, inputMap?: SourceMap): void {
  const options = this.getOptions()
  assert(isObject(options))
  assert(hasProp(options, 'isServerSide', 'boolean'))
  assert(hasProp(options, 'shield', 'object'))
  const { isServerSide, shield } = options
  // Turbopack runs its loaders in other processes than `next.config.ts`
  config.shield = shield

  const { resource: id, rootContext: root, addDependency } = this
  const isDev = this.mode === 'development'
  const extensions = getExtensions(toPosixPath(root))
  const { code, map } = transformModule(input, inputMap, { id, root, isServerSide, isDev, extensions, addDependency })
  logShieldFailures(root)
  this.callback(null, code, map)
}
