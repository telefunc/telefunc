import path from 'node:path'
import { assert } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { isObject } from '../../utils/isObject.js'
import { javaScriptFileExtensionPattern } from '../../utils/isScriptFile.js'
import { toPosixPath } from '../../utils/path.js'
import { applyManifestConfig } from '../server/serverConfig.js'
import { getExtensions } from '../shared/extensionImports.js'
import { logShieldFailures } from '../shared/transformer/generateShield/generateShield.js'
import { runLoader } from '../webpack/runLoader.js'
import { transformModule } from '../webpack/transformModule.js'
import type { Loader, SourceMap } from '../webpack/types.js'
import { addTelefuncFiles } from './addTelefuncFiles.js'

const patterns = JSON.stringify([`**/*.telefunc.${javaScriptFileExtensionPattern}`, '!**/node_modules/**'])

export default function (this: Loader, input: string, inputMap?: SourceMap): void {
  void runLoader(this, () => load(this, input, inputMap))
}

async function load(loader: Loader, input: string, inputMap: SourceMap | undefined) {
  const options = loader.getOptions()
  assert(isObject(options))
  assert(hasProp(options, 'isServerSide', 'boolean'))
  assert(hasProp(options, 'config', 'string'))
  const { isServerSide, config } = options
  // Turbopack runs its loaders in other processes than `next.config.ts`
  applyManifestConfig(JSON.parse(config))

  const root = loader.rootContext
  const isDev = loader.mode === 'development'
  // The extensions are the app's `@telefunc/*` dependencies
  loader.addDependency(path.join(root, 'package.json'))
  const extensions = getExtensions(toPosixPath(root))
  const transformed = await transformModule(input, inputMap, {
    id: loader.resource,
    root,
    isServerSide,
    isDev,
    extensions,
  })
  logShieldFailures(root)
  if (!isServerSide) return transformed
  // Turbopack's root can be a parent directory, e.g. in a monorepo
  const base = toPosixPath(`./${path.relative(path.dirname(loader.resource), root)}`)
  const telefuncFiles = `import.meta.glob(${patterns}, ${JSON.stringify({ base })})`
  const code = await addTelefuncFiles(transformed.code, loader.resource, telefuncFiles)
  return { code, map: transformed.map }
}
