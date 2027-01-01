import path from 'node:path'
import { assert } from '../../utils/assert.js'
import { isTelefuncFilePath } from '../../utils/isTelefuncFilePath.js'
import { toPosixPath } from '../../utils/path.js'
import { findExtensionImports } from '../shared/addExtensionImports.js'
import { findNearestFile } from '../shared/findNearestFile.js'
import { transformTelefuncFileClientSide } from '../shared/transformer/transformTelefuncFileClientSide.js'
import { transformTelefuncFileServerSide } from '../shared/transformer/transformTelefuncFileServerSide.js'
import { getInfo } from './getInfo.js'
import type { Loader, SourceMap } from './types.js'

/** After async(), both bundlers wait for the callback, even when the transform fails. */
export default function (this: Loader, input: string, inputMap?: SourceMap): void {
  const callback = this.async()
  transform(this, input, inputMap).then(({ code, map }) => callback(null, code, map), callback)
}

async function transform(loader: Loader, code: string, map?: SourceMap) {
  const { root, isServerSide, extensions, shield } = getInfo(loader)
  const id = toPosixPath(loader.resource)
  // The extensions are the app's `@telefunc/*` dependencies
  loader.addDependency(path.join(root, 'package.json'))

  const isTelefuncFile = isTelefuncFilePath(id)
  if (isTelefuncFile && isServerSide) {
    const isDev = loader.mode === 'development'
    const addDependencies = (files: string[]) => {
      for (const file of files) loader.addDependency(path.normalize(file))
    }
    const result = await transformTelefuncFileServerSide(code, id, { root, isDev, shield, extensions, addDependencies })
    assert(result)
    code = result.code
    map = result.map
  } else if (isTelefuncFile) {
    // Rollup's empty map breaks webpack's source maps, and Turbopack's of the module that imports this one
    code = transformTelefuncFileClientSide(code, id, root).code
    map = undefined
  }
  // The extension imports go after the code, so the source map stays valid
  for (const specifier of findExtensionImports(code, id, extensions, isServerSide)) {
    code += `\nimport '${await getImportPath(specifier, root, loader)}';`
  }
  return { code, map }
}

/** A file of another workspace package gets the app's extension by path: its own package may not have it, or have another
 *  version. */
async function getImportPath(specifier: string, root: string, loader: Loader): Promise<string> {
  const directory = path.dirname(loader.resource)
  const packageJson = findNearestFile(toPosixPath(directory), 'package.json')
  if (packageJson === findNearestFile(root, 'package.json')) return specifier
  const file = await loader.getResolve({ dependencyType: 'esm' })(root, specifier)
  return `./${toPosixPath(path.relative(directory, file))}`
}
