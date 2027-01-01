import path from 'node:path'
import { assert } from '../../utils/assert.js'
import { isTelefuncFilePath } from '../../utils/isTelefuncFilePath.js'
import { toPosixPath } from '../../utils/path.js'
import { addExtensionImports } from '../shared/addExtensionImports.js'
import type { Extensions } from '../shared/extensionImports.js'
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
  const importable = await getImportable(extensions, id, root, loader)
  const withExtensions = addExtensionImports(code, id, importable, isServerSide)
  return { code: withExtensions?.code ?? code, map }
}

/** A file of another workspace package imports the app's extensions by path: its own package may not have them. */
async function getImportable(extensions: Extensions, id: string, root: string, loader: Loader): Promise<Extensions> {
  if (id.startsWith(`${root}/`)) return extensions
  const resolve = loader.getResolve({ dependencyType: 'esm' })
  const toPath = async (specifier: string) => {
    const file = await resolve(root, specifier)
    return `./${toPosixPath(path.relative(path.dirname(loader.resource), file))}`
  }
  const client = await Promise.all(extensions.client.map(toPath))
  const server = await Promise.all(extensions.server.map(toPath))
  return { ...extensions, client, server }
}
