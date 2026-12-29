import path from 'node:path'
import { toPosixPath } from '../../utils/path.js'
import { assert } from '../../utils/assert.js'
import { transformTelefuncFileClientSide } from '../shared/transformer/transformTelefuncFileClientSide.js'
import { transformTelefuncFileServerSide } from '../shared/transformer/transformTelefuncFileServerSide.js'
import { addExtensionImports, getExtensions, type Extensions } from '../shared/extensionImports.js'
import type { Loader, SourceMap } from './types.js'
import { getInfo } from './getInfo.js'

// Computed once per root, lazily on first use, then reused.
const extensionsByRoot = new Map<string, Extensions>()

/** An error goes to webpack through the callback: it waits for that one, also if the loader throws. */
export default function (this: Loader, input: string, inputMap?: SourceMap): void {
  const callback = this.async()
  transform(this, input, inputMap).then(({ code, map }) => callback(null, code, map), callback)
}

type Transformed = { code: string; map?: SourceMap }

async function transform(loader: Loader, input: string, inputMap: SourceMap | undefined): Promise<Transformed> {
  const { id, root, isClientSide, isServerSide, isDev } = getInfo(loader)
  const posixId = toPosixPath(id)
  const isTelefuncFile = posixId.includes('.telefunc.')
  const posixRoot = toPosixPath(root)
  const extensions = extensionsByRoot.get(posixRoot) ?? getExtensions(posixRoot)
  extensionsByRoot.set(posixRoot, extensions)

  let res: Transformed | undefined = { code: input, map: inputMap }
  if (isTelefuncFile) {
    // Refuse an unknown compiler name rather than risk emitting server code into a browser bundle
    assert(isClientSide || isServerSide)
    const addDependencies = (files: string[]) => {
      for (const file of files) loader.addDependency(path.normalize(file))
    }
    if (isClientSide) res = await transformTelefuncFileClientSide(input, posixId, posixRoot)
    else res = await transformTelefuncFileServerSide(input, posixId, posixRoot, isDev, addDependencies)
    assert(res)
  }
  // The extension imports go on the first line of code, so the source map's lines stay valid
  const withExtensions = await addExtensionImports(res.code, posixId, extensions, isServerSide)
  return { code: withExtensions?.code ?? res.code, map: res.map }
}
