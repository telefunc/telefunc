import path from 'node:path'
import { toPosixPath } from '../../utils/path.js'
import { transformModule, type SourceMap } from '../shared/transformer/transformModule.js'
import type { Loader } from './types.js'
import { getInfo } from './getInfo.js'

/** After async(), both bundlers wait for the callback, even when the transform fails. */
export default function (this: Loader, input: string, inputMap?: SourceMap): void {
  const info = getInfo(this)
  const id = toPosixPath(this.resource)
  // The extensions are the app's `@telefunc/*` dependencies
  this.addDependency(path.join(info.root, 'package.json'))
  const addDependencies = (files: string[]) => {
    for (const file of files) this.addDependency(path.normalize(file))
  }
  const isDev = this.mode === 'development'
  const module = { ...info, id, isDev, addDependencies }
  const callback = this.async()
  transformModule(input, inputMap, module).then(({ code, map }) => callback(null, code, map), callback)
}
