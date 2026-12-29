import { transformModule, type SourceMap } from '../shared/transformer/transformModule.js'
import type { Loader } from './types.js'
import { getInfo } from './getInfo.js'

/** After async(), both bundlers wait for the callback, even when the transform fails. */
export default function (this: Loader, input: string, inputMap?: SourceMap): void {
  const info = getInfo(this)
  const { resource: id, addDependency } = this
  const isDev = this.mode === 'development'
  const callback = this.async()
  transformModule(input, inputMap, { ...info, id, isDev, addDependency }).then(
    ({ code, map }) => callback(null, code, map),
    callback,
  )
}
