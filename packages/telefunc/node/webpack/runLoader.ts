export { runLoader }

import { toError } from '../../utils/toError.js'
import type { Loader, SourceMap } from './types.js'

type Transformed = { code: string; map?: SourceMap }

/** Runs an async loader. After `loader.async()`, webpack waits for the callback: it must get the error too. */
async function runLoader(loader: Loader, transform: () => Promise<Transformed>): Promise<void> {
  loader.async()
  let transformed: Transformed
  try {
    transformed = await transform()
  } catch (err) {
    loader.callback(toError(err))
    return
  }
  loader.callback(null, transformed.code, transformed.map)
}
