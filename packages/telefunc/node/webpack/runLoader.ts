export { runLoader }

import type { Loader, SourceMap } from './types.js'

/** Runs an async loader. webpack hangs if a loader's promise rejects: it must get the error through its callback. */
function runLoader(loader: Loader, transform: () => Promise<{ code: string; map?: SourceMap }>): void {
  loader.async()
  transform().then(
    ({ code, map }) => loader.callback(null, code, map),
    (err) => loader.callback(err),
  )
}
