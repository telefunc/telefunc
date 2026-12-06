export { handleError }

import type { ViteDevServer } from 'vite'
import { hasProp } from '../../../utils/hasProp.js'
import { getViteDevServer } from '../globalContext.js'
import { isPeerGone } from './isPeerGone.js'

function handleError(err: unknown) {
  if (isPeerGone(err)) return

  // We ensure we print a string; Cloudflare Workers doesn't seem to properly stringify `Error` objects.
  let errStr: string
  try {
    errStr = (hasProp(err, 'stack') && String(err.stack)) || String(err)
  } catch {
    errStr = 'The thrown value could not be converted to a string.'
  }

  const viteDevServer = getViteDevServer()
  if (viteAlreadyLoggedError(err, viteDevServer)) {
    return
  }
  viteErrorCleanup(err, viteDevServer)

  console.error(errStr)
}

function viteAlreadyLoggedError(err: unknown, viteDevServer: ViteDevServer | null) {
  if (!viteDevServer) {
    return false
  }
  return viteDevServer.config.logger.hasErrorLogged(err as Error)
}

function viteErrorCleanup(err: unknown, viteDevServer: ViteDevServer | null) {
  if (!viteDevServer) {
    return false
  }
  if (hasProp(err, 'stack')) {
    // Apply source maps
    viteDevServer.ssrFixStacktrace(err as Error)
  }
}
