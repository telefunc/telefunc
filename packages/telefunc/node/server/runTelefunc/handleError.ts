export { handleError }
export { logError }

import type { ViteDevServer } from 'vite'
import { hasProp } from '../../../utils/hasProp.js'
import { getViteDevServer } from '../globalContext.js'
import { isPeerGone } from './isPeerGone.js'

function handleError(err: unknown) {
  if (isPeerGone(err)) return
  logError(err)
}

/** Logs `err` with its causes, where Vite didn't log it already. */
function logError(err: unknown) {
  // We ensure we print a string; Cloudflare Workers doesn't seem to properly stringify `Error` objects.
  const errStr = describeError(err)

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

/** Its stack, then each of its causes', as Node.js prints an error: a cause often says
 *  why, such as the broker's refusal under a backend subscription that closed. */
function describeError(err: unknown): string {
  const texts: string[] = []
  let error = err
  while (error !== undefined) {
    let value = error
    if (hasProp(error, 'stack') && error.stack) value = error.stack
    try {
      texts.push(String(value))
    } catch {
      texts.push(Object.prototype.toString.call(value))
    }
    if (hasProp(error, 'cause')) error = error.cause
    else error = undefined
  }
  return texts.join('\n[cause]: ')
}
