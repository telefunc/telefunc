export { handleError }
export { logError }
export { describeValue }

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
  try {
    if (hasProp(err, 'stack')) viteDevServer.ssrFixStacktrace(err as Error)
  } catch {
    // Vite's source mapping can read an inaccessible stack.
  }
}

/** Its stack, then each of its causes', as Node.js prints an error: a cause often says why, such as the broker's refusal
 *  under a backend subscription that closed. */
function describeError(err: unknown): string {
  const texts: string[] = []
  const seen = new Set<unknown>()
  let error = err
  while (error !== undefined && !seen.has(error)) {
    seen.add(error)
    let stack: string | undefined
    try {
      if (hasProp(error, 'stack')) stack = String(error.stack)
    } catch {
      // An inaccessible stack still leaves the error and its cause to report.
    }
    texts.push(stack || describeValue(error))
    try {
      error = hasProp(error, 'cause') ? error.cause : undefined
    } catch {
      // A cause can be an accessor. The error itself is still worth reporting.
      break
    }
  }
  return texts.join('\n[cause]: ')
}

/** A value thrown or refused with, which may be no `Error`: a plain object is shown as JSON, and one `String()` throws on
 *  (an object without a prototype) too. */
function describeValue(value: unknown): string {
  let text: string
  try {
    text = String(value)
  } catch {
    try {
      return toJson(value) ?? Object.prototype.toString.call(value)
    } catch {
      return '[unreadable error]'
    }
  }
  return text === '[object Object]' ? (toJson(value) ?? text) : text
}

function toJson(value: unknown): string | undefined {
  try {
    return JSON.stringify(value)
  } catch {
    return undefined
  }
}
