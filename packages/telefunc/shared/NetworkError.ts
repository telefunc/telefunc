export { NetworkError }

import { markErrorClass } from './markErrorClass.js'

/** The connection to the server failed or was lost. Read `isChannel` to distinguish channel errors from call errors.
 * https://telefunc.com/error-handling
 */
class NetworkError extends Error {
  /** `true` if the failure happened on a channel connection, `false` for a regular telefunction call. */
  readonly isChannel: boolean

  /** `true` if the server refused the page's version and the user needs to reload. */
  readonly needsReload: boolean

  constructor(message: string, isChannel: boolean, options?: { cause?: unknown; needsReload?: boolean }) {
    super(message, options)
    Object.setPrototypeOf(this, new.target.prototype)
    this.name = 'NetworkError'
    this.isChannel = isChannel
    this.needsReload = options?.needsReload ?? false
    Error.captureStackTrace?.(this, new.target)
  }
}

markErrorClass(NetworkError, 'NetworkError')
