export { ConnectionError }

import { NetworkError } from '../shared/NetworkError.js'
import { markErrorClass } from '../shared/markErrorClass.js'

/**
 * Thrown when a regular telefunction call can't reach the server.
 * @deprecated Catch `NetworkError` instead — `ConnectionError` is a `NetworkError` with `isChannel: false`.
 */
class ConnectionError extends NetworkError {
  constructor(message = 'No Server Connection') {
    super(message, false)
    this.name = 'ConnectionError'
  }
}

markErrorClass(ConnectionError, 'ConnectionError')
