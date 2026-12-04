export {
  ChannelClosedError,
  ChannelOverflowError,
  ChannelCloseUnknownError,
  ChannelPageLeftError,
  isChannelOverflowError,
  isExpectedChannelFailure,
}

import { NetworkError } from '../../shared/NetworkError.js'
import { markErrorClass } from '../../shared/markErrorClass.js'

/** The channel closed or the server refused it. A send on a closed channel throws this error.
 * https://telefunc.com/channel#errors
 */
class ChannelClosedError extends Error {
  constructor(message = 'Channel is closed', options?: { cause?: unknown }) {
    super(message, options)
    this.name = 'ChannelClosedError'
  }
}

/** The channel exceeded a buffer limit. Telefunc either rejects the operation or closes the channel.
 * https://telefunc.com/channel#errors
 */
class ChannelOverflowError extends Error {
  constructor(message = 'Channel send buffer overflow') {
    super(message)
    this.name = 'ChannelOverflowError'
  }
}

function isChannelOverflowError(thing: unknown): thing is ChannelOverflowError {
  return thing instanceof ChannelOverflowError
}

function isExpectedChannelFailure(err: unknown): err is ChannelClosedError | ChannelOverflowError | NetworkError {
  return err instanceof ChannelClosedError || err instanceof ChannelOverflowError || err instanceof NetworkError
}

/** A channel whose connection was lost during its close, on either end: the verdict that both ends' cleanups finished
 *  within the timeout couldn't cross, so whether they did can't be known. It is a channel `NetworkError`, so code that
 *  handles a lost connection handles it; where a lost connection is why, `cause` is its error. */
class ChannelCloseUnknownError extends NetworkError {
  constructor(options?: { cause?: unknown }) {
    super(
      "Channel closed, but how its close ended can't be known: the connection was lost before both ends' verdict crossed",
      true,
      options,
    )
    this.name = 'ChannelCloseUnknownError'
  }
}

/** The server's channel ended because the client closed, reloaded, or left the page.
 * https://telefunc.com/channel#errors
 */
class ChannelPageLeftError extends NetworkError {
  constructor() {
    super('Channel ended: its page left (the tab was closed, reloaded or navigated away)', true)
    this.name = 'ChannelPageLeftError'
  }
}

markErrorClass(ChannelClosedError, 'ChannelClosedError')
markErrorClass(ChannelOverflowError, 'ChannelOverflowError')
markErrorClass(ChannelCloseUnknownError, 'ChannelCloseUnknownError')
markErrorClass(ChannelPageLeftError, 'ChannelPageLeftError')
