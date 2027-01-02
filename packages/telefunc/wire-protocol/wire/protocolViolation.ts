export { ProtocolViolationError, assertProtocol }

import { markErrorClass } from '../../shared/markErrorClass.js'

/** Raised for every malformed-bytes path. Never `assert`: that one tells the user they found a
 *  telefunc bug, and these bytes are the peer's. */
class ProtocolViolationError extends Error {}

markErrorClass(ProtocolViolationError, 'ProtocolViolationError')

/** `assert` for peer input, `debugInfo` and all. */
function assertProtocol(condition: unknown, debugInfo: string): asserts condition {
  if (!condition) throw new ProtocolViolationError(debugInfo)
}
