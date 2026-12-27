export { callTooLarge }
export type { CallTooLarge }

import { STATUS_BODY_TOO_LARGE } from '../../../shared/constants.js'

/** Refuses a call over `config.maxPayloadSize`. The page's error quotes `body`. */
type CallTooLarge = { kind: 'tooLarge'; body: string }

function callTooLarge(size: string, maxPayloadSize: number): CallTooLarge {
  return {
    kind: 'tooLarge',
    body: `${STATUS_BODY_TOO_LARGE}: ${size} bytes encoded, the server accepts ${maxPayloadSize} at most`,
  }
}
