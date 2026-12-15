export { loadClientCode, linkChannels, linkedChannels }
export type { ClientCode }

import { ConnectionError } from '../ConnectionError.js'
import type { CallAbort } from './CallAbort.js'
import type * as Streams from '../../wire-protocol/values/client/streams.js'
import type * as Channels from '../../wire-protocol/values/client/channels.js'

/** The code of streams and of channels, which a page loads only for a call that needs it. */
type ClientCode = { streams?: typeof Streams; channels?: typeof Channels }

/** The channels code an extension's import of `telefunc/__internal/channels` linked: an extension that opens channels
 *  as its value is serialized needs it before any call loads it. */
let linked: typeof Channels | undefined

function linkChannels(channels: typeof Channels): void {
  linked = channels
}

function linkedChannels(): typeof Channels | undefined {
  return linked
}

/** Loads the code a call needs, or fails the call as its abort or a failed request does. */
async function loadClientCode(abort: CallAbort, needs: { streams?: boolean; channels?: boolean }): Promise<ClientCode> {
  if (!needs.streams && !needs.channels) return {}
  // Aborted, the call loads nothing.
  if (abort.signal.aborted) return abort.rejectCall()
  const [streams, channels] = await abort.raceCall(
    Promise.all([
      needs.streams ? load(() => import('../../wire-protocol/values/client/streams.js')) : undefined,
      needs.channels
        ? (linked ?? load(() => import('../../wire-protocol/values/client/chunks/channels.js')))
        : undefined,
    ]),
  )
  return { streams, channels }
}

/** A failed import is retried by the next call that needs it (whatwg/html#10327). */
async function load<Code>(importCode: () => Promise<Code>): Promise<Code> {
  try {
    return await importCode()
  } catch (err) {
    throw new ConnectionError("Failed to load Telefunc's client code for this call: reload the page.", { cause: err })
  }
}
