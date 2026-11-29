export { pumpProducerToChannel }

import type { StreamingProducer } from '../../types.js'
import type { ServerChannel } from '../../../channel/server/ServerChannel.js'
import { getChannelMux } from '../../../channel/server/ChannelMux.js'
import { Abort } from '../../../../node/server/Abort.js'
import { streamErrorOf } from '../../../../node/server/runTelefunc/validateTelefunctionError.js'
import { reconnectWindow } from '../../../../node/server/serverConfig.js'
import { encodeStreamError } from '../../streamError.js'
import { serializeAbortReason } from '../../../channel/channel.js'
import type { RequestContext } from '../../../../node/server/context/requestContext.js'
import type { TelefuncId } from '../../../../shared/TelefuncId.js'
import { pumpToChannel } from '../../sendChunks.js'

/** Pumps a returned value's producer through its own channel, which the page attaches to by its id. A sibling's `Abort()`
 *  ends it, and an `Abort()` it throws ends its siblings. */
async function pumpProducerToChannel(
  channel: ServerChannel,
  producer: StreamingProducer,
  run: TelefuncId & { requestContext: RequestContext },
  onComplete: () => void,
): Promise<void> {
  getChannelMux().registerChannel(channel)
  const { responseAbort } = run.requestContext
  try {
    await pumpToChannel(channel, producer, {
      aborted: responseAbort.errorPromise,
      errorPayload(err) {
        // A reason JSON can't hold goes to none of the response's values: the error frame reports it.
        if (err instanceof Abort) responseAbort.abort(serializeAbortReason(err.abortValue).value)
        return encodeStreamError(streamErrorOf(err, run))
      },
      reconnectWindow,
      preserveEmptyChunks: true,
    })
  } finally {
    onComplete()
  }
}
