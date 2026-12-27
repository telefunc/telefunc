export { functionReviver }

import { parse } from '@brillout/json-serializer/parse'
import { stringifyValue } from '../../../channel/channel.js'
import type { FunctionContract, ClientReviverContext, ReviverType } from '../../types.js'
import type { ClientChannel } from '../../../channel/client/ClientChannel.js'
import { SERIALIZER_PREFIX_FUNCTION, FN_SHIELD_ERROR_KEY } from '../../../constants.js'
import { STATUS_BODY_SHIELD_VALIDATION_ERROR } from '../../../../shared/constants.js'
import { ShieldValidationError } from '../../../../shared/ShieldValidationError.js'
import { getPendingContext, withContext } from '../../../../client/withContext.js'
import { hasProp } from '../../../../utils/hasProp.js'

/**
 * Reconstructs a server function returned from a telefunction as a callable proxy.
 * Each call is forwarded as an ack message over a persistent `ClientChannel`.
 * The channel closes via `close(fn)` or automatically once the proxy is GC'd.
 *
 * Shield errors travel as a normal ack payload with the `FN_SHIELD_ERROR_KEY` marker —
 * the function layer owns its own error semantics; the channel stays a plain transport.
 */
const functionReviver: ReviverType<FunctionContract, ClientReviverContext> = {
  prefix: SERIALIZER_PREFIX_FUNCTION,
  revive(metadata, context) {
    const channel = context.createChannel<ServerFunction>({
      channelId: metadata.channelId,
      ack: true,
      maxFrameBytes: metadata.maxFrameBytes,
      parseAnswer: (text) => text,
    })
    return {
      value: createCall(channel, context.reviveAnswer),
      unwrapped: true,
      async close() {
        await channel.close()
      },
      abort(abortError) {
        channel.abort(abortError.abortValue, abortError.message)
      },
    }
  },
}

/** The server's function, whose answer is the text of its result. */
type ServerFunction = (args: unknown[]) => string

/** Outside of `revive()`, whose `close` would otherwise keep the function, as both would share a scope. */
function createCall(channel: ClientChannel<ServerFunction>, reviveAnswer: ClientReviverContext['reviveAnswer']) {
  const call = async (...args: unknown[]): Promise<unknown> => {
    const signal = getPendingContext()?.signal
    const sent = stringifyValue(args, 'send')
    const res = await reviveAnswer(channel._sendSerialized(sent), {
      signal,
      // Holds `call`, as the channel closes once the page dropped it, and not `args`, which the caller may change.
      callAgain: (opts) => withContext(call, { signal: opts?.signal })(...(parse(sent) as unknown[])),
    })
    if (hasProp(res, FN_SHIELD_ERROR_KEY, 'true')) {
      throw new ShieldValidationError(`${STATUS_BODY_SHIELD_VALIDATION_ERROR} — see server logs`)
    }
    return res
  }
  return call
}
