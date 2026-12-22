export { LinkEnd }

import { RpcTarget } from 'cloudflare:workers'
import type { Frame, TakeAnswer } from './linkProtocol.js'
import { carriedError } from './transientRetry.js'

class LinkEnd extends RpcTarget {
  private readonly receive: (frame: Frame) => unknown

  constructor(receive: (frame: Frame) => unknown) {
    super()
    this.receive = receive
  }

  /** Starts receiving each of `frames` before the next, and answers each, a failure with
   *  its marks. */
  async take(frames: Frame[]): Promise<TakeAnswer[]> {
    const outcomes = await Promise.allSettled(frames.map(async (frame) => this.receive(frame)))
    return outcomes.map((outcome): TakeAnswer => {
      if (outcome.status === 'fulfilled') return { ok: true, value: outcome.value }
      const carried = carriedError(outcome.reason)
      // Workers RPC marks an error the receiver throws across it as remote, and one
      // returned across it not.
      carried.marks.remote = true
      return { ok: false, error: carried }
    })
  }
}
