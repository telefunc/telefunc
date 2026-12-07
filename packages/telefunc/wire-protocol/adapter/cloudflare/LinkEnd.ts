export { LinkEnd }

import { RpcTarget } from 'cloudflare:workers'
import type { Frame, TakeAnswer } from './Links.js'
import { carriedError } from './transientRetry.js'

class LinkEnd extends RpcTarget {
  private readonly receive: (frame: Frame) => unknown

  constructor(receive: (frame: Frame) => unknown) {
    super()
    this.receive = receive
  }

  /** Starts receiving each of `frames` before the next, and answers each, a failure with its marks. */
  async take(frames: Frame[]): Promise<TakeAnswer[]> {
    const outcomes = await Promise.allSettled(frames.map(async (frame) => this.receive(frame)))
    return outcomes.map((outcome) =>
      outcome.status === 'fulfilled'
        ? { ok: true, value: outcome.value }
        : { ok: false, error: carriedError(outcome.reason) },
    )
  }
}
