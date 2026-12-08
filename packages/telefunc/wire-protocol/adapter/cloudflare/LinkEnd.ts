export { LinkEnd }

import { RpcTarget } from 'cloudflare:workers'
import { answerFrames, type Frame, type TakeAnswer } from './Links.js'

class LinkEnd extends RpcTarget {
  private readonly receive: (frame: Frame) => unknown

  constructor(receive: (frame: Frame) => unknown) {
    super()
    this.receive = receive
  }

  /** Starts receiving each of `frames` before the next, and answers each, a failure with its marks. */
  take(frames: Frame[]): Promise<TakeAnswer[]> {
    return answerFrames(this.receive, frames)
  }
}
