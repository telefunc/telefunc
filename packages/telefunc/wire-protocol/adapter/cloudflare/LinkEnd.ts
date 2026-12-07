export { LinkEnd }

import { RpcTarget } from 'cloudflare:workers'
import type { Frame } from './Links.js'

class LinkEnd extends RpcTarget {
  private readonly receive: (frame: Frame) => unknown

  constructor(receive: (frame: Frame) => unknown) {
    super()
    this.receive = receive
  }

  take(frame: Frame): unknown {
    return this.receive(frame)
  }
}
