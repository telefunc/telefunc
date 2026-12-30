export { OrderedSends }

import type { SteppedMessage } from './contract.js'
import { createDeferred, markHandled } from 'telefunc/__internal'

// Steps run together. Only the start of each send waits for the preceding ones in its room.
class OrderedSends {
  private readonly tails = new Map<string, Promise<void>>()

  async send<Done, Sent>(room: string, step: Promise<Done>, message: SteppedMessage<Done, Sent>): Promise<Sent> {
    const before = this.tails.get(room)
    const started = createDeferred()
    this.tails.set(room, started.promise)
    markHandled(step)
    await before
    try {
      return message.send(await step)
    } finally {
      started.resolve()
      if (this.tails.get(room) === started.promise) this.tails.delete(room)
    }
  }
}
