export { OrderedSends }

import type { SteppedMessage } from './contract.js'

// Steps run together. Only the start of each send waits for the preceding ones in its room.
class OrderedSends {
  private readonly turns = new Map<string, Promise<unknown>>()

  async send<Done, Sent>(room: string, step: Promise<Done>, message: SteppedMessage<Done, Sent>): Promise<Sent> {
    const turn = Promise.allSettled([step, this.turns.get(room)])
    this.turns.set(room, turn)
    const [done] = await turn
    if (this.turns.get(room) === turn) this.turns.delete(room)
    if (done.status === 'rejected') throw done.reason
    return message.send(done.value)
  }
}
