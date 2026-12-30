export { OrderedSends }

import type { SteppedMessage } from './contract.js'

// Steps run together. Only the start of each send waits for the preceding ones in its room.
class OrderedSends {
  private readonly turns = new Map<string, Promise<void>>()

  async send<Done, Sent>(room: string, step: Promise<Done>, message: SteppedMessage<Done, Sent>): Promise<Sent> {
    const turn = settled(step, this.turns.get(room))
    this.turns.set(room, turn)
    await turn
    if (this.turns.get(room) === turn) this.turns.delete(room)
    return message.send(await step)
  }
}

// Resolves to nothing, as a busy room's turns would otherwise hold on to every earlier result.
async function settled(...promises: (Promise<unknown> | undefined)[]): Promise<void> {
  await Promise.allSettled(promises)
}
